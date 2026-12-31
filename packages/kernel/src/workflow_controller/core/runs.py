# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Run 身份记账——宿主级 run 账面。

runs 族表住在项目库 events.db。RunStore 是 events.db user_version 阶梯的唯一
写者——EventStore 维持幂等 DDL、永不触碰 user_version。

执行主体仍是 session（真 driver 子进程）与裸进程（bash 类节点）；本模块只管
记账：mint run_id、run 名下 session 清单、终态回写。``finish`` 是终态唯一
写口（解释器不直写本表），且终态不改判——同状态幂等（收尾重试）、换状态
拒绝（stop 中崩溃重启不许被改写成 completed）。

记录切片（``export_ledger_slice`` / ``import_ledger_slice``）是 run 级的导出 /
导入面：导出在一个读事务里取齐 8 张表的行，导入在 ``BEGIN IMMEDIATE`` 单事务
里盖上新 run_id 与路径映射写回——状态归档（state.tar.gz 的 ledger.json）与
精确恢复的记录部分，格式见 docs/specs/run-state-archive-restore.md §5。
"""

from __future__ import annotations

__all__ = [
    "NON_TERMINAL_STATUSES",
    "TERMINAL_STATUSES",
    "FinishResult",
    "LedgerSlice",
    "RunKind",
    "RunNotFoundError",
    "RunRecord",
    "RunStatus",
    "RunStore",
    "SessionRunAffiliationRecord",
]

import asyncio
import hashlib
import json
import logging
import re
import sqlite3
import threading
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from workflow_controller.core.checkpoints import (
    IDX_SCOPE_CHECKPOINTS_SCOPE_DDL,
    SCOPE_CHECKPOINTS_DDL,
    delete_checkpoint_rows_for_tree,
    insert_checkpoint_rows,
)
from workflow_controller.core.status_maps import (
    NON_TERMINAL_STATUSES,
    TERMINAL_STATUSES,
    validate_kind_format,
)
from workflow_controller.core.workspace.scope_ledger import (
    SCOPES_DDL,
    delete_scope_rows_for_tree,
    insert_scope_rows,
    tree_root_scope_id,
)
from workflow_controller.plugin.run_driver import remap_path
from workflow_controller.store.event_store import (
    EVENTS_DDL,
    IDX_EVENTS_RUN_DDL,
    IDX_EVENTS_SESSION_DDL,
    IDX_RUN_EVENTS_DDL,
    RUN_EVENTS_DDL,
    ensure_sessions_table,
    upsert_session_roster,
)
from workflow_controller.support.sqlite import open_sqlite_connection

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)

# run_id 的形态：与 _create_locked 铸号（uuid4().hex[:12]）同形，与删除面守卫
# （run_coordinator_helpers._RUN_ID_RE）一致；导入的新 run_id 随后成为 run 数据根的路径段
_RUN_ID_RE = re.compile(r"[0-9a-f]{12}")


class RunStatus(StrEnum):
    """run 状态（值集与裸字符串时代完全一致，双向兼容；未知值读回原样透传）。"""

    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    STOPPED = "stopped"


class RunKind(StrEnum):
    """run 类别：workflow（程序+驱动）/ container（显式纯容器）/ implicit（归属
    写点自动创建，状态=成员投影，不进 finish/reopen 终态机）。
    """

    WORKFLOW = "workflow"
    CONTAINER = "container"
    IMPLICIT = "implicit"


def _coerce_enum(value: str, enum_cls: type[StrEnum]) -> str:
    """未知值回退不抛：值集外读回原样，枚举仅作词面约束。"""
    try:
        return enum_cls(value)
    except ValueError:
        return value


# events.db user_version 阶梯当前档（唯一写者 = RunStore）：
# v1 = runs 族建表；v2 = events 重建（维度列/持久主键）+ run_events + runs 扩删列；
# v3 = 驱动状态两表（最新快照 + append-only 历史）；
# v4 = run_driver_state 增终态投影列（/state 降级读源）；
# v5 = 作用域检查点记录表（与遗留插件的旧检查点表并存，互不相扰）；
# v6 = 作用域记录表（作用域状态的事实源，树运行时崩溃后据此重建）；
# v7 = scope_checkpoints 增树根列 root_scope_id 并改复合主键 (root_scope_id,
#      checkpoint_id)：检查点标识不含 run 标识，同库多树此前经 INSERT OR REPLACE
#      互相覆盖；存量行按 scopes 表回填树根（见 _rebuild_scope_checkpoints_v7）。
SCHEMA_VERSION = 7

# 档位特征列：判定库 schema 是否齐备（幂等位探针）。
_V1_RUNS_FEATURES = ("kind", "work_dir", "reopened_at")
_V2_RUNS_FEATURES = ("pause_reason", "max_parallel")
_V3_TABLES = ("run_driver_state", "run_driver_snapshots")
_V4_RDS_FEATURES = ("projection",)
_V5_TABLES = ("scope_checkpoints",)
_V6_TABLES = ("scopes",)
_V7_CHECKPOINT_ROOT = "root_scope_id"
_V7_CHECKPOINT_PK = ("root_scope_id", "checkpoint_id")
# v2 撤销的预算两列（run 级预算不实现）
_RETIRED_RUNS_COLUMNS = ("max_budget_usd", "spent_usd")
_V1_SESSIONS_ADDITIONS = (
    ("role", "TEXT NOT NULL DEFAULT 'executor'"),
    ("context", "TEXT"),
    ("native_session_id", "TEXT"),
    ("paused_by", "TEXT"),
)


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    """PRAGMA table_info 的列名集——schema 完整性探针与升级列映射用。"""
    return {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}


def _scope_checkpoints_v7_ok(conn: sqlite3.Connection) -> bool:
    """v7 幂等位：scope_checkpoints 带树根列，且主键恰为 (root_scope_id, checkpoint_id)。

    主键经 table_info 的主键位次（第 6 列）读出——非整数主键不标非空，不能靠
    notnull 探针；「有列而主键仍是单列」的半形态同样不算齐。
    """
    info = list(conn.execute("PRAGMA table_info(scope_checkpoints)"))
    if _V7_CHECKPOINT_ROOT not in {r[1] for r in info}:
        return False
    pk = [r[1] for r in sorted((r for r in info if r[5]), key=lambda r: r[5])]
    return tuple(pk) == _V7_CHECKPOINT_PK


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    """表是否已在库（迁移按存在与否决定能否查它）。"""
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
        ).fetchone()
        is not None
    )


class RunNotFoundError(LookupError):
    """run_id 不在账面（get / finish / attach 的拒因）。"""


class RestoreConflictError(RuntimeError):
    """导入记录切片的目标身份已被占用（新 run_id 或成员会话 id 已存在于本库）。

    与 ValueError 刻意区分：只有这种准入拒绝映射 409；导入路径上的其他
    ValueError 属于 bug，应原样冒成 500 而非误报冲突。
    """


class SessionNotInRunError(LookupError):
    """session 不隶属该 run（成员操作前置守卫的拒因；与 RunNotFoundError 平级）。"""


class MemberResumeDeniedError(RuntimeError):
    """成员级 resume 被准入门拒绝（run 未运行 / 成员非用户暂停断点）。

    与 ValueError 刻意区分：只有准入拒绝映射 409，成员操作路径上的其他
    ValueError 属于 bug，应原样冒成 500 而非误报冲突。
    """


@dataclass
class SessionRunAffiliationRecord:
    """run_sessions 行的内存投影（归属缓存重建的权威源）。"""

    session_id: str
    run_id: str
    role: str = "executor"
    context: str | None = None
    native_session_id: str | None = None
    paused_by: str | None = None  # 组暂停归属：NULL/'user'/'run'


@dataclass
class RunRecord:
    run_id: str
    program_ref: str
    format: str
    status: str = "running"
    kind: str = "workflow"
    work_dir: str | None = None
    labels: dict[str, str] = field(default_factory=dict)
    params: dict[str, str] = field(default_factory=dict)
    max_parallel: int | None = None
    pause_reason: str | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(tz=UTC))
    finished_at: datetime | None = None
    reopened_at: datetime | None = None
    error: str | None = None
    # 列表面聚合列：list_runs 的聚合 SQL 随行填充；单 run 读路径不填，恒为 0
    member_count: int = 0
    running_count: int = 0


@dataclass(frozen=True)
class FinishResult:
    """finish 的返回值：was_applied=True 表示终态由本次调用写入；
    False 表示终态此前已写入（收尾重试、或 stop 与关机两条路径同时收尾），
    本次不改动，record 返回库中已有记录。
    已是不同终态时不返回 False 而是直接 raise（终态不许改判）。
    """

    record: RunRecord
    was_applied: bool


_RUNS_DDL = """
    CREATE TABLE IF NOT EXISTS runs (
        run_id TEXT PRIMARY KEY,
        program_ref TEXT NOT NULL,
        format TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'running',
        kind TEXT NOT NULL DEFAULT 'workflow',
        work_dir TEXT,
        labels TEXT NOT NULL DEFAULT '{}',
        params TEXT NOT NULL DEFAULT '{}',
        max_parallel INTEGER,
        pause_reason TEXT,
        error TEXT,
        created_at TEXT NOT NULL,
        finished_at TEXT,
        reopened_at TEXT
    )
"""

_RUN_SESSIONS_DDL = """
    CREATE TABLE IF NOT EXISTS run_sessions (
        run_id TEXT NOT NULL REFERENCES runs(run_id),
        session_id TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'executor',
        context TEXT,
        native_session_id TEXT,
        paused_by TEXT,
        attached_at TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (run_id, session_id),
        UNIQUE (session_id)
    )
"""

RUN_DRIVER_STATE_DDL = """
    CREATE TABLE IF NOT EXISTS run_driver_state (
        run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
        blob TEXT NOT NULL,
        projection TEXT,
        updated_at TEXT NOT NULL
    )
"""

RUN_DRIVER_SNAPSHOTS_DDL = """
    CREATE TABLE IF NOT EXISTS run_driver_snapshots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
        seq INTEGER NOT NULL,
        blob TEXT NOT NULL,
        content_hash TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    )
"""

IDX_RDS_HIST_DDL = "CREATE INDEX IF NOT EXISTS idx_rds_hist ON run_driver_snapshots (run_id, seq)"

# native 路由权威源查询的热路径索引（幂等，建库事务外执行以覆盖已盖戳的库）
IDX_RUN_SESSIONS_NATIVE_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_run_sessions_native ON run_sessions (native_session_id)"
)


# 非终态迁移的档位哨兵：区分「不动档位列」（update_status）与「写 NULL」
# （update_pause_state 清档）——None 本身是合法档位值，不能兼任
_KEEP_PAUSE = object()


def _aware(dt: datetime) -> datetime:
    """历史版本写入 naive 本地时间串，按本地时区补全；全量 aware 写入一个版本后可删除。"""
    return dt if dt.tzinfo is not None else dt.astimezone()


def _rows_to_affiliations(rows: list[Any]) -> list[SessionRunAffiliationRecord]:
    """run_sessions 行 → 归属记录（全表与按 run 两个读口共用）。"""
    return [
        SessionRunAffiliationRecord(
            session_id=r["session_id"],
            run_id=r["run_id"],
            role=r["role"],
            context=r["context"],
            native_session_id=r["native_session_id"],
            paused_by=r["paused_by"],
        )
        for r in rows
    ]


def _to_record(row: sqlite3.Row) -> RunRecord:
    return RunRecord(
        run_id=row["run_id"],
        program_ref=row["program_ref"],
        format=row["format"],
        status=_coerce_enum(row["status"], RunStatus),
        kind=_coerce_enum(row["kind"], RunKind),
        work_dir=row["work_dir"],
        labels=json.loads(row["labels"]),
        params=json.loads(row["params"]),
        max_parallel=row["max_parallel"],
        pause_reason=row["pause_reason"],
        created_at=_aware(datetime.fromisoformat(row["created_at"])),
        finished_at=(
            _aware(datetime.fromisoformat(row["finished_at"])) if row["finished_at"] else None
        ),
        reopened_at=(
            _aware(datetime.fromisoformat(row["reopened_at"])) if row["reopened_at"] else None
        ),
        error=row["error"],
    )


def _stamp_roster_run_id(roster: dict[str, Any], run_id: str) -> None:
    """roster 的 config_json 缺 run_id 时补写（铸号前序列化，此处补旁证）。"""
    cfg_raw = roster.get("config_json")
    if not cfg_raw:
        return
    cfg = json.loads(cfg_raw)
    if cfg.get("run_id") is None:
        cfg["run_id"] = run_id
        roster["config_json"] = json.dumps(cfg)


def _delete_run_if_implicit_and_empty(conn: sqlite3.Connection, run_id: str) -> None:
    """隐式 run 成员归零时连删 run 行；显式 run 是调用方的记录，不连坐。"""
    kind = conn.execute("SELECT kind FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    if kind is None or kind["kind"] != RunKind.IMPLICIT:
        return
    left = conn.execute("SELECT 1 FROM run_sessions WHERE run_id = ?", (run_id,)).fetchone()
    if left is None:
        conn.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))


def _checkpoint_tree_root(
    scope_id: str,
    parent_scope_id: str | None,
    scope_roots: dict[tuple[str, str | None], set[str]],
    roots_by_scope: dict[str, set[str]],
    checkpoint_parents: dict[str, str | None],
) -> str:
    """旧形状的一行检查点所属树的根；任何分支都返回某个树的根作用域标识。

    作用域标识不含 run 标识、跨树同名：先以（作用域标识, 父标识）在 scopes 表联合定位
    （scopes 每行自带其树根，等价于沿父链走到 parent_scope_id 为空的那行）。命中多棵树时
    沿父链上溯，用父作用域所属的树收窄候选——先问 scopes 表；scopes 行已不在再沿检查点
    表自己的 parent_scope_id 链走（父标识为空的行是根）。候选收敛为一即返回；仍多候选
    （行本身分不出归属）取字典序最小的根并留警告；两表都不认识父作用域时按今天的形状
    （行只到根与直接子作用域）把直接父标识当根并留警告。
    """
    if parent_scope_id is None:
        return scope_id
    exact = scope_roots.get((scope_id, parent_scope_id), set())
    if len(exact) == 1:
        return next(iter(exact))
    candidates = set(exact)
    parent, seen = parent_scope_id, set()
    while parent not in seen:
        seen.add(parent)
        roots = roots_by_scope.get(parent, set())
        if roots:
            candidates = (candidates & roots) or candidates or roots
            break
        if parent not in checkpoint_parents:
            break
        grandparent = checkpoint_parents[parent]
        if grandparent is None:
            return parent  # 检查点表里的根行（父标识为空）
        parent = grandparent
    if len(candidates) == 1:
        return next(iter(candidates))
    root = min(candidates) if candidates else parent_scope_id
    logger.warning(
        "scope_checkpoints 迁移：作用域 %s 的树根%s，取 %s",
        scope_id,
        "有多个候选" if candidates else "无法判定（两表都不认识其父作用域，按直接子作用域处理）",
        root,
    )
    return root


def _rebuild_scope_checkpoints_v7(conn: sqlite3.Connection) -> None:
    """v7 迁移：旧形状的 scope_checkpoints 重建为「树根列 + 复合主键」，存量行逐行回填树根。

    SQLite 不能改主键，照 v2 events 重建的做法：读出旧行 → DROP → 按新 DDL 建 →
    写回，与盖戳同一事务（不留「新表 + 旧档位」的半升级态）。索引随旧表 DROP，
    由调用方随后的 IDX_SCOPE_CHECKPOINTS_SCOPE_DDL 重铺。表已是 v7 形状则不动。
    """
    if not _table_exists(conn, "scope_checkpoints") or _scope_checkpoints_v7_ok(conn):
        return
    rows = [dict(r) for r in conn.execute("SELECT * FROM scope_checkpoints").fetchall()]
    for row in rows:
        # 「有树根列而主键仍是单列」的半形态也走到这里：旧值作废，树根以回填为准
        row.pop(_V7_CHECKPOINT_ROOT, None)
    scope_roots: dict[tuple[str, str | None], set[str]] = {}
    roots_by_scope: dict[str, set[str]] = {}
    if _table_exists(conn, "scopes"):
        for scope_id, parent_scope_id, root_scope_id in conn.execute(
            "SELECT scope_id, parent_scope_id, root_scope_id FROM scopes"
        ):
            scope_roots.setdefault((scope_id, parent_scope_id), set()).add(root_scope_id)
            roots_by_scope.setdefault(scope_id, set()).add(root_scope_id)
    checkpoint_parents: dict[str, str | None] = {}
    for row in rows:
        checkpoint_parents.setdefault(row["scope_id"], row["parent_scope_id"])
    conn.execute("DROP TABLE scope_checkpoints")
    conn.execute(SCOPE_CHECKPOINTS_DDL)
    for row in rows:
        root = _checkpoint_tree_root(
            row["scope_id"], row["parent_scope_id"], scope_roots, roots_by_scope, checkpoint_parents
        )
        columns = ", ".join(row)
        conn.execute(
            f"INSERT INTO scope_checkpoints ({_V7_CHECKPOINT_ROOT}, {columns})"
            f" VALUES ({', '.join('?' for _ in range(len(row) + 1))})",
            [root, *row.values()],
        )


# ── 记录切片（导出 / 导入）────────────────────────────────────────

# runs 行里按路径映射改写的两列（设计稿 §8.4 第 1 处；驱动快照里的路径由 B3 的钩子改）
_SLICE_RUN_PATH_COLUMNS = ("work_dir", "program_ref")
# 成员列表 config_json 里不进切片的两个整键（凭据与 hook 设置，§8.8）
_SESSION_CONFIG_REDACTED = ("env_overrides", "hooks")


@dataclass
class LedgerSlice:
    """一个 run 的记录切片：8 张表的原始行（JSON 列保持文本），可整体序列化为 ledger.json。

    ``run`` 是 runs 行、``driver_state`` 是 run_driver_state 行（无快照时为空字典），
    其余是该 run 的行列表；由 ``export_ledger_slice`` 产出，``import_ledger_slice`` 消费。
    """

    run: dict[str, Any]
    run_sessions: list[dict[str, Any]]
    sessions: list[dict[str, Any]]
    driver_state: dict[str, Any]
    run_events: list[dict[str, Any]]
    handoff_relations: list[dict[str, Any]]
    scopes: list[dict[str, Any]]
    scope_checkpoints: list[dict[str, Any]]


def _remap_path(value: str | None, path_map: dict[str, str]) -> str | None:
    """按最长前缀改写一个路径字符串（前缀须落在路径段边界）；不命中则原样返回。

    规则只有 SDK 里的一份（``plugin.run_driver.remap_path``）：切片的路径列改键与
    恢复服务的驱动快照钩子共用。
    """
    return remap_path(value, path_map)


def _session_config_redacted(raw: str) -> dict[str, Any]:
    """成员列表 config_json 解析后剥掉 env_overrides 与 hooks 两个整键，其余键原样。"""
    config = json.loads(raw)
    for key in _SESSION_CONFIG_REDACTED:
        config.pop(key, None)
    return config


def _rekey_run_row(
    row: dict[str, Any],
    *,
    old_run_id: str,
    new_run_id: str,
    path_map: dict[str, str],
    status_override: str | None,
    labels: dict[str, str] | None,
) -> dict[str, Any]:
    """runs 行：换 run_id、按映射改两列路径、非终态才盖状态、labels 并入调用方键与来源 run。

    labels 的并入顺序：原 labels → 调用方传入的键 → ``parent_run_id`` / ``origin``（后两者
    是导入的事实，不可被调用方覆盖）。
    """
    row = dict(row)
    row["run_id"] = new_run_id
    for column in _SLICE_RUN_PATH_COLUMNS:
        row[column] = _remap_path(row.get(column), path_map)
    if status_override is not None and row["status"] not in TERMINAL_STATUSES:
        row["status"] = status_override
    merged = {
        **json.loads(row["labels"] or "{}"),
        **(labels or {}),
        "parent_run_id": old_run_id,
        "origin": "restored",
    }
    row["labels"] = json.dumps(merged)
    return row


def _rekey_session_row(
    row: dict[str, Any], *, old_run_id: str, new_run_id: str, path_map: dict[str, str]
) -> dict[str, Any]:
    """sessions 行：config_json 的 cwd 按映射改写、旁证的 run_id 换新；凭据与 hook 设置不落库。"""
    row = dict(row)
    config = _session_config_redacted(row["config_json"])
    if config.get("cwd"):
        config["cwd"] = _remap_path(config["cwd"], path_map)
    if config.get("run_id") == old_run_id:
        config["run_id"] = new_run_id
    row["config_json"] = json.dumps(config)
    return row


def _rekey_scope_row(
    row: dict[str, Any], *, old_root: str, new_root: str, path_map: dict[str, str]
) -> dict[str, Any]:
    """scopes 行：树根换新，根行 scope_id 与子行 parent_scope_id 里的根标识随之替换，workspace_ref 改路径段。"""
    row = dict(row)
    row["root_scope_id"] = new_root
    for key in ("scope_id", "parent_scope_id"):
        if row.get(key):
            row[key] = row[key].replace(old_root, new_root)
    row["workspace_ref"] = _remap_path(row.get("workspace_ref"), path_map)
    return row


def _rekey_checkpoint_row(row: dict[str, Any], *, old_root: str, new_root: str) -> dict[str, Any]:
    """scope_checkpoints 行：树根换新，标识列里的根作用域标识随之替换；checkpoint_id 的格式不变。"""
    row = dict(row)
    row["root_scope_id"] = new_root
    for key in ("checkpoint_id", "scope_id", "parent_scope_id"):
        if row.get(key):
            row[key] = row[key].replace(old_root, new_root)
    return row


def _insert_row(
    conn: sqlite3.Connection, table: str, row: dict[str, Any], *, drop: tuple[str, ...] = ()
) -> None:
    """导入事务内按行原样写入一张 run 族表：行键须为表列，drop 的列（自增主键）留给新库。"""
    unknown = set(row) - _table_columns(conn, table)
    if unknown:
        raise ValueError(f"{table} 行含未知列：{sorted(unknown)}")
    columns = [c for c in row if c not in drop]
    conn.execute(
        f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        [row[c] for c in columns],
    )


def _assert_restore_targets_free(
    conn: sqlite3.Connection, new_run_id: str, session_ids: list[str]
) -> None:
    """导入前置：新 run_id 与全部成员会话 id 都不在本库，否则 RestoreConflictError。"""
    if conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (new_run_id,)).fetchone():
        raise RestoreConflictError(f"run {new_run_id} 已存在于本库")
    if not session_ids:
        return
    marks = ",".join("?" for _ in session_ids)
    for sql in (
        f"SELECT id FROM sessions WHERE id IN ({marks})",
        f"SELECT session_id FROM run_sessions WHERE session_id IN ({marks})",
    ):
        hit = conn.execute(sql, session_ids).fetchone()
        if hit is not None:
            raise RestoreConflictError(
                f"成员会话 {hit[0]} 已存在于本库：同一份切片只能导入一次（会话 id 不重铸）"
            )


class RunStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        # 与 EventStore 同纪律：RLock 跨线程同步，异步方法经 asyncio.to_thread
        # 委托同步方法，不在事件循环线程内直接 acquire。
        self._lock = threading.RLock()
        # 单写连接复用：runs 族读写与事务内嵌名册行写全走此连接（均短查询）；
        # 持锁跨线程安全
        self._conn: sqlite3.Connection | None = None
        # 构造零落盘：账面库随首次访问初始化——boot 装配 run 平面（构造即持引用）
        # 不在无 session 环境建库
        self._schema_ready = False

    @staticmethod
    def _schema_complete(conn: sqlite3.Connection) -> bool:
        """幂等位：各档特征列 + 存储层约束 + user_version 档位。特征列探针防
        「缺列库被盖戳」——表在而缺列不算齐，否则 INSERT 会撞缺列；约束探针防
        「列齐而 UNIQUE(session_id)/FK 缺失」的库蒙混过关。
        """
        runs_cols = _table_columns(conn, "runs")
        runs_ok = (
            set(_V1_RUNS_FEATURES) <= runs_cols
            and set(_V2_RUNS_FEATURES) <= runs_cols
            and not (set(_RETIRED_RUNS_COLUMNS) & runs_cols)
        )
        sessions_ok = {n for n, _ in _V1_SESSIONS_ADDITIONS} <= _table_columns(
            conn, "run_sessions"
        ) and RunStore._sessions_constraints_ok(conn)
        # uuid 幂等列是 events v2 形状的特征列；表可缺（账面先建时本档内补）
        events_ok = "uuid" in _table_columns(conn, "events")
        # sessions 表由本档迁移一并铺（mint 与 sessions 表写入同事务的表前提）
        roster_ok = "native_session_id" in _table_columns(conn, "sessions")
        tables = {
            r[0]
            for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        }
        v3_ok = set(_V3_TABLES) <= tables
        v4_ok = set(_V4_RDS_FEATURES) <= _table_columns(conn, "run_driver_state")
        v5_ok = set(_V5_TABLES) <= tables
        v6_ok = set(_V6_TABLES) <= tables
        v7_ok = v5_ok and _scope_checkpoints_v7_ok(conn)
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        return (
            runs_ok
            and sessions_ok
            and events_ok
            and roster_ok
            and v3_ok
            and v4_ok
            and v5_ok
            and v6_ok
            and v7_ok
            and version >= SCHEMA_VERSION
        )

    @staticmethod
    def _sessions_constraints_ok(conn: sqlite3.Connection) -> bool:
        """UNIQUE 约束经自动索引实现（origin='u'），无法从 table_info 探知，
        须走 index_list/index_info；FK 同理走 foreign_key_list。
        """
        unique_ok = False
        for idx in conn.execute("PRAGMA index_list(run_sessions)").fetchall():
            if not idx[2]:
                continue
            cols = [r[2] for r in conn.execute(f'PRAGMA index_info("{idx[1]}")')]
            # 仅单列 UNIQUE(session_id) 约束 session 单值；PK (run_id, session_id)
            # 这类复合唯一索引不约束 session 单独唯一。
            if cols == ["session_id"]:
                unique_ok = True
        fk_ok = any(
            fk[2] == "runs" and fk[3] == "run_id" and fk[4] == "run_id"
            for fk in conn.execute("PRAGMA foreign_key_list(run_sessions)")
        )
        return unique_ok and fk_ok

    # ── 库初始化 ──────────────────────────────────────────────────

    @staticmethod
    def _claim_native_id_locked(
        conn: sqlite3.Connection,
        session_id: str,
        native_session_id: str,
    ) -> None:
        """最新绑定唯一持有人（换绑面）：清同 id 旧持有行并绑到本行。

        两条 UPDATE 天然幂等（同值重绑落同值行）；attach 新落行路径对
        自身的 UPDATE 落空由随后的 INSERT 补齐。
        """
        conn.execute(
            "UPDATE run_sessions SET native_session_id = NULL"
            " WHERE native_session_id = ? AND session_id != ?",
            (native_session_id, session_id),
        )
        conn.execute(
            "UPDATE run_sessions SET native_session_id = ? WHERE session_id = ?",
            (native_session_id, session_id),
        )

    def close(self) -> None:
        """释放单写连接（测试/工具释放文件级独占，如切换 journal_mode）；
        后续访问按需重连，schema 已就绪不重跑。
        """
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def create(
        self,
        program_ref: str,
        fmt: str,
        *,
        labels: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        status: str = RunStatus.RUNNING,
        kind: str = RunKind.WORKFLOW,
        work_dir: str | None = None,
        max_parallel: int | None = None,
    ) -> RunRecord:
        return await asyncio.to_thread(
            self._create_locked,
            program_ref,
            fmt,
            labels or {},
            params or {},
            status,
            kind,
            work_dir,
            max_parallel,
        )

    async def get(self, run_id: str) -> RunRecord:
        return await asyncio.to_thread(self._get_locked, run_id)

    async def finish(self, run_id: str, status: str, *, error: str | None = None) -> FinishResult:
        """给 run 写终态的唯一入口（非终态值拒、implicit 拒，守卫在 _finish_locked）。
        终态只落一次：先到的写入成功；后到的写同值不重复写（was_applied=False）；
        想写成不同的终态直接 raise。
        """
        return await asyncio.to_thread(self._finish_locked, run_id, status, error)

    # ── 异步面（事件循环侧调用）──

    async def update_status(self, run_id: str, status: str) -> RunRecord:
        """非终态迁移（pending/running/paused）——终态只能走 finish；不动档位列。"""
        return await asyncio.to_thread(self._update_state_locked, run_id, status)

    async def update_pause_state(
        self, run_id: str, status: str, pause_reason: str | None
    ) -> RunRecord:
        """非终态迁移并连同写暂停档位（user/auth/projection）；同态同档不写。"""
        return await asyncio.to_thread(self._update_state_locked, run_id, status, pause_reason)

    async def set_session_paused_by(
        self, run_id: str, session_id: str, paused_by: str | None
    ) -> None:
        """成员 session 组暂停归属记账（NULL/'user'/'run'）。"""
        await asyncio.to_thread(self._set_session_paused_by_locked, run_id, session_id, paused_by)

    async def reopen(self, run_id: str) -> RunRecord:
        """终态 run 重开：清 finished_at/error，留 reopened_at 审计，回 running。"""
        return await asyncio.to_thread(self._reopen_locked, run_id)

    async def attach_session(
        self,
        run_id: str,
        session_id: str,
        *,
        role: str = "executor",
        context: str | None = None,
        native_session_id: str | None = None,
    ) -> bool:
        """返回是否新落行（False = 已属本 run 的幂等 no-op）。"""
        return await asyncio.to_thread(
            self._attach_locked, run_id, session_id, role, context, native_session_id
        )

    async def mint_implicit(
        self,
        *,
        session_id: str,
        role: str = "executor",
        label: str = "",
        created_at: datetime | None = None,
        roster: dict | None = None,
    ) -> str:
        """铸隐式 run 并落首个成员行（单事务：无「有 run 无成员」的半截态）。

        隐式 run 无程序、无驱动、无 run 根目录；label=session 名；created_at
        对齐 session。roster 给定时 sessions 表行随 mint 同事务落账（session 创建入口单事务），
        其 config_json 无 run_id 时由铸号在事务内注入（旁证首次落库即带归属）。
        返回新 run_id。
        """
        return await asyncio.to_thread(
            self._mint_implicit_locked, session_id, role, label, created_at, roster
        )

    async def discard_affiliation(
        self,
        session_id: str,
        *,
        delete_roster: bool = False,
        only_if_orphan: bool = False,
    ) -> str | None:
        """回滚清理：删归属行；隐式 run 归零成员时连 run 行一起删（单事务）。

        delete_roster=True 时在同一事务中删除 sessions 表中的会话记录。
        only_if_orphan 仅清理 sessions 表中没有对应记录的隐式归属。
        """
        return await asyncio.to_thread(
            self._discard_affiliation_locked, session_id, delete_roster, only_if_orphan
        )

    async def list_session_ids(self, run_id: str) -> list[str]:
        """run 名下成员 session id（按 attached_at 序；全行读走 list_run_sessions）。"""
        return await asyncio.to_thread(self._list_session_ids_locked, run_id)

    async def list_run_affiliations(self) -> list[SessionRunAffiliationRecord]:
        """全部归属行（归属缓存重建的权威源）。"""
        return await asyncio.to_thread(self._list_run_affiliations_locked)

    async def has_runs_table(self) -> bool:
        """runs 族表是否已存在（boot 恢复守卫）；只读探测，不初始化 schema。"""
        return await asyncio.to_thread(self._has_runs_table_locked)

    async def list_runs(
        self,
        *,
        include_implicit: bool = False,
        status: str | None = None,
    ) -> list[RunRecord]:
        """run 列表：消费面默认过滤隐式（对话噪声不淹没显式 run）。"""
        return await asyncio.to_thread(self._list_runs_locked, include_implicit, status)

    async def list_run_sessions(self, run_id: str) -> list[SessionRunAffiliationRecord]:
        """run 名下成员 session 行（按 attached_at 序；world 与 API sessions 共用）。"""
        return await asyncio.to_thread(self._list_run_sessions_locked, run_id)

    async def session_in_run(self, run_id: str, session_id: str) -> bool:
        """成员隶属判定（单行定向查询；成员操作前置守卫）。"""
        return await asyncio.to_thread(self._session_in_run_locked, run_id, session_id)

    async def set_session_context(self, run_id: str, session_id: str, context: str | None) -> None:
        """成员标签补记：归属行由激活钩子先落，context 由执行面补写。"""
        await asyncio.to_thread(self._set_session_context_locked, run_id, session_id, context)

    async def set_session_native_id(self, session_id: str, native_session_id: str) -> None:
        """native 会话 id 记账（最新绑定唯一持有人：先清同 id 旧持有行）。"""
        await asyncio.to_thread(self._set_session_native_id_locked, session_id, native_session_id)

    async def replace_native_route(
        self, session_id: str, *, expected: str | None, replacement: str | None
    ) -> bool:
        """按原值释放或恢复路由，不覆盖其他会话在此期间取得的绑定。"""
        return await asyncio.to_thread(
            self._replace_native_route_locked, session_id, expected, replacement
        )

    async def find_session_by_native_id(self, native_session_id: str) -> str | None:
        """native id → Workflow Controller session（hook 路由的权威源查询）。"""
        return await asyncio.to_thread(self._find_session_by_native_id_locked, native_session_id)

    async def save_driver_state(self, run_id: str, blob: dict) -> None:
        """驱动快照（最新）覆盖写；核心不解析 blob。"""
        await asyncio.to_thread(self._save_driver_state_locked, run_id, blob)

    def save_driver_state_sync(self, run_id: str, blob: dict) -> None:
        """驱动决策线程的同步 checkpoint；返回时最新快照已提交。"""
        self._save_driver_state_locked(run_id, blob)

    async def load_driver_state(self, run_id: str) -> dict | None:
        """读驱动最新快照；无则 None。"""
        return await asyncio.to_thread(self._load_driver_state_locked, run_id)

    def load_driver_state_sync(self, run_id: str) -> dict | None:
        """同步面：读驱动最新快照，无则 None。

        事件循环外线程（如驱动决策线程验证检查点轮内提交）的读取通道，
        与 save_driver_state_sync 检查点端口成对。
        """
        return self._load_driver_state_locked(run_id)

    async def save_driver_projection(self, run_id: str, projection: dict) -> None:
        """终态投影覆盖写（仅最新；视图面数据，不入快照历史）。"""
        await asyncio.to_thread(self._save_driver_projection_locked, run_id, projection)

    async def load_driver_projection(self, run_id: str) -> dict | None:
        """读终态投影；未落盘（非终态 / 收尾投影失败 / v4 前旧库）为 None。"""
        return await asyncio.to_thread(self._load_driver_projection_locked, run_id)

    def load_driver_projection_sync(self, run_id: str) -> dict | None:
        """同步面：读终态投影，无则 None（导出装配的单线程批量读）。"""
        return self._load_driver_projection_locked(run_id)

    async def append_driver_snapshot(self, run_id: str, blob: dict) -> int | None:
        """边界快照追加历史：内容哈希去重，未变不入行；返回新行 id 或 None。"""
        return await asyncio.to_thread(self._append_driver_snapshot_locked, run_id, blob)

    async def list_driver_snapshots(self, run_id: str) -> list[dict]:
        """快照历史（(run_id, seq) 有序，导出与回放的数据面）。"""
        return await asyncio.to_thread(self._list_driver_snapshots_locked, run_id)

    async def latest_driver_snapshot_id(self, run_id: str) -> int | None:
        """该 run 最新历史快照行 id（从未追加过为 None）。"""
        return await asyncio.to_thread(self._latest_driver_snapshot_id_locked, run_id)

    async def delete_run(self, run_id: str) -> list[str] | None:
        """单库单事务级联删除，可重复调用；返回成员 session id 清单，run 不存在返回 None。"""
        return await asyncio.to_thread(self._delete_run_locked, run_id)

    async def export_ledger_slice(self, run_id: str) -> LedgerSlice:
        """只读导出：一个读事务取齐该 run 在 8 张表的行（成员 config_json 剥 env_overrides / hooks）。"""
        return await asyncio.to_thread(self._export_ledger_slice_locked, run_id)

    async def import_ledger_slice(
        self,
        slice: LedgerSlice,
        *,
        new_run_id: str,
        path_map: dict[str, str],
        status_override: str | None = None,
        labels: dict[str, str] | None = None,
    ) -> RunRecord:
        """单事务导入：盖上新 run_id 与路径映射写回 8 张表，返回新 run 记录。

        成员会话 id 或新 run_id 已存在于本库 → RestoreConflictError；任一步失败整体
        回滚。``status_override`` 只盖非终态快照（恢复服务传 "paused"），终态保持。
        ``labels`` 并入原 labels 之后、``parent_run_id`` / ``origin`` 之前（恢复服务
        经它传 parent_state_id、restore_paths 等；后两者不可被覆盖）。
        """
        return await asyncio.to_thread(
            self._import_ledger_slice_locked, slice, new_run_id, path_map, status_override, labels
        )

    def _connect(self) -> sqlite3.Connection:
        # isolation_level=None（显式事务）：DDL 与 user_version 盖戳需同一事务，
        # 而 python-sqlite3 的隐式事务只覆盖 DML，不含 DDL/PRAGMA。
        # FK 是每连接开关——建而未启等于没有。
        if self._conn is None:
            self._conn = open_sqlite_connection(self.db_path, foreign_keys=True)
        if not self._schema_ready:
            self._init_db()
        return self._conn

    def _init_db(self) -> None:
        conn = self._conn
        if conn is None:
            raise RuntimeError("连接未初始化：_init_db 仅应经 _connect 抵达")
        self._ensure_schema(conn)
        conn.execute(IDX_RUN_SESSIONS_NATIVE_DDL)
        self._ensure_wal(conn)
        self._schema_ready = True

    def _ensure_schema(self, conn: sqlite3.Connection) -> None:
        """v2 迁移单显式事务：全部 DDL 与 user_version 盖戳同事务，重放幂等
        （user_version 守卫）——不存在「新形状表 + 旧档位」的半升级态。
        """
        if self._schema_complete(conn):
            return
        self._assert_migratable(conn)
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(_RUNS_DDL)
            conn.execute(_RUN_SESSIONS_DDL)
            runs_cols = _table_columns(conn, "runs")
            if "pause_reason" not in runs_cols:
                conn.execute("ALTER TABLE runs ADD COLUMN pause_reason TEXT")
            if "max_parallel" not in runs_cols:
                conn.execute("ALTER TABLE runs ADD COLUMN max_parallel INTEGER")
            for legacy in _RETIRED_RUNS_COLUMNS:
                if legacy in runs_cols:
                    conn.execute(f"ALTER TABLE runs DROP COLUMN {legacy}")
            # events 旧形状（TEXT 主键、无维度列）整体 DROP 重建，零存量不搬数据
            events_cols = _table_columns(conn, "events")
            if events_cols and "uuid" not in events_cols:
                conn.execute("DROP TABLE events")
            conn.execute(EVENTS_DDL)
            conn.execute(IDX_EVENTS_SESSION_DDL)
            conn.execute(IDX_EVENTS_RUN_DDL)
            conn.execute(RUN_EVENTS_DDL)
            conn.execute(IDX_RUN_EVENTS_DDL)
            ensure_sessions_table(conn)
            conn.execute(RUN_DRIVER_STATE_DDL)
            # v4：旧档库补终态投影列（表可缺——本档内建）
            if "projection" not in _table_columns(conn, "run_driver_state"):
                conn.execute("ALTER TABLE run_driver_state ADD COLUMN projection TEXT")
            conn.execute(RUN_DRIVER_SNAPSHOTS_DDL)
            conn.execute(IDX_RDS_HIST_DDL)
            conn.execute(SCOPE_CHECKPOINTS_DDL)
            # v7：旧形状的 scope_checkpoints 重建为复合主键并回填树根（要查 scopes 表，
            # 故先铺 v6 表）；随表 DROP 的索引在重建之后重铺
            conn.execute(SCOPES_DDL)
            _rebuild_scope_checkpoints_v7(conn)
            conn.execute(IDX_SCOPE_CHECKPOINTS_SCOPE_DDL)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    def _assert_migratable(self, conn: sqlite3.Connection) -> None:
        """schema 不齐一律 fail-fast：阶梯之外只可能是施工残骸，零存量下删库
        重建即可，不做原地补列/整表重建。
        """
        runs_cols = _table_columns(conn, "runs")
        if runs_cols and not set(_V1_RUNS_FEATURES) <= runs_cols:
            raise RuntimeError(
                f"{self.db_path}：runs 表缺 v1 特征列（现有 {sorted(runs_cols)}）——"
                "schema 不齐，删库重建即可"
            )
        sessions_cols = _table_columns(conn, "run_sessions")
        if sessions_cols and (
            not {n for n, _ in _V1_SESSIONS_ADDITIONS} <= sessions_cols
            or not RunStore._sessions_constraints_ok(conn)
        ):
            raise RuntimeError(
                f"{self.db_path}：run_sessions 表列/约束不齐"
                "（UNIQUE(session_id)/FK 缺失）——schema 不齐，删库重建即可"
            )

    # ── 同步面（RLock 内）──

    def _ensure_wal(self, conn: sqlite3.Connection) -> None:
        """每次启动无条件核对 WAL：schema 已完整时若上次启动在事务提交与设 WAL
        之间崩溃，库会永留 DELETE 模式而稳态 boot 不再补救。journal_mode 切换
        失败不抛错，须核对返回值。
        """
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        if mode == "wal":
            return
        got = str(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]).lower()
        if got != "wal":
            raise RuntimeError(
                f"{self.db_path} journal_mode 无法切换为 WAL（实际 {got}）——"
                "并发读写纪律失效，请检查文件系统后重启"
            )

    def _has_runs_table_locked(self) -> bool:
        with self._lock:
            if not self.db_path.exists():
                return False
            try:
                conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
            except sqlite3.Error:
                # 探测失败按有记录处理：走正常访问路径，不静默跳过恢复
                return True
            try:
                row = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='runs'"
                ).fetchone()
                return row is not None
            finally:
                conn.close()

    def _create_locked(
        self,
        program_ref: str,
        fmt: str,
        labels: dict[str, str],
        params: dict[str, str],
        status: str = RunStatus.RUNNING,
        kind: str = RunKind.WORKFLOW,
        work_dir: str | None = None,
        max_parallel: int | None = None,
    ) -> RunRecord:
        if status not in NON_TERMINAL_STATUSES:
            raise ValueError(
                f"mint 只能落非终态（{'/'.join(NON_TERMINAL_STATUSES)}），收到：{status!r}"
            )
        if kind not in RunKind.__members__.values():
            raise ValueError(f"kind 只能是 {'/'.join(k.value for k in RunKind)}，收到：{kind!r}")
        validate_kind_format(str(kind), fmt)
        rec = RunRecord(
            run_id=uuid.uuid4().hex[:12],
            program_ref=program_ref,
            format=fmt,
            status=str(status),
            kind=str(kind),
            work_dir=work_dir,
            labels=dict(labels),
            params=dict(params),
            max_parallel=max_parallel,
        )
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO runs (run_id, program_ref, format, status, kind,"
                " work_dir, labels, params, max_parallel, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    rec.run_id,
                    rec.program_ref,
                    rec.format,
                    rec.status,
                    rec.kind,
                    rec.work_dir,
                    json.dumps(rec.labels),
                    json.dumps(rec.params),
                    rec.max_parallel,
                    rec.created_at.isoformat(),
                ),
            )
        return rec

    def _get_locked(self, run_id: str) -> RunRecord:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if row is None:
            raise RunNotFoundError(run_id)
        return _to_record(row)

    def _finish_locked(self, run_id: str, status: str, error: str | None) -> FinishResult:
        if status not in TERMINAL_STATUSES:
            raise ValueError(f"终态只能是 {'/'.join(TERMINAL_STATUSES)}，收到：{status!r}")
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise RunNotFoundError(run_id)
            current = _to_record(row)
            if current.kind == RunKind.IMPLICIT:
                raise ValueError(
                    f"run {run_id} 是 kind=implicit（状态=成员投影，"
                    "不进 finish/reopen 终态机——对话是循环的，隐式 run 永不落终态）"
                )
            if current.finished_at is not None and current.status != status:
                raise ValueError(f"run {run_id} 终态已是 {current.status}，不许改判为 {status}")
            if current.finished_at is not None:  # 终态已落且与请求相同：本次不写，原样返回
                return FinishResult(record=current, was_applied=False)
            conn.execute(
                "UPDATE runs SET status = ?, finished_at = ?, error = ?,"
                " pause_reason = NULL WHERE run_id = ?",
                (status, datetime.now(tz=UTC).isoformat(), error, run_id),
            )
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return FinishResult(record=_to_record(row), was_applied=True)

    def _update_state_locked(
        self, run_id: str, status: str, pause_reason: str | None | object = _KEEP_PAUSE
    ) -> RunRecord:
        """同步面：非终态迁移守卫（非词表值拒/已终态拒/同态不写，原样返回）。

        带 pause_reason 时连同写档位（同态同档不写）；缺省哨兵不动档位列。
        """
        if status not in NON_TERMINAL_STATUSES:
            raise ValueError(
                f"非终态迁移只能落 {'/'.join(NON_TERMINAL_STATUSES)}，"
                f"终态走 finish，收到：{status!r}"
            )
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise RunNotFoundError(run_id)
            current = _to_record(row)
            if current.status in TERMINAL_STATUSES:
                raise ValueError(
                    f"run {run_id} 已终态（{current.status}），非终态迁移被拒（重开走 reopen）"
                )
            if current.status == status and (
                pause_reason is _KEEP_PAUSE or current.pause_reason == pause_reason
            ):
                return current
            if pause_reason is _KEEP_PAUSE:
                conn.execute(
                    "UPDATE runs SET status = ? WHERE run_id = ?",
                    (str(status), run_id),
                )
            else:
                conn.execute(
                    "UPDATE runs SET status = ?, pause_reason = ? WHERE run_id = ?",
                    (str(status), pause_reason, run_id),
                )
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return _to_record(row)

    def _set_session_paused_by_locked(
        self, run_id: str, session_id: str, paused_by: str | None
    ) -> None:
        """同步面：成员 session 组暂停归属列写（行不存在时静默 no-op）。"""
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE run_sessions SET paused_by = ? WHERE run_id = ? AND session_id = ?",
                (paused_by, run_id, session_id),
            )

    def _reopen_locked(self, run_id: str) -> RunRecord:
        """同步面：仅终态且非 implicit 可重开，回 running 并留 reopened_at 审计。"""
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise RunNotFoundError(run_id)
            current = _to_record(row)
            if current.kind == RunKind.IMPLICIT:
                raise ValueError(
                    f"run {run_id} 是 kind=implicit（状态=成员投影，不进 finish/reopen 终态机）"
                )
            if current.status not in TERMINAL_STATUSES:
                raise ValueError(f"run {run_id} 非终态（{current.status}），无从 reopen")
            conn.execute(
                "UPDATE runs SET status = ?, finished_at = NULL, error = NULL,"
                " pause_reason = NULL, reopened_at = ? WHERE run_id = ?",
                (RunStatus.RUNNING, datetime.now(tz=UTC).isoformat(), run_id),
            )
            row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return _to_record(row)

    def _attach_locked(
        self,
        run_id: str,
        session_id: str,
        role: str,
        context: str | None,
        native_session_id: str | None,
    ) -> bool:
        """同步面：归属行落账——已属本 run 幂等 False，跨 run 冲突 raise。"""
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if row is None:
                raise RunNotFoundError(run_id)
            owned = conn.execute(
                "SELECT run_id FROM run_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if owned is not None:
                if owned["run_id"] != run_id:
                    # 不用 INSERT OR IGNORE——它会把跨 run 冲突一并吞掉
                    raise ValueError(
                        f"session {session_id} 已属于 run {owned['run_id']}，"
                        f"不能再挂到 run {run_id}（归属转移走 adopt/detach）"
                    )
                # 已属本 run：幂等 no-op——native id 若提供仍走唯一持有人记账，
                # 静默丢弃会让恢复路重挂的绑定退回线性扫兜底
                if native_session_id is None:
                    return False
                self._claim_native_id_locked(conn, session_id, native_session_id)
                return False
            if native_session_id is not None:
                # 最新绑定唯一持有人：新行落账前先清同 id 旧持有行
                self._claim_native_id_locked(conn, session_id, native_session_id)
            conn.execute(
                "INSERT INTO run_sessions (run_id, session_id, role, context,"
                " native_session_id) VALUES (?, ?, ?, ?, ?)",
                (run_id, session_id, role, context, native_session_id),
            )
            return True

    def _list_session_ids_locked(self, run_id: str) -> list[str]:
        """同步面：run 名下 session_id 清单（按 attached_at 序）。"""
        with self._lock, self._connect() as conn:
            exists = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if exists is None:
                raise RunNotFoundError(run_id)
            rows = conn.execute(
                "SELECT session_id FROM run_sessions WHERE run_id = ?"
                " ORDER BY attached_at, session_id",
                (run_id,),
            ).fetchall()
        return [r["session_id"] for r in rows]

    def _list_run_affiliations_locked(self) -> list[SessionRunAffiliationRecord]:
        """同步面：读全表归属行。"""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT session_id, run_id, role, context, native_session_id, paused_by"
                " FROM run_sessions"
            ).fetchall()
        return _rows_to_affiliations(rows)

    def _list_runs_locked(
        self,
        include_implicit: bool,
        status: str | None,
    ) -> list[RunRecord]:
        """同步面：按隐式过滤/状态条件读 run 行。

        单条聚合 SQL（LEFT JOIN 成员表与名册，GROUP BY 聚合成员计数）——
        含隐式 run 的全量列表不得逐 run 查成员。
        """
        conds, args = [], []
        if not include_implicit:
            conds.append("runs.kind != 'implicit'")
        if status is not None:
            conds.append("runs.status = ?")
            args.append(str(status))
        where = f" WHERE {' AND '.join(conds)}" if conds else ""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT runs.*,"
                " COUNT(rs.session_id) AS member_count,"
                " COALESCE(SUM(s.state = 'running'), 0) AS running_count"
                " FROM runs"
                " LEFT JOIN run_sessions rs ON rs.run_id = runs.run_id"
                " LEFT JOIN sessions s ON s.id = rs.session_id"
                f"{where}"
                " GROUP BY runs.run_id"
                " ORDER BY runs.created_at, runs.run_id",
                args,
            ).fetchall()
        records = []
        for row in rows:
            record = _to_record(row)
            record.member_count = row["member_count"]
            record.running_count = row["running_count"]
            records.append(record)
        return records

    def _list_run_sessions_locked(self, run_id: str) -> list[SessionRunAffiliationRecord]:
        """同步面：run 名下成员 session 行（按 attached_at 序）。"""
        with self._lock, self._connect() as conn:
            exists = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if exists is None:
                raise RunNotFoundError(run_id)
            rows = conn.execute(
                "SELECT session_id, run_id, role, context, native_session_id, paused_by"
                " FROM run_sessions WHERE run_id = ?"
                " ORDER BY attached_at, session_id",
                (run_id,),
            ).fetchall()
        return _rows_to_affiliations(rows)

    def _session_in_run_locked(self, run_id: str, session_id: str) -> bool:
        """同步面：session 是否为 run 成员。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM run_sessions WHERE run_id = ? AND session_id = ?",
                (run_id, session_id),
            ).fetchone()
            return row is not None

    def _set_session_context_locked(
        self, run_id: str, session_id: str, context: str | None
    ) -> None:
        """同步面：成员标签写；行不存在或同值不写（热路径免冗余写）。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT context FROM run_sessions WHERE run_id = ? AND session_id = ?",
                (run_id, session_id),
            ).fetchone()
            if row is None or row["context"] == context:
                return
            conn.execute(
                "UPDATE run_sessions SET context = ? WHERE run_id = ? AND session_id = ?",
                (context, run_id, session_id),
            )

    def _set_session_native_id_locked(self, session_id: str, native_session_id: str) -> None:
        """同步面：native id 记账（最新绑定唯一持有人）。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM run_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                return
            self._claim_native_id_locked(conn, session_id, native_session_id)

    def _replace_native_route_locked(
        self, session_id: str, expected: str | None, replacement: str | None
    ) -> bool:
        """在同一条 UPDATE 中检查当前绑定和目标 ID 的归属。"""
        with self._lock, self._connect() as conn:
            cursor = conn.execute(
                "UPDATE run_sessions SET native_session_id = ?"
                " WHERE session_id = ? AND native_session_id IS ?"
                " AND NOT EXISTS (SELECT 1 FROM run_sessions WHERE native_session_id = ?)",
                (replacement, session_id, expected, replacement),
            )
            return cursor.rowcount == 1

    def _find_session_by_native_id_locked(self, native_session_id: str) -> str | None:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT session_id FROM run_sessions WHERE native_session_id = ? LIMIT 1",
                (native_session_id,),
            ).fetchone()
        return row["session_id"] if row else None

    def _save_driver_state_locked(self, run_id: str, blob: dict) -> None:
        """同步面：最新快照覆盖写。未列名的 projection 随 REPLACE 清空——
        终态投影只在收尾快照之后落盘，任何后续快照（如重启续跑）使其失效。
        """
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO run_driver_state (run_id, blob, updated_at)"
                " VALUES (?, ?, ?)",
                (run_id, json.dumps(blob, default=str), datetime.now(tz=UTC).isoformat()),
            )

    def _save_driver_projection_locked(self, run_id: str, projection: dict) -> None:
        """同步面：终态投影覆盖写；快照行不存在时 no-op（收尾前必有最终快照）。"""
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE run_driver_state SET projection = ? WHERE run_id = ?",
                (json.dumps(projection, default=str), run_id),
            )

    def _load_driver_projection_locked(self, run_id: str) -> dict | None:
        """同步面：读终态投影，无则 None。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT projection FROM run_driver_state WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        return (
            json.loads(row["projection"])
            if row is not None and row["projection"] is not None
            else None
        )

    def _load_driver_state_locked(self, run_id: str) -> dict | None:
        """同步面：读最新快照，无则 None。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT blob FROM run_driver_state WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        return json.loads(row["blob"]) if row is not None else None

    def _append_driver_snapshot_locked(self, run_id: str, blob: dict) -> int | None:
        """同步面：历史快照追加，内容哈希去重；返回新行 id 或 None。"""
        text = json.dumps(blob, default=str, sort_keys=True)
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        with self._lock, self._connect() as conn:
            last = conn.execute(
                "SELECT content_hash FROM run_driver_snapshots WHERE run_id = ?"
                " ORDER BY seq DESC LIMIT 1",
                (run_id,),
            ).fetchone()
            if last is not None and last["content_hash"] == digest:
                return None
            max_seq = conn.execute(
                "SELECT MAX(seq) FROM run_driver_snapshots WHERE run_id = ?",
                (run_id,),
            ).fetchone()[0]
            cur = conn.execute(
                "INSERT INTO run_driver_snapshots (run_id, seq, blob, content_hash)"
                " VALUES (?, ?, ?, ?)",
                (run_id, (max_seq or 0) + 1, text, digest),
            )
            return int(cur.lastrowid)

    def _latest_driver_snapshot_id_locked(self, run_id: str) -> int | None:
        """同步面：最新历史快照行 id。"""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT id FROM run_driver_snapshots WHERE run_id = ? ORDER BY seq DESC LIMIT 1",
                (run_id,),
            ).fetchone()
        return int(row["id"]) if row is not None else None

    def _list_driver_snapshots_locked(self, run_id: str) -> list[dict]:
        """同步面：快照历史按 seq 有序读出。"""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT seq, blob, content_hash, created_at"
                " FROM run_driver_snapshots WHERE run_id = ? ORDER BY seq",
                (run_id,),
            ).fetchall()
        return [
            {
                "seq": r["seq"],
                "blob": json.loads(r["blob"]),
                "content_hash": r["content_hash"],
                "created_at": r["created_at"],
            }
            for r in rows
        ]

    def _delete_run_locked(self, run_id: str) -> list[str] | None:
        """同步面：级联删除单事务。

        成员数据（events/loop_results/evaluations/handoff_relations）按
        run_sessions 子查询定位后删——早期未打 run_id 戳的事件也靠名册行
        找到，故先删数据后删名册；handoff 两端任一指向成员即删（对齐
        delete_session 口径）；成员的 sessions/run_sessions 行随 run 删，
        不留指向已删 run 的残留；已脱离的 session 不追删，残留 run_id
        戳只是历史痕迹。作用域树的两张表（scopes / scope_checkpoints）按
        树根随 run 连删——此前残留在库，导出切片要带上、导入要改键。
        """
        session_subquery = "SELECT session_id FROM run_sessions WHERE run_id = ?"
        root = tree_root_scope_id(run_id)
        with self._lock, self._connect() as conn:
            exists = conn.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            if exists is None:
                return None
            conn.execute("BEGIN IMMEDIATE")
            try:
                # loop_results 先于 evaluations：前者持对后者的外键引用
                for table in ("events", "loop_results", "evaluations"):
                    conn.execute(
                        f"DELETE FROM {table} WHERE session_id IN ({session_subquery})",
                        (run_id,),
                    )
                conn.execute(
                    "DELETE FROM handoff_relations"
                    f" WHERE from_session_id IN ({session_subquery})"
                    f" OR to_session_id IN ({session_subquery})",
                    (run_id, run_id),
                )
                session_ids = [
                    r["session_id"] for r in conn.execute(session_subquery, (run_id,)).fetchall()
                ]
                conn.execute(f"DELETE FROM sessions WHERE id IN ({session_subquery})", (run_id,))
                conn.execute("DELETE FROM run_sessions WHERE run_id = ?", (run_id,))
                conn.execute("DELETE FROM run_events WHERE run_id = ?", (run_id,))
                conn.execute("DELETE FROM run_driver_snapshots WHERE run_id = ?", (run_id,))
                conn.execute("DELETE FROM run_driver_state WHERE run_id = ?", (run_id,))
                conn.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))
                delete_scope_rows_for_tree(conn, root)
                delete_checkpoint_rows_for_tree(conn, root)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return session_ids

    def _export_ledger_slice_locked(self, run_id: str) -> LedgerSlice:
        """同步面：一个读事务（同一快照）取齐 8 张表；成员 config_json 剥键后返回。"""
        members = "SELECT session_id FROM run_sessions WHERE run_id = ?"
        root = tree_root_scope_id(run_id)
        queries = {
            "run_sessions": (
                "SELECT * FROM run_sessions WHERE run_id = ? ORDER BY attached_at, session_id",
                (run_id,),
            ),
            "sessions": (f"SELECT * FROM sessions WHERE id IN ({members}) ORDER BY id", (run_id,)),
            "driver_state": ("SELECT * FROM run_driver_state WHERE run_id = ?", (run_id,)),
            "run_events": ("SELECT * FROM run_events WHERE run_id = ? ORDER BY id", (run_id,)),
            "handoff_relations": (
                "SELECT * FROM handoff_relations"
                f" WHERE from_session_id IN ({members}) OR to_session_id IN ({members}) ORDER BY id",
                (run_id, run_id),
            ),
            "scopes": ("SELECT * FROM scopes WHERE root_scope_id = ? ORDER BY seq", (root,)),
            "scope_checkpoints": (
                "SELECT * FROM scope_checkpoints WHERE root_scope_id = ?"
                " ORDER BY created_at, checkpoint_id",
                (root,),
            ),
        }
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN")
            try:
                run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
                if run is None:
                    raise RunNotFoundError(run_id)
                tables = {
                    name: [dict(r) for r in conn.execute(sql, params).fetchall()]
                    for name, (sql, params) in queries.items()
                }
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        for row in tables["sessions"]:
            row["config_json"] = json.dumps(_session_config_redacted(row["config_json"]))
        driver_state = tables["driver_state"]
        return LedgerSlice(
            run=dict(run),
            run_sessions=tables["run_sessions"],
            sessions=tables["sessions"],
            driver_state=driver_state[0] if driver_state else {},
            run_events=tables["run_events"],
            handoff_relations=tables["handoff_relations"],
            scopes=tables["scopes"],
            scope_checkpoints=tables["scope_checkpoints"],
        )

    def _import_ledger_slice_locked(
        self,
        slice: LedgerSlice,
        new_run_id: str,
        path_map: dict[str, str],
        status_override: str | None,
        labels: dict[str, str] | None,
    ) -> RunRecord:
        """同步面：BEGIN IMMEDIATE 单事务写 8 张表并改键；任一步失败整体回滚。

        写入顺序按外键依赖：runs 先行（run_sessions / run_driver_state 引用它），
        作用域两表经各自存储的行写入面落在最后。自增主键让新库重新编号。
        """
        if status_override is not None and status_override not in NON_TERMINAL_STATUSES:
            raise ValueError(
                f"status_override 只能是非终态（{'/'.join(NON_TERMINAL_STATUSES)}），"
                f"收到：{status_override!r}"
            )
        if not _RUN_ID_RE.fullmatch(new_run_id):
            raise ValueError(
                f"new_run_id 须为 12 位十六进制（与 uuid4().hex[:12] 同形），收到：{new_run_id!r}"
            )
        old_run_id = slice.run["run_id"]
        old_root, new_root = tree_root_scope_id(old_run_id), tree_root_scope_id(new_run_id)
        session_ids = sorted(
            {r["session_id"] for r in slice.run_sessions} | {r["id"] for r in slice.sessions}
        )
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                _assert_restore_targets_free(conn, new_run_id, session_ids)
                _insert_row(
                    conn,
                    "runs",
                    _rekey_run_row(
                        slice.run,
                        old_run_id=old_run_id,
                        new_run_id=new_run_id,
                        path_map=path_map,
                        status_override=status_override,
                        labels=labels,
                    ),
                )
                for row in slice.run_sessions:
                    _insert_row(conn, "run_sessions", {**row, "run_id": new_run_id})
                for row in slice.sessions:
                    _insert_row(
                        conn,
                        "sessions",
                        _rekey_session_row(
                            row, old_run_id=old_run_id, new_run_id=new_run_id, path_map=path_map
                        ),
                    )
                if slice.driver_state:
                    _insert_row(
                        conn, "run_driver_state", {**slice.driver_state, "run_id": new_run_id}
                    )
                for row in slice.run_events:
                    _insert_row(conn, "run_events", {**row, "run_id": new_run_id}, drop=("id",))
                for row in slice.handoff_relations:
                    _insert_row(conn, "handoff_relations", row, drop=("id",))
                insert_scope_rows(
                    conn,
                    new_root,
                    [
                        _rekey_scope_row(r, old_root=old_root, new_root=new_root, path_map=path_map)
                        for r in slice.scopes
                    ],
                )
                insert_checkpoint_rows(
                    conn,
                    new_root,
                    [
                        _rekey_checkpoint_row(r, old_root=old_root, new_root=new_root)
                        for r in slice.scope_checkpoints
                    ],
                )
                saved = conn.execute(
                    "SELECT * FROM runs WHERE run_id = ?", (new_run_id,)
                ).fetchone()
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return _to_record(saved)

    def _mint_implicit_locked(
        self,
        session_id: str,
        role: str,
        label: str,
        created_at: datetime | None,
        roster: dict | None,
    ) -> str:
        """同步面：铸隐式 run + 首成员行（+ 可选 sessions 表行）单事务。"""
        run_id = uuid.uuid4().hex[:12]
        stamp = (created_at or datetime.now(tz=UTC)).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO runs (run_id, program_ref, format, status, kind,"
                    " labels, params, created_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        run_id,
                        "",
                        "",
                        RunStatus.RUNNING,
                        RunKind.IMPLICIT,
                        json.dumps({"name": label} if label else {}),
                        "{}",
                        stamp,
                    ),
                )
                conn.execute(
                    "INSERT INTO run_sessions (run_id, session_id, role) VALUES (?, ?, ?)",
                    (run_id, session_id, role),
                )
                if roster is not None:
                    # roster 在铸号前序列化（run_id 事后才可知），旁证在此补齐——
                    # 首次落库即带归属，不等下一次 persist
                    _stamp_roster_run_id(roster, run_id)
                    upsert_session_roster(conn, roster)
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return run_id

    # ── sessions 表事务内嵌写面（与 runs 族同连接——记录原子的连接前提；
    #     普通单行写归 EventStore 写连接）──

    def _discard_affiliation_locked(
        self,
        session_id: str,
        delete_roster: bool,
        only_if_orphan: bool,
    ) -> str | None:
        """同步面：删归属行；隐式 run 归零成员时连删 run 行（+ 可选 sessions 表行）单事务。"""
        run_id: str | None = None
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                # 配置损坏也会导致会话未入池。删除前在同一事务内确认会话记录不存在且仍属隐式 Run。
                sql = "SELECT run_id FROM run_sessions WHERE session_id = ?"
                if only_if_orphan:
                    sql += (
                        " AND NOT EXISTS (SELECT 1 FROM sessions WHERE id = run_sessions.session_id)"
                        " AND EXISTS (SELECT 1 FROM runs WHERE run_id = run_sessions.run_id"
                        " AND kind = 'implicit')"
                    )
                row = conn.execute(sql, (session_id,)).fetchone()
                if row is not None:
                    run_id = row["run_id"]
                    conn.execute(
                        "DELETE FROM run_sessions WHERE session_id = ?",
                        (session_id,),
                    )
                    _delete_run_if_implicit_and_empty(conn, run_id)
                if delete_roster and not only_if_orphan:
                    conn.execute("DELETE FROM sessions WHERE id = ?", (session_id,))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return run_id
