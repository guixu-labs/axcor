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

"""RunStore 记录切片：导出形状、单事务带改键的导入、delete_run 补删作用域两表。"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any

import pytest

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    ScopeCheckpoint,
)
from workflow_controller.core.runs import (
    LedgerSlice,
    RestoreConflictError,
    RunNotFoundError,
    RunStore,
)
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore, tree_root_scope_id
from workflow_controller.core.workspace.scope_tree import (
    ScopeGateState,
    ScopeKind,
    ScopeRecord,
    ScopeState,
)
from workflow_controller.store.event_store import EventStore

if TYPE_CHECKING:
    from pathlib import Path

# 切片的 8 张表，外加导入不应触碰的驱动快照历史
_SLICE_TABLES = (
    "runs",
    "run_sessions",
    "sessions",
    "run_driver_state",
    "run_events",
    "handoff_relations",
    "scopes",
    "scope_checkpoints",
)
_COUNTED_TABLES = (*_SLICE_TABLES, "run_driver_snapshots")
_ORDER_BY = {
    "run_sessions": "session_id",
    "sessions": "id",
    "run_events": "event_type, context",
    "handoff_relations": "from_session_id, to_session_id",
    "scopes": "scope_id",
    "scope_checkpoints": "checkpoint_id",
}
_NEW_RUN_ID = "0b1c2d3e4f50"
_SECOND_RUN_ID = "9a8b7c6d5e4f"
_THIRD_RUN_ID = "fedcba987654"
_NEW_WORK_DIR = "/restore/work"
_NEW_PROGRAM = "/restore/runs/0b1c2d3e4f50/program/entry.yaml"
_NOW = "2026-12-30T00:00:00+00:00"


@dataclass
class _Seeded:
    """一个 8 张表都有行的 run：成员、驱动状态、run 事件、交接关系与一棵带检查点的作用域树。"""

    db_path: Path
    store: RunStore
    run_id: str
    work_dir: str
    program_ref: str
    tree_dir: str
    member_cwd: dict[str, str]

    @property
    def root(self) -> str:
        return tree_root_scope_id(self.run_id)


def _rows(
    db_path: Path, table: str, where: str = "", params: tuple = (), *, order: str | None = None
) -> list[dict[str, Any]]:
    """按稳定序读出一张表的原始行（order 覆盖默认序）。"""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        sql = (
            f"SELECT * FROM {table}"
            + (f" WHERE {where}" if where else "")
            + f" ORDER BY {order or _ORDER_BY.get(table, '1')}"
        )
        return [dict(r) for r in conn.execute(sql, params)]
    finally:
        conn.close()


def _counts(db_path: Path) -> dict[str, int]:
    """各表行数（零写入 / 回滚断言面）。"""
    return {table: len(_rows(db_path, table)) for table in _COUNTED_TABLES}


def _without_id(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """去掉自增主键后的行（新库自行编号）。"""
    return [{k: v for k, v in row.items() if k != "id"} for row in rows]


def _comparable(table: str, rows: list[dict[str, Any]]) -> list[str]:
    """逐表相等断言的比较形：规范化 JSON 的多重集（自增主键剔除、config_json 按解析值）。"""
    if table in ("run_events", "handoff_relations"):
        rows = _without_id(rows)
    if table == "sessions":
        rows = _parsed_config(rows)
    return sorted(json.dumps(r, sort_keys=True, default=str) for r in rows)


def _parsed_config(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """成员列表行按解析后的 config_json 比较（序列化空格不是约定；已是解析值则原样）。"""
    return [
        {**row, "config_json": json.loads(row["config_json"])}
        if isinstance(row["config_json"], str)
        else dict(row)
        for row in rows
    ]


def _root_record(root: str, workspace_ref: str, base: str) -> ScopeRecord:
    """根作用域记录行。"""
    return ScopeRecord(
        scope_id=root,
        parent_scope_id=None,
        scope_kind=ScopeKind.ROOT,
        owner_ref=None,
        workspace_ref=workspace_ref,
        scope_base_commit=None,
        integration_base_commit=base,
        scope_epoch=1,
        root_epoch=1,
        gate_state=ScopeGateState.RUNNING,
        state=ScopeState.ACTIVE,
        created_at=_NOW,
    )


def _root_checkpoint(root: str, commit: str) -> ScopeCheckpoint:
    """根作用域的 scope_start 检查点行（标识带根作用域标识）。"""
    return ScopeCheckpoint(
        checkpoint_id=f"{root}:scope_start:e1",
        scope_id=root,
        scope_kind=ScopeKind.ROOT,
        parent_scope_id=None,
        scope_epoch=1,
        root_epoch=1,
        trigger=CheckpointTrigger.SCOPE_START,
        barrier_quality=BarrierQuality.PRECISE,
        workspace_commit=commit,
        integration_commit=commit,
        orchestration_state_ref="driver-snapshot:1",
        created_at=_NOW,
    )


async def _seed_tree(db_path: Path, root: str, *, commit: str, workspace_ref: str) -> None:
    """在给定库里落一棵只有根作用域与一枚检查点的树（不建 run 行——两表与 runs 无外键）。"""
    ledger = ScopeLedgerStore(db_path, root_scope_id=root)
    await ledger.upsert([_root_record(root, workspace_ref, commit)])
    ledger.close()
    checkpoints = CheckpointStore(db_path, root_scope_id=root)
    await checkpoints.record(_root_checkpoint(root, commit))
    checkpoints.close()


async def _seed(db_path: Path, *, with_members: bool = True) -> _Seeded:
    """落一个 run 的全套行：成员列表带凭据与 hook 设置（导出须剥除），树带根与子作用域检查点。"""
    store = RunStore(db_path)
    events = EventStore(db_path)
    base = db_path.parent
    work_dir = str(base / "a" / "work")
    program_ref = str(base / "a" / "skills" / "entry" / "workflows" / "main.yaml")
    run = await store.create(
        program_ref,
        "fake@1",
        work_dir=work_dir,
        labels={"team": "x"},
        params={"p": "1"},
        max_parallel=2,
    )
    tree_dir = f"{work_dir}/.workflow-controller/scopes/{run.run_id}"
    member_cwd = {"s1": work_dir, "s2": f"{tree_dir}/workspaces/node-a-w1"}
    if with_members:
        for sid, node in (("s1", "node-a-w1"), ("s2", "node-b-w1")):
            await store.attach_session(
                run.run_id,
                sid,
                role="executor",
                context=f"node={node}",
                native_session_id=f"native-{sid}",
            )
            await events.upsert_roster(
                {
                    "id": sid,
                    "name": sid,
                    "role": "executor",
                    "state": "idle",
                    "loop_status": "no",
                    "config_json": json.dumps(
                        {
                            "name": sid,
                            "cwd": member_cwd[sid],
                            "run_id": run.run_id,
                            "model": "m",
                            "env_overrides": {"API_KEY": "sk-secret"},
                            "hooks": {"PreToolUse": [{"matcher": "Bash"}]},
                        }
                    ),
                    "created_at": _NOW,
                    "last_activity": _NOW,
                }
            )
        await events.store_run_event(run.run_id, "process_output", {"line": "x"}, context="node=a")
        await events.store_run_event(run.run_id, "node_history", {"node_id": "node-a"})
        await events.add_handoff_relation("s1", "s2", handoff_doc="doc")
        await events.add_handoff_relation("s1", "s-outside")
    await store.save_driver_state(
        run.run_id,
        {
            "schema_version": 1,
            "work_dir": work_dir,
            "state": {"nodes": {"node-a": {"workspace_path": f"{tree_dir}/workspaces/node-a-w1"}}},
        },
    )
    await store.save_driver_projection(run.run_id, {"schema_version": 2, "nodes": []})
    root = tree_root_scope_id(run.run_id)
    ledger = ScopeLedgerStore(db_path, root_scope_id=root)
    await ledger.upsert(
        [
            _root_record(root, work_dir, "c0"),
            ScopeRecord(
                scope_id="node-a-w1",
                parent_scope_id=root,
                scope_kind=ScopeKind.MAIN_WRITER,
                owner_ref="node-a#0",
                workspace_ref=f"{tree_dir}/workspaces/node-a-w1|scope/node-a-w1",
                scope_base_commit="c1",
                integration_base_commit="c0",
                scope_epoch=1,
                root_epoch=1,
                gate_state=ScopeGateState.RUNNING,
                state=ScopeState.ACTIVE,
                created_at=_NOW,
            ),
        ]
    )
    ledger.close()
    checkpoints = CheckpointStore(db_path, root_scope_id=root)
    await checkpoints.record(_root_checkpoint(root, "c0"))
    for checkpoint in (
        ScopeCheckpoint(
            checkpoint_id="node-a-w1:scope_start:e1",
            scope_id="node-a-w1",
            scope_kind=ScopeKind.MAIN_WRITER,
            parent_scope_id=root,
            scope_epoch=1,
            root_epoch=1,
            trigger=CheckpointTrigger.SCOPE_START,
            barrier_quality=BarrierQuality.PRECISE,
            workspace_commit="c1",
            workspace_branch="scope/node-a-w1",
            integration_commit="c0",
            claims=("op/**",),
            orchestration_state_ref="driver-snapshot:1",
            created_at=_NOW,
        ),
        ScopeCheckpoint(
            checkpoint_id="node-a-w1:terminal:e1",
            scope_id="node-a-w1",
            scope_kind=ScopeKind.MAIN_WRITER,
            parent_scope_id=root,
            scope_epoch=1,
            root_epoch=1,
            trigger=CheckpointTrigger.TERMINAL,
            barrier_quality=BarrierQuality.PRECISE,
            workspace_commit="c2",
            workspace_branch="scope/node-a-w1",
            integration_commit="c0",
            orchestration_state_ref="driver-snapshot:2",
            created_at="2026-12-30T00:00:01+00:00",
        ),
    ):
        await checkpoints.record(checkpoint)
    checkpoints.close()
    return _Seeded(
        db_path=db_path,
        store=store,
        run_id=run.run_id,
        work_dir=work_dir,
        program_ref=program_ref,
        tree_dir=tree_dir,
        member_cwd=member_cwd,
    )


def _path_map(seeded: _Seeded) -> dict[str, str]:
    """旧 → 新前缀映射：工作目录、run 根下的树目录、入口程序路径。"""
    return {
        seeded.tree_dir: f"{_NEW_WORK_DIR}/.workflow-controller/scopes/{_NEW_RUN_ID}",
        seeded.work_dir: _NEW_WORK_DIR,
        seeded.program_ref: _NEW_PROGRAM,
    }


def _expected_rows(
    seeded: _Seeded, slice_: LedgerSlice, new_run_id: str, path_map: dict[str, str]
) -> dict[str, list[dict[str, Any]]]:
    """按改键清单独立写出的期望行（不复用被测代码）。"""
    new_root = tree_root_scope_id(new_run_id)

    def remap(value: str) -> str:
        for old in sorted(path_map, key=len, reverse=True):
            if value == old or value.startswith(old + "/"):
                return path_map[old] + value[len(old) :]
        return value

    def rekey_ids(row: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
        return {**row, **{k: row[k].replace(seeded.root, new_root) for k in keys if row.get(k)}}

    labels = {
        **json.loads(slice_.run["labels"]),
        "parent_run_id": seeded.run_id,
        "origin": "restored",
    }
    return {
        "runs": [
            {
                **slice_.run,
                "run_id": new_run_id,
                "work_dir": remap(slice_.run["work_dir"]),
                "program_ref": remap(slice_.run["program_ref"]),
                "status": "paused",
                "labels": json.dumps(labels),
            }
        ],
        "run_sessions": [{**r, "run_id": new_run_id} for r in slice_.run_sessions],
        "sessions": [
            {
                **r,
                "config_json": {
                    **json.loads(r["config_json"]),
                    "cwd": remap(json.loads(r["config_json"])["cwd"]),
                    "run_id": new_run_id,
                },
            }
            for r in slice_.sessions
        ],
        "run_driver_state": [{**slice_.driver_state, "run_id": new_run_id}],
        "run_events": [{**r, "run_id": new_run_id} for r in _without_id(slice_.run_events)],
        "handoff_relations": _without_id(slice_.handoff_relations),
        "scopes": [
            rekey_ids(
                {**r, "root_scope_id": new_root, "workspace_ref": remap(r["workspace_ref"])},
                ("scope_id", "parent_scope_id"),
            )
            for r in slice_.scopes
        ],
        "scope_checkpoints": [
            rekey_ids(
                {**r, "root_scope_id": new_root}, ("checkpoint_id", "scope_id", "parent_scope_id")
            )
            for r in slice_.scope_checkpoints
        ],
    }


class _FailingConn:
    """连接包装：命中给定 SQL 片段的语句抛错（事务内崩溃注入）。"""

    def __init__(self, conn: sqlite3.Connection, fragment: str) -> None:
        self._conn = conn
        self._fragment = fragment

    def __enter__(self) -> _FailingConn:
        return self

    @staticmethod
    def __exit__(*exc: object) -> bool:
        return False

    def execute(self, sql: str, params: Any = ()) -> sqlite3.Cursor:
        if self._fragment in sql:
            raise sqlite3.OperationalError("injected crash")
        return self._conn.execute(sql, params)


class TestExportLedgerSlice:
    async def test_export_reads_the_whole_run_and_is_json_serializable(
        self, tmp_path: Path
    ) -> None:
        """切片按 8 张表取齐该 run 的行，与原始行逐表相等（成员 config_json 除外），可整体序列化为 JSON。"""
        seeded = await _seed(tmp_path / "events.db")
        other = await seeded.store.create("p", "fake@1")  # 同库另一个 run 的行不得混入
        await seeded.store.attach_session(other.run_id, "s-other")
        await seeded.store.save_driver_state(other.run_id, {"schema_version": 1})
        before = _counts(seeded.db_path)

        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)

        assert isinstance(slice_, LedgerSlice)
        assert slice_.run["run_id"] == seeded.run_id
        assert [r["session_id"] for r in slice_.run_sessions] == ["s1", "s2"]
        assert [r["id"] for r in slice_.sessions] == ["s1", "s2"]
        assert slice_.driver_state["run_id"] == seeded.run_id
        assert [r["event_type"] for r in slice_.run_events] == ["process_output", "node_history"]
        assert [(r["from_session_id"], r["to_session_id"]) for r in slice_.handoff_relations] == [
            ("s1", "s2"),
            ("s1", "s-outside"),
        ]
        assert [r["scope_id"] for r in slice_.scopes] == [seeded.root, "node-a-w1"]
        assert [r["checkpoint_id"] for r in slice_.scope_checkpoints] == [
            f"{seeded.root}:scope_start:e1",
            "node-a-w1:scope_start:e1",
            "node-a-w1:terminal:e1",
        ]
        rid = seeded.run_id
        assert slice_.run == _rows(seeded.db_path, "runs", "run_id = ?", (rid,))[0]
        assert slice_.run_sessions == _rows(seeded.db_path, "run_sessions", "run_id = ?", (rid,))
        assert (
            slice_.driver_state
            == _rows(seeded.db_path, "run_driver_state", "run_id = ?", (rid,))[0]
        )
        assert slice_.run_events == _rows(
            seeded.db_path, "run_events", "run_id = ?", (rid,), order="id"
        )
        assert slice_.handoff_relations == _rows(seeded.db_path, "handoff_relations", order="id")
        assert slice_.scopes == _rows(seeded.db_path, "scopes", "root_scope_id = ?", (seeded.root,))
        assert slice_.scope_checkpoints == _rows(
            seeded.db_path,
            "scope_checkpoints",
            "root_scope_id = ?",
            (seeded.root,),
            order="created_at, checkpoint_id",
        )
        assert _counts(seeded.db_path) == before  # 导出只读

        assert LedgerSlice(**json.loads(json.dumps(asdict(slice_)))) == slice_

    async def test_export_strips_credentials_and_hooks_only(self, tmp_path: Path) -> None:
        """成员列表的 config_json 剥掉 env_overrides 与 hooks 两个整键，其余键原样；库里的行不动。"""
        seeded = await _seed(tmp_path / "events.db")

        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)

        for row in slice_.sessions:
            assert json.loads(row["config_json"]) == {
                "name": row["id"],
                "cwd": seeded.member_cwd[row["id"]],
                "run_id": seeded.run_id,
                "model": "m",
            }
            assert "sk-secret" not in row["config_json"] and "PreToolUse" not in row["config_json"]
        raw = {r["id"]: json.loads(r["config_json"]) for r in _rows(seeded.db_path, "sessions")}
        assert raw["s1"]["env_overrides"] == {"API_KEY": "sk-secret"}

    async def test_export_unknown_run_raises(self, tmp_path: Path) -> None:
        store = RunStore(tmp_path / "events.db")
        with pytest.raises(RunNotFoundError):
            await store.export_ledger_slice("ghost")


class TestImportLedgerSlice:
    async def test_round_trip_matches_every_table_except_rekeyed_columns(
        self, tmp_path: Path
    ) -> None:
        """导出 → 删除 → 导入后，8 张表除改键列外逐行相等。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)
        assert set(_counts(seeded.db_path).values()) == {0}

        record = await seeded.store.import_ledger_slice(
            slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
        )

        assert (record.run_id, record.status, record.kind) == (_NEW_RUN_ID, "paused", "workflow")
        assert (record.work_dir, record.program_ref, record.max_parallel) == (
            _NEW_WORK_DIR,
            _NEW_PROGRAM,
            2,
        )
        assert record.labels == {"team": "x", "parent_run_id": seeded.run_id, "origin": "restored"}
        assert record.params == {"p": "1"}
        expected = _expected_rows(seeded, slice_, _NEW_RUN_ID, _path_map(seeded))
        for table in _SLICE_TABLES:
            assert _comparable(table, _rows(seeded.db_path, table)) == _comparable(
                table, expected[table]
            ), table

    async def test_import_rolls_back_every_table_when_a_late_insert_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """最后一类行（检查点）写入中途抛错：事务回滚，8 张表零写入；重试收敛。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)
        real = getattr(seeded.store, "_connect")()
        monkeypatch.setattr(
            seeded.store, "_conn", _FailingConn(real, "INSERT INTO scope_checkpoints")
        )

        with pytest.raises(sqlite3.OperationalError, match="injected"):
            await seeded.store.import_ledger_slice(
                slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
            )
        monkeypatch.setattr(seeded.store, "_conn", real)
        assert set(_counts(seeded.db_path).values()) == {0}

        record = await seeded.store.import_ledger_slice(
            slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
        )
        assert record.run_id == _NEW_RUN_ID
        assert _counts(seeded.db_path)["scope_checkpoints"] == 3

    async def test_member_session_conflict_rejected_with_zero_writes(self, tmp_path: Path) -> None:
        """成员会话 id 已存在于本库（原 run 仍在）→ RestoreConflictError；事务零写入。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        before = _counts(seeded.db_path)

        with pytest.raises(RestoreConflictError, match="s1"):
            await seeded.store.import_ledger_slice(
                slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
            )
        assert _counts(seeded.db_path) == before
        with pytest.raises(RunNotFoundError):
            await seeded.store.get(_NEW_RUN_ID)

    async def test_second_import_of_a_slice_with_members_conflicts(self, tmp_path: Path) -> None:
        """同一份切片导第二次：第一次成功，第二次因成员会话已存在被拒且不动第一次的行。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)
        await seeded.store.import_ledger_slice(
            slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
        )
        snapshot = {table: _rows(seeded.db_path, table) for table in _SLICE_TABLES}

        with pytest.raises(RestoreConflictError, match="s1"):
            await seeded.store.import_ledger_slice(
                slice_,
                new_run_id=_SECOND_RUN_ID,
                path_map=_path_map(seeded),
                status_override="paused",
            )
        assert {table: _rows(seeded.db_path, table) for table in _SLICE_TABLES} == snapshot

    async def test_same_slice_imports_twice_under_distinct_run_ids(self, tmp_path: Path) -> None:
        """无成员的切片同库导两次不撞检查点主键：两棵树各持全部行，checkpoint_id 值不变。"""
        seeded = await _seed(tmp_path / "events.db", with_members=False)
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)

        for new_run_id in (_NEW_RUN_ID, _SECOND_RUN_ID):
            record = await seeded.store.import_ledger_slice(
                slice_, new_run_id=new_run_id, path_map=_path_map(seeded), status_override="paused"
            )
            assert record.run_id == new_run_id

        rows = _rows(seeded.db_path, "scope_checkpoints")
        assert len(rows) == 2 * len(slice_.scope_checkpoints) == 6
        for new_run_id in (_NEW_RUN_ID, _SECOND_RUN_ID):
            root = tree_root_scope_id(new_run_id)
            own = [r for r in rows if r["root_scope_id"] == root]
            assert sorted(r["checkpoint_id"] for r in own) == sorted(
                r["checkpoint_id"].replace(seeded.root, root) for r in slice_.scope_checkpoints
            )
            assert all(r["parent_scope_id"] in (None, root) for r in own)
        checkpoints = CheckpointStore(
            db_path=seeded.db_path, root_scope_id=tree_root_scope_id(_NEW_RUN_ID)
        )
        assert [c.checkpoint_id for c in await checkpoints.list_for_tree()] == [
            f"{tree_root_scope_id(_NEW_RUN_ID)}:scope_start:e1",
            "node-a-w1:scope_start:e1",
            "node-a-w1:terminal:e1",
        ]
        checkpoints.close()
        assert len(_rows(seeded.db_path, "scopes")) == 4

    @pytest.mark.parametrize(
        ("snapshot_status", "expected"),
        [
            ("pending", "paused"),
            ("running", "paused"),
            ("paused", "paused"),
            ("completed", "completed"),
            ("failed", "failed"),
            ("stopped", "stopped"),
        ],
    )
    async def test_status_override_pauses_non_terminal_snapshots_only(
        self, tmp_path: Path, snapshot_status: str, expected: str
    ) -> None:
        """status_override 只盖非终态快照；终态连同 finished_at 原样写回。"""
        seeded = await _seed(tmp_path / "events.db")
        if snapshot_status in ("completed", "failed", "stopped"):
            await seeded.store.finish(seeded.run_id, snapshot_status)
        else:
            await seeded.store.update_status(seeded.run_id, snapshot_status)
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)

        record = await seeded.store.import_ledger_slice(
            slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded), status_override="paused"
        )

        assert record.status == expected
        assert _rows(seeded.db_path, "runs")[0]["finished_at"] == slice_.run["finished_at"]

    async def test_status_override_absent_keeps_snapshot_status(self, tmp_path: Path) -> None:
        """不传 status_override 时状态与暂停档位原样写回。"""
        seeded = await _seed(tmp_path / "events.db")
        await seeded.store.update_pause_state(seeded.run_id, "paused", "auth")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)

        record = await seeded.store.import_ledger_slice(
            slice_, new_run_id=_NEW_RUN_ID, path_map=_path_map(seeded)
        )

        assert (record.status, record.pause_reason) == ("paused", "auth")

    async def test_terminal_status_override_rejected_before_any_write(self, tmp_path: Path) -> None:
        """status_override 只接受非终态词；终态值在开事务前拒绝。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        before = _counts(seeded.db_path)

        with pytest.raises(ValueError, match="completed"):
            await seeded.store.import_ledger_slice(
                slice_, new_run_id=_SECOND_RUN_ID, path_map={}, status_override="completed"
            )
        assert _counts(seeded.db_path) == before

    async def test_existing_run_id_rejected_as_conflict(self, tmp_path: Path) -> None:
        """new_run_id 已在库 → RestoreConflictError，零写入。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        before = _counts(seeded.db_path)

        with pytest.raises(RestoreConflictError, match=seeded.run_id):
            await seeded.store.import_ledger_slice(
                slice_, new_run_id=seeded.run_id, path_map={}, status_override="paused"
            )
        assert _counts(seeded.db_path) == before

    async def test_caller_labels_merge_before_provenance(self, tmp_path: Path) -> None:
        """调用方 labels 并入原 labels 之后、parent_run_id / origin 之前：后两者不可被覆盖。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        await seeded.store.delete_run(seeded.run_id)

        record = await seeded.store.import_ledger_slice(
            slice_,
            new_run_id=_NEW_RUN_ID,
            path_map=_path_map(seeded),
            status_override="paused",
            labels={
                "parent_state_id": "sha256:abc",
                "restore_paths": '{"work_dir": "/a/work"}',
                "team": "y",
                "parent_run_id": "spoofed",
                "origin": "manual",
            },
        )

        assert record.labels == {
            "team": "y",
            "parent_state_id": "sha256:abc",
            "restore_paths": '{"work_dir": "/a/work"}',
            "parent_run_id": seeded.run_id,
            "origin": "restored",
        }

    @pytest.mark.parametrize(
        "bad_id",
        ["", "ABCDEF012345", "0b1c2d3e4f5", "0b1c2d3e4f50x", "g" * 12, "../" + "a" * 12],
    )
    async def test_malformed_new_run_id_rejected_before_any_write(
        self, tmp_path: Path, bad_id: str
    ) -> None:
        """new_run_id 须为 12 位小写十六进制（与铸号同形；它随后成为 run 数据根的路径段）。"""
        seeded = await _seed(tmp_path / "events.db")
        slice_ = await seeded.store.export_ledger_slice(seeded.run_id)
        before = _counts(seeded.db_path)

        with pytest.raises(ValueError, match="12 位十六进制"):
            await seeded.store.import_ledger_slice(
                slice_, new_run_id=bad_id, path_map={}, status_override="paused"
            )
        assert _counts(seeded.db_path) == before


class TestDeleteRunClearsTreeTables:
    async def test_delete_run_removes_scopes_and_checkpoints_of_that_tree_only(
        self, tmp_path: Path
    ) -> None:
        """delete_run 连删该 run 树的 scopes / scope_checkpoints 行；同库另一棵树不受影响。"""
        seeded = await _seed(tmp_path / "events.db")
        other_root = tree_root_scope_id(_THIRD_RUN_ID)
        await _seed_tree(seeded.db_path, other_root, commit="d0", workspace_ref="/other/work")

        await seeded.store.delete_run(seeded.run_id)

        assert _rows(seeded.db_path, "scopes", "root_scope_id = ?", (seeded.root,)) == []
        assert _rows(seeded.db_path, "scope_checkpoints", "root_scope_id = ?", (seeded.root,)) == []
        assert [r["scope_id"] for r in _rows(seeded.db_path, "scopes")] == [other_root]
        assert [r["checkpoint_id"] for r in _rows(seeded.db_path, "scope_checkpoints")] == [
            f"{other_root}:scope_start:e1"
        ]

    async def test_delete_run_unknown_run_returns_none(self, tmp_path: Path) -> None:
        store = RunStore(tmp_path / "events.db")
        assert await store.delete_run("ghost") is None
