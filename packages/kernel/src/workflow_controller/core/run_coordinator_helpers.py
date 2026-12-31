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

"""RunCoordinator 共享数据结构、程序冻结与非工作区协调辅助函数。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import shutil
import tempfile
import threading
import time
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import yaml

from workflow_controller.core.run_export import RunExportService
from workflow_controller.core.run_state_export import RunStateExporter
from workflow_controller.core.runs import (
    MemberResumeDeniedError,
    RunKind,
    RunStatus,
)
from workflow_controller.core.status_maps import TERMINAL_STATUSES
from workflow_controller.plugin.run_driver import (
    ArmTimer,
    AwaitSessions,
    CancelTimer,
    ControlKind,
    ControlNotification,
    DiscardSession,
    EmitEvent,
    KillProcesses,
    OpRequest,
    PauseRun,
    PersistDriverState,
    ReadArtifact,
    ReplaySessionOutcome,
    RestartSession,
    RunAction,
    RunNotification,
    RunOccupiedError,
    RunSessionInfo,
    RunWorld,
    SessionActivated,
    SessionOutcomeReplayed,
    StartProcess,
    StartSession,
)
from workflow_controller.plugin.workspace import (
    AbandonScope,
    IntegrationLineRetracted,
    RestoreCommitted,
    RetractIntegrationLine,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeTerminalCommitted,
    ScopeWorkspacePrepared,
    WorkspaceActionFailed,
)
from workflow_controller.session.events import Event, SessionOutcome

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping

    from workflow_controller.core.orchestrator import SessionFacts
    from workflow_controller.core.run_host import RunHost
    from workflow_controller.core.run_state_export import WorkspaceArchiveHooks
    from workflow_controller.core.runs import RunRecord, RunStore
    from workflow_controller.plugin.run_driver import RunDriver, RunDriverFactory

# 辅助函数的日志仍归协调器 logger：拆分前后告警归属与捕获行为不变
logger = logging.getLogger("workflow_controller.core.run_coordinator")

_DECIDE_POOL_PER_FORMAT = 2  # 每 format 分片的 decide 线程池 worker 数

ROLLBACK_RECEIPTS = (ScopeAbandoned, IntegrationLineRetracted, WorkspaceActionFailed)
PAUSED_ROUND_ACTIONS = (
    AbandonScope,
    RetractIntegrationLine,
    RestoreCommitted,
    AwaitSessions,
    DiscardSession,
    CancelTimer,
    EmitEvent,
    PersistDriverState,
)
_FROZEN_ENTRY_MARKER = ".workflow-controller-entry"
_LAYR_CONFIG_NAME = "layr.yaml"
_RUN_ID_RE = re.compile(r"[0-9a-f]{12}")


@dataclass(frozen=True)
class RunConfig:
    """显式 run 的创建参数面（format 为 None 表示纯容器）。"""

    format: str | None = None
    params: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    program_ref: str = ""
    work_dir: str | None = None
    max_parallel: int | None = None


class LoopState(StrEnum):
    """run 任务的显式状态机（决策循环内部）。"""

    BOOTING = "booting"
    RUNNING = "running"
    PAUSED = "paused"  # 入口谓词：用户暂停档
    DRAINING = "draining"  # 入口动作：终态收尾轮
    EXITED = "exited"


def next_loop_state(state: LoopState, *, is_user_paused: bool, terminal: bool) -> LoopState:
    """循环状态迁移表单点；FinishRun 落盘由调用方直接退出，不经本表。"""
    return _LOOP_TRANSITIONS[(state, bool(is_user_paused), bool(terminal))]


_LOOP_TRANSITIONS: dict[tuple[LoopState, bool, bool], LoopState] = {
    (LoopState.BOOTING, False, False): LoopState.RUNNING,
    (LoopState.BOOTING, True, False): LoopState.PAUSED,
    (LoopState.BOOTING, False, True): LoopState.DRAINING,
    (LoopState.BOOTING, True, True): LoopState.DRAINING,
    (LoopState.RUNNING, False, False): LoopState.RUNNING,
    (LoopState.RUNNING, True, False): LoopState.PAUSED,
    (LoopState.RUNNING, False, True): LoopState.DRAINING,
    (LoopState.RUNNING, True, True): LoopState.DRAINING,
    (LoopState.PAUSED, False, False): LoopState.RUNNING,
    (LoopState.PAUSED, True, False): LoopState.PAUSED,
    (LoopState.PAUSED, False, True): LoopState.DRAINING,
    (LoopState.PAUSED, True, True): LoopState.DRAINING,
    (LoopState.DRAINING, False, False): LoopState.EXITED,
    (LoopState.DRAINING, False, True): LoopState.EXITED,
    (LoopState.DRAINING, True, False): LoopState.EXITED,
    (LoopState.DRAINING, True, True): LoopState.EXITED,
    (LoopState.EXITED, False, False): LoopState.EXITED,
    (LoopState.EXITED, False, True): LoopState.EXITED,
    (LoopState.EXITED, True, False): LoopState.EXITED,
    (LoopState.EXITED, True, True): LoopState.EXITED,
}


class _DriverError(Exception):
    """驱动失败已处理（记录已落 failed），循环应退出。"""


@dataclass
class RunRuntime:
    """per-run 运行时（仅 workflow run 有）；paused 是持久状态的派生缓存。"""

    run_id: str
    format: str
    driver: RunDriver
    max_parallel: int | None = None  # 准入上限（None = 不限）
    wake: asyncio.Event = field(
        default_factory=asyncio.Event
    )  # 通知入队即 set；挂起等待复用同一事件
    notifications: deque[RunNotification] = field(
        default_factory=deque
    )  # 通知 FIFO，排空后进 decide
    deferred: deque[RunAction] = field(
        default_factory=deque
    )  # 派发点冻结/准入挂起的动作，驱动不感知
    deferred_starts: int = 0  # 挂起队列中的 Start 类计数（容量判定用）
    in_flight: int = 0  # 未回报的 Start 类（含挂起，与 world 计数规则一致），回执为界回收
    in_flight_contexts: set[str] = field(
        default_factory=set
    )  # 未回报出生的 context 集（world 成员 in_flight 标记）
    in_flight_sessions: set[str] = field(default_factory=set)  # 未回报重启的成员集（同上）
    session_ids: set[str] = field(
        default_factory=set
    )  # 出生成功（回执 ok）的 session 成员集；失败出生不入
    paused: bool = False  # 持久 status/pause_reason 的派生缓存（K 唯一写者，spawn 恢复/boot 重建）
    pause_reason: str | None = None  # 冻结谓词仅认 'user' 档；auth 挂起不冻结决策循环
    pause_synced: bool = (
        False  # 派生缓存已同步（组控直写置位；任务起始恢复据此跳过，防恢复覆盖直写）
    )
    stopping: bool = False  # 仅两处置位：终态控制收尾后 / FinishRun 落盘后
    terminal_accepted: bool = False  # 终态判定权已归控制侧：其后驱动 FinishRun 不落盘
    poisoned: bool = False  # 驱动实例中毒弃用（超时/异常后不再调用）
    checkpoint_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    # 工作区树建树互斥：run 任务的建区与查询面并发到场只建一次
    workspace_tree_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    amt_injected: bool = False  # AllSessionsTerminal 已注入（防重复；新派发复位）
    rounds: int = 0  # decide 轮次（超时/异常报错点名用）
    await_tasks: set[asyncio.Task[None]] = field(default_factory=set)  # 未结束的 session 等待任务
    driver_calls: set[Future[Any]] = field(
        default_factory=set
    )  # 未完成的池提交（线程退出即完成；关停代办路径的单写者依据）
    # 暂停轮维护 decide 待跑：进入暂停态（含重启恢复到暂停态）时置位，
    # 让崩溃前登记的回滚链在恢复后继续推进，跑过一轮即清
    rollback_maintenance_due: bool = False
    # 驱动已确认暂停语境（PAUSED 控制已送达，或重启恢复时工厂已按持久化状态恢复）：
    # 维护 decide 只在确认后运行，否则驱动会按运行态调度
    pause_acknowledged: bool = False


class _Reconciler:
    """幂等重入核对骨架：逐项隔离失败（单项告警留痕不阻断其余），整轮可重放。"""

    def __init__(self, name: str, key: Callable[[Any], str] = str) -> None:
        self._name = name
        self._key = key

    async def reconcile(
        self, items: Iterable[Any], handle: Callable[[Any], Awaitable[None]]
    ) -> None:
        """逐项执行核对；单项异常告警留痕后继续。"""
        for item in items:
            try:
                await handle(item)
            except Exception:
                logger.warning(
                    "%s：%s 核对失败，留待下次重入",
                    self._name,
                    self._key(item),
                    exc_info=True,
                )


def _find_layr_config(start_dir: Path) -> Path | None:
    """从目录向上逐级找最近的 layr.yaml（与 layr 侧的查找结构一致）。"""
    for cand in (start_dir, *start_dir.parents):
        p = cand / _LAYR_CONFIG_NAME
        if p.is_file():
            return p
    return None


def _copy_md_tree(src: Path, dest: Path) -> None:
    """组件源目录里的 *.md 按源内相对结构拷贝（组件是 md 文件，其余不冻）。"""
    for md in sorted(src.rglob("*.md")):
        if not md.is_file():
            continue
        target = dest / md.relative_to(src)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(md, target)


def _freeze_program_tree(dest: Path, program: Path) -> Path:
    """冻结面树拷贝共享工事：程序目录全树 + 组件面，返回 dest 内入口路径。"""
    manifest = program.parent / "manifest.json"
    # .workflow-controller / .git 永不进冻结面：程序目录在 run 根祖先上时防自递归，
    # 宿主状态与版本库也不是程序资产；manifest.json 不进（vendor 校验路
    # 假设版本目录在仓库三层结构内，见 _freeze_vendor_face）
    shutil.copytree(
        program.parent,
        dest,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns(".workflow-controller", ".git", "manifest.json"),
    )
    if manifest.is_file():
        _freeze_vendor_face(manifest, dest)
    else:
        _freeze_scan_face(program.parent, dest)
    return dest / program.name


def _freeze_scan_face(program_dir: Path, dest: Path) -> None:
    """无 manifest 的程序：向上找 layr.yaml，scan 各源目录拷进冻结面。

    源在配置目录内 → 保持相对名落位（examples 的 ./components 原样可用）；
    逃出配置目录或扫描配置目录本身 → 落 _frozen_scan/{i}。yaml 的 scan 路径
    改写为冻结面内相对位置，其余键原样；解析不了就原样拷（装载报错由驱动带出）。
    """
    cfg = _find_layr_config(program_dir)
    if cfg is None:
        return
    raw_text = cfg.read_text(encoding="utf-8")
    try:
        raw = yaml.safe_load(raw_text)
    except yaml.YAMLError:
        shutil.copy2(cfg, dest / _LAYR_CONFIG_NAME)
        return
    if not isinstance(raw, dict) or not isinstance(raw.get("scan"), list):
        shutil.copy2(cfg, dest / _LAYR_CONFIG_NAME)
        return
    base = cfg.parent
    for i, item in enumerate(raw["scan"]):
        if not (isinstance(item, dict) and isinstance(item.get("path"), str)):
            continue
        spath = Path(item["path"]).expanduser()
        src = spath if spath.is_absolute() else base / spath
        if not src.is_dir():
            continue
        if src != base and src.is_relative_to(base):
            rel = src.relative_to(base)
        else:
            rel = Path(f"_frozen_scan/{i}")
        _copy_md_tree(src, dest / rel)
        item["path"] = f"./{rel.as_posix()}"
    (dest / _LAYR_CONFIG_NAME).write_text(
        yaml.safe_dump(raw, sort_keys=False, allow_unicode=True), encoding="utf-8"
    )


def _freeze_vendor_face(manifest_file: Path, dest: Path) -> None:
    """manifest 程序（目录仓库版本目录）的组件面：resolved 记录逐个从仓库
    vendor 区取文件（sha256 核对）落冻结面 components/，并写最小 layr.yaml
    把扫描面指过去。冻结面没有 {root}/programs/{name}/{version} 的三层深度，
    vendor 校验路（parents[2] 找仓库根）在这里走不通——组件改走扫描面。
    """
    try:
        data = json.loads(manifest_file.read_text(encoding="utf-8"))
        resolved = data["resolved"]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise ValueError(f"manifest.json 读不出解析记录：{manifest_file}（{e}）") from e
    if not isinstance(resolved, list) or not resolved:
        return
    root = manifest_file.parent.parents[2]  # {root}/programs/{name}/{version} → 仓库根
    for rec in resolved:
        _copy_vendor_record(rec, root, dest)
    (dest / _LAYR_CONFIG_NAME).write_text(
        "scan:\n  - { name: vendor, path: ./components }\n", encoding="utf-8"
    )


def _copy_vendor_record(rec: Any, repo_root: Path, dest: Path) -> None:
    """校验并拷贝单条 manifest resolved 组件记录到冻结面 components/ 目录。"""
    if not isinstance(rec, dict):
        raise ValueError(f"manifest resolved 记录不是映射：{rec!r}")
    ref, ver, sha = rec.get("ref"), rec.get("resolved_version"), rec.get("sha256")
    if not (isinstance(ref, str) and isinstance(ver, str) and isinstance(sha, str)):
        raise ValueError(f"manifest resolved 记录缺 ref/resolved_version/sha256：{rec!r}")
    # ref 形如 type/[来源:]名字@版本区间——来源前缀去后按 type/name 落（与
    # 驱动侧 vendor 落位同约定）
    type_part, _, rest = ref.partition("/")
    name_part = rest.rsplit("@", 1)[0].rsplit(":", 1)[-1]
    src = repo_root / "components" / type_part / name_part / f"{ver}.md"
    if not src.is_file():
        raise ValueError(f"vendor 组件缺文件：{src}")
    blob = src.read_bytes()
    if hashlib.sha256(blob).hexdigest() != sha:
        raise ValueError(f"vendor 组件校验不过（sha256 不符）：{src}")
    target = dest / "components" / type_part / name_part / f"{ver}.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(blob)


def freeze_program(run_root: Path, program: Path) -> Path:
    """把程序冻结进 run 根 program/ 并写入口清单，返回冻结面入口路径。

    拷贝范围是程序目录全树（多文件程序：SKILL.md、prompt_file 伴生文件）
    加组件面（manifest 程序走 vendor 记录、其余走 layr.yaml 扫描面，见
    _freeze_vendor_face / _freeze_scan_face）；入口文件名记 .workflow-controller-entry。
    """
    dest = run_root / "program"
    dest.mkdir(parents=True, exist_ok=True)
    entry = _freeze_program_tree(dest, program)
    (dest / _FROZEN_ENTRY_MARKER).write_text(f"{program.name}\n", encoding="utf-8")
    return entry


def freeze_reload_program(run_root: Path, program: Path) -> tuple[Path, str]:
    """重载定义冻结到 program/ 下唯一新目录：旧入口与伴生树零改写。

    返回（入口路径, 清单相对值）；换装 op 发出前新内容已落盘，驱动
    快照指向的入口不随后续崩溃漂移回旧定义。
    """
    program_dir = run_root / "program"
    program_dir.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix="reload-", dir=program_dir))
    entry = _freeze_program_tree(staging, program)
    return entry, f"{staging.name}/{program.name}"


def promote_reload_entry(run_root: Path, marker_value: str) -> None:
    """换装成功后更新入口清单并清理陈旧重载目录。"""
    program_dir = run_root / "program"
    (program_dir / _FROZEN_ENTRY_MARKER).write_text(f"{marker_value}\n", encoding="utf-8")
    current_dir = marker_value.split("/", 1)[0]
    for stale in program_dir.glob("reload-*"):
        if stale.is_dir() and stale.name != current_dir:
            shutil.rmtree(stale, ignore_errors=True)


def resolve_frozen_program(run_root: Path, run_id: str) -> Path:
    """run 根冻结程序入口（.workflow-controller-entry 记录的入口文件名——目录内排序
    取首文件会错选 README.md / SKILL.md 这类伴生文件）。
    """
    program_dir = run_root / "program"
    marker = program_dir / _FROZEN_ENTRY_MARKER
    if not marker.is_file():
        raise FileNotFoundError(f"run {run_id} 无驱动快照且 run 根无冻结程序清单（{marker}）")
    entry = program_dir / marker.read_text(encoding="utf-8").strip()
    if not entry.is_file():
        raise FileNotFoundError(f"run {run_id} 冻结程序清单指向的入口不在：{entry}")
    return entry


def deletable_run_root(runs_root: Path, run_root: Path, run_id: str) -> Path | None:
    """物理删除目标：run_id 须为 12 位十六进制格式且解析后仍是 runs 根的严格子路径，否则 None。"""
    if not _RUN_ID_RE.fullmatch(run_id):
        return None
    root = run_root.resolve()
    if root == runs_root or not root.is_relative_to(runs_root):
        return None
    return root


def node_id_of_context(context: str | None) -> str | None:
    """节点归属上下文（node=<id> 或 node=<id>/<相位>）里的节点 id；不是节点上下文返回 None。"""
    if not context or not context.startswith("node="):
        return None
    return context.removeprefix("node=").partition("/")[0]


def workspace_conflict_payload(conflict: Any) -> dict[str, Any]:
    """集成冲突的 run 键事件数据：路径、双方身份、双侧提交与共同基准。"""
    return {
        "scope_id": conflict.writer_scope_id,
        "parent_scope_id": conflict.parent_scope_id,
        "conflict_paths": list(conflict.conflict_paths),
        "base_commit": conflict.base_commit,
        "writer_head": conflict.writer_head,
        "parent_head": conflict.parent_head,
    }


def claim_rejected_payload(error: Any) -> dict[str, Any]:
    """写范围声明冲突的事件数据。"""
    return {
        "scope_key": error.scope_key,
        "claims": list(error.claims),
        "conflicts": [
            {"holder_scope_id": holder, "claims": list(overlapped)}
            for holder, overlapped in error.conflicts
        ],
    }


def scope_record_to_dict(record: Any) -> dict[str, Any]:
    """将作用域记录序列化为查询面字典。"""
    workspace_path = (
        (record.workspace_ref.rpartition("|")[0] or record.workspace_ref)
        if record.workspace_ref
        else None
    )
    return {
        "scope_id": record.scope_id,
        "parent_scope_id": record.parent_scope_id,
        "scope_kind": record.scope_kind.value,
        "owner_ref": record.owner_ref,
        "workspace_ref": record.workspace_ref,
        "workspace_path": workspace_path,
        "scope_base_commit": record.scope_base_commit,
        "integration_base_commit": record.integration_base_commit,
        "scope_epoch": record.scope_epoch,
        "root_epoch": record.root_epoch,
        "gate_state": record.gate_state.value,
        "state": record.state.value,
        "created_at": record.created_at,
    }


def build_scope_workspace_prepared(prepared: Any, context: str | None) -> ScopeWorkspacePrepared:
    """构造工作区建立完成回执。"""
    return ScopeWorkspacePrepared(
        scope_id=prepared.scope_id,
        scope_epoch=prepared.scope_epoch,
        base_commit=prepared.base_commit,
        integration_base_commit=prepared.integration_base_commit,
        workspace_path=prepared.workspace_path,
        context=context,
    )


def build_scope_terminal_committed(
    scope_id: str, commit: str, checkpoint_id: str, context: str | None
) -> ScopeTerminalCommitted:
    """构造工作区终态提交回执。"""
    return ScopeTerminalCommitted(
        scope_id=scope_id,
        commit=commit,
        checkpoint_id=checkpoint_id,
        context=context,
    )


def build_scope_integrated(outcome: Any, context: str | None) -> ScopeIntegrated:
    """构造工作区集成成功回执。"""
    return ScopeIntegrated(
        scope_id=outcome.scope_id,
        parent_scope_id=outcome.parent_scope_id,
        new_parent_head=outcome.new_parent_head,
        integrated_paths=outcome.integrated_paths,
        context=context,
    )


def build_scope_integration_rejected(
    conflict: Any, context: str | None
) -> ScopeIntegrationRejected:
    """构造工作区集成冲突拒绝回执。"""
    return ScopeIntegrationRejected(
        scope_id=conflict.writer_scope_id,
        parent_scope_id=conflict.parent_scope_id,
        conflict_paths=conflict.conflict_paths,
        base_commit=conflict.base_commit,
        writer_head=conflict.writer_head,
        parent_head=conflict.parent_head,
        context=context,
    )


def build_scope_abandoned(abandoned: Any, context: str | None) -> ScopeAbandoned:
    """构造工作区废弃完成回执。"""
    return ScopeAbandoned(
        scope_id=abandoned.scope_id,
        new_scope_epoch=abandoned.new_scope_epoch,
        abandoned_descendants=abandoned.abandoned_descendants,
        context=context,
    )


def build_integration_line_retracted(result: Any, context: str | None) -> IntegrationLineRetracted:
    """构造集成线回退完成回执。"""
    return IntegrationLineRetracted(
        new_root_head=result.new_root_head,
        new_root_epoch=result.new_root_epoch,
        target_commit=result.target_commit,
        invalidated=result.invalidated,
        preserved=result.preserved,
        context=context,
    )


def build_workspace_action_failed(action: Any, error: str) -> WorkspaceActionFailed:
    """构造工作区动作失败回执。"""
    return WorkspaceActionFailed(
        action=type(action).__name__,
        client_op_id=action.client_op_id,
        error=error,
        context=action.context,
    )


def build_run_session_info(
    row: Any, facts: SessionFacts | None, rt: RunRuntime | None
) -> RunSessionInfo:
    """记录归属行叠池内实时态，组装 world/API 共用的 RunSessionInfo。"""
    in_flight = bool(
        rt
        and (
            row.session_id in rt.in_flight_sessions
            or (row.context is not None and row.context in rt.in_flight_contexts)
        )
    )
    return RunSessionInfo(
        session_id=row.session_id,
        role=row.role,
        context=row.context,
        state=facts.state if facts else "",
        stop_reason=facts.stop_reason if facts else None,
        in_flight=in_flight,
    )


def build_run_state_payload(
    run: RunRecord,
    session_infos: list[RunSessionInfo],
    process_infos: Iterable[Any],
    driver: dict[str, Any] | None,
    rt: RunRuntime | None,
    root: Path,
) -> dict[str, Any]:
    """组装 run_state 返回结构（成员列表、进程列表、驱动投影与运行指标）。"""
    sessions = [
        {
            "session_id": m.session_id,
            "role": m.role,
            "context": m.context,
            "state": m.state,
            "stop_reason": m.stop_reason,
            "in_flight": m.in_flight,
        }
        for m in session_infos
    ]
    metrics: dict[str, Any] | None = None
    if rt is not None:
        metrics = {
            "rounds": rt.rounds,
            "queue_depth": len(rt.notifications),
            "deferred": len(rt.deferred),
            "in_flight": rt.in_flight,
        }
    return {
        "run_id": run.run_id,
        "status": run.status,
        "kind": run.kind,
        "format": run.format,
        "sessions": sessions,
        "processes": [
            {"proc_id": p.proc_id, "context": p.context, "returncode": p.returncode}
            for p in process_infos
        ],
        "driver": driver,
        "metrics": metrics,
        "root": str(root),
    }


def build_session_delete_event(session_id: str) -> Event:
    """构造单成员删除清理通知事件。"""
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type="session_delete",
        data={
            "session_id": session_id,
            # run × traceback 特性叠加未开发：不带谱系 payload，agent_traceback
            # 按自身回退链处理（fork_root 由 boot reaper 回退）。
            "birth_traceback": None,
            "clean_reconstruct": None,
        },
    )


def user_paused(rt: RunRuntime) -> bool:
    """冻结谓词：仅用户暂停档冻结决策循环。"""
    return rt.paused and rt.pause_reason == "user"


def runtime_idle(rt: RunRuntime) -> bool:
    """推进条件是回执或容量事件入队，队列为空即空闲。"""
    return not rt.notifications


def drain_notifications(rt: RunRuntime) -> list[RunNotification]:
    """整批取走 FIFO 内全部通知。"""
    notes = list(rt.notifications)
    rt.notifications.clear()
    return notes


def drain_controls(rt: RunRuntime) -> tuple[list[ControlNotification], list[OpRequest]]:
    """取走控制通知与应答请求，其余保序滞留 FIFO（暂停期专用）。"""
    ctrls: list[ControlNotification] = []
    ops: list[OpRequest] = []
    rest: deque[RunNotification] = deque()
    while rt.notifications:
        n = rt.notifications.popleft()
        if isinstance(n, ControlNotification):
            ctrls.append(n)
        elif isinstance(n, OpRequest):
            ops.append(n)
        else:
            rest.append(n)
    rt.notifications.extend(rest)
    return ctrls, ops


def settle_op_reply(op: OpRequest, outcome: dict[str, Any] | BaseException) -> None:
    """回填应答；调用方已超时离场时留痕（结果未送达，操作照常落盘）。"""
    if op.reply.done():
        logger.warning(
            "驱动操作 %s 应答晚于调用方等待上界：结果未送达（操作仍会落账）: %r",
            op.op,
            outcome,
        )
        return
    if isinstance(outcome, BaseException):
        op.reply.set_exception(outcome)
    else:
        op.reply.set_result(outcome)


def drain_rollback_receipts(rt: RunRuntime) -> list[RunNotification]:
    """取走回滚链回执（保序），其余通知保序滞留 FIFO。"""
    receipts: list[RunNotification] = []
    rest: deque[RunNotification] = deque()
    while rt.notifications:
        note = rt.notifications.popleft()
        if isinstance(note, ROLLBACK_RECEIPTS):
            receipts.append(note)
        else:
            rest.append(note)
    rt.notifications.extend(rest)
    return receipts


def apply_session_activated(rt: RunRuntime, notification: RunNotification) -> None:
    """SessionActivated 入队时同步回收进行中计数并登记成功诞生的成员。"""
    if not isinstance(notification, SessionActivated):
        return
    rt.in_flight = max(0, rt.in_flight - 1)
    rt.in_flight_contexts.discard(notification.context or "")
    rt.in_flight_sessions.discard(notification.session_id)
    if notification.ok:
        rt.session_ids.add(notification.session_id)
        rt.amt_injected = False


def has_terminal_control(
    carried: list[ControlNotification], notifications: Iterable[RunNotification]
) -> bool:
    """检查待处理通知或已携带控制中是否存在终态控制通知。"""
    if carried:
        return True
    for note in notifications:
        if isinstance(note, ControlNotification) and note.is_terminal():
            return True
    return False


def split_round_notifications(
    notes: list[RunNotification],
) -> tuple[list[RunNotification], list[ControlNotification], list[OpRequest]]:
    """把本轮通知按事件、控制、操作请求三类拆分并保序。"""
    events: list[RunNotification] = []
    ctrls: list[ControlNotification] = []
    ops: list[OpRequest] = []
    for n in notes:
        if isinstance(n, ControlNotification):
            ctrls.append(n)
        elif isinstance(n, OpRequest):
            ops.append(n)
        else:
            events.append(n)
    return events, ctrls, ops


def is_ghost_final(facts: SessionFacts | None) -> bool:
    """boot 重算的成员终态谓词：ghost 无活 runtime——state 非 running 即不再
    产生结局，loop_status 沿用的 'yes' 是崩溃残留；idle+user_pause 是可恢复
    断点（与 is_terminal 的暂停豁免语义相同），不计终态。
    """
    if facts is None:
        return True
    if facts.state == "running":
        return False
    return not (facts.state == "idle" and facts.stop_reason == "user_pause")


def parse_session_outcome(data: Mapping[str, Any]) -> SessionOutcome | None:
    """安全反序列化会话终态事件数据，字段不合法时返回 None。"""
    try:
        return SessionOutcome(**data)
    except (TypeError, ValueError):
        return None


def validate_reload_preconditions(
    run: RunRecord,
    rt: RunRuntime | None,
    factory: Any,
    program_path: Path | str | None,
) -> tuple[Callable[..., Any], Path, RunDriver]:
    """校验重载定义前置条件并返回 (reloader, source_path, driver)。"""
    if run.kind != RunKind.WORKFLOW:
        raise ValueError(f"run {run.run_id} 是 {run.kind} 形态，不支持重载定义")
    if run.status in TERMINAL_STATUSES:
        raise ValueError(f"run {run.run_id} 已终态（{run.status}），重载定义需在暂停态进行")
    if rt is None or rt.poisoned:
        raise RuntimeError(f"run {run.run_id} 无可用驱动运行时，重载定义需在暂停态进行")
    if run.status != RunStatus.PAUSED:
        raise ValueError(f"run {run.run_id} 运行中（{run.status}），重载定义仅暂停态受理，请先暂停")
    reloader = getattr(factory, "reload_definition", None) if factory is not None else None
    if not callable(reloader):
        raise ValueError(f"格式 {run.format} 的驱动工厂不支持重载定义")
    source = Path(program_path).expanduser() if program_path else Path(run.program_ref)
    if not source.is_file():
        raise ValueError(f"工作流源文件不存在：{source}")
    return reloader, source, rt.driver


def validate_member_resume(
    run: RunRecord,
    session_id: str,
    *,
    in_runtimes: bool,
    stop_marked: bool,
    is_resumable: Callable[[str], bool],
) -> None:
    """校验 workflow run 成员级恢复资格，不满足时抛 MemberResumeDeniedError。"""
    if run.kind != RunKind.WORKFLOW:
        return
    if run.status != RunStatus.RUNNING or not in_runtimes or stop_marked:
        if run.status == RunStatus.PAUSED:
            raise MemberResumeDeniedError(f"run {run.run_id} 已暂停，请先恢复整个 Run")
        raise MemberResumeDeniedError(f"run {run.run_id} 已结束，请重新启动整个 Run")
    if not is_resumable(session_id):
        raise MemberResumeDeniedError(f"session {session_id} 不是可恢复的用户暂停成员")


def bind_driver_checkpoint(
    driver: RunDriver,
    rt: RunRuntime,
    commit_checkpoint: Callable[[RunRuntime, PersistDriverState], Awaitable[None]],
) -> None:
    """若驱动支持 checkpoint 回调，绑定跨线程同步提交桥。"""
    bind_checkpoint = getattr(driver, "bind_checkpoint", None)
    if not callable(bind_checkpoint):
        return
    loop = asyncio.get_running_loop()

    def emit_checkpoint(action: PersistDriverState) -> None:
        # 驱动线程等宿主提交；SQLite I/O 留在 Run 平面，事件循环不阻塞。
        try:
            caller_loop = asyncio.get_running_loop()
        except RuntimeError:
            caller_loop = None
        if caller_loop is loop:
            raise RuntimeError("驱动 checkpoint 不得在宿主事件循环线程执行")
        asyncio.run_coroutine_threadsafe(commit_checkpoint(rt, action), loop).result()

    bind_checkpoint(emit_checkpoint)


async def prepare_workflow_run(
    run_store: RunStore,
    driver_factories: Mapping[str, RunDriverFactory],
    freeze_fn: Callable[[str, Path], Path],
    config: RunConfig,
    program_path: Path | str,
) -> tuple[RunRecord, str, RunDriver]:
    """启动 workflow run 的记录段：查工厂 → mint(pending) → 冻结程序 → 建驱动 → running。

    mint 后任一步失败立即 finish(failed)，不留 pending 残行。
    """
    fmt = config.format or ""
    factory = driver_factories.get(fmt)
    if factory is None:
        registered = ", ".join(sorted(driver_factories)) or "无"
        raise ValueError(
            f"格式 {fmt} 没有驱动工厂（已登记：{registered}）——"
            "工厂由插件经 get_run_driver_factories 登记"
        )
    program = Path(program_path)
    params = dict(config.params)
    run = await run_store.create(
        config.program_ref,
        fmt,
        labels=dict(config.labels),
        params=params,
        status=RunStatus.PENDING,
        kind=RunKind.WORKFLOW,
        work_dir=config.work_dir,
        max_parallel=config.max_parallel,
    )
    try:
        frozen = freeze_fn(run.run_id, program)
        driver = factory.create(run, frozen, dict(config.params))
        await run_store.update_status(run.run_id, RunStatus.RUNNING)
    except RunOccupiedError as e:
        # 占用拒绝不是启动崩溃：显式落占用原因，不贴 crash_during_start
        await run_store.finish(run.run_id, RunStatus.FAILED, error=str(e))
        raise
    except Exception as e:
        await run_store.finish(run.run_id, RunStatus.FAILED, error=f"crash_during_start: {e}")
        raise
    return run, fmt, driver


async def restore_workflow_driver(
    run: RunRecord,
    *,
    run_store: RunStore,
    driver_factories: Mapping[str, RunDriverFactory],
    list_sessions: Callable[[str], Awaitable[list[RunSessionInfo]]],
    guarded_call: Callable[..., Awaitable[Any]],
    frozen_program_fn: Callable[[str], Path],
) -> RunDriver:
    """终态重开的驱动重建：优先快照 restore，缺快照回退冻结程序 re-create。"""
    factory = driver_factories.get(run.format)
    if factory is None:
        error = f"格式 {run.format} 没有驱动工厂，无法重开 run {run.run_id}"
        await run_store.finish(run.run_id, RunStatus.FAILED, error=error)
        raise ValueError(error)
    sessions = await list_sessions(run.run_id)
    try:
        blob = await run_store.load_driver_state(run.run_id)
        if blob is not None:
            return cast(
                "RunDriver",
                await guarded_call(run.format, factory.restore, run, blob, list(sessions)),
            )
        return cast(
            "RunDriver",
            await guarded_call(
                run.format,
                factory.create,
                run,
                frozen_program_fn(run.run_id),
                dict(run.params),
            ),
        )
    except Exception as e:
        await run_store.finish(run.run_id, RunStatus.FAILED, error=f"unrecoverable: {e}")
        raise


async def shutdown_run_runtimes(
    runtimes: list[tuple[str, RunRuntime]],
    shutdown_run_fn: Callable[[str, RunRuntime], Awaitable[None]],
) -> None:
    """并发收尾所有活动 run。

    不落终态——下次 boot 恢复链接续（可恢复性优于标记 stopped）；收尾
    经终态序列停成员、杀掉 run 键进程。
    """
    if not runtimes:
        return
    # 各 run 的 FIFO/任务/进程注册表彼此隔离，并发收尾把 run 平面的
    # 耗时上界限制为单个卡死 run 的完整收尾时长，不随 run 数累加而超出
    # 调用方的全局关停预算
    results = await asyncio.gather(
        *(shutdown_run_fn(run_id, rt) for run_id, rt in runtimes),
        return_exceptions=True,
    )
    for (run_id, _), result in zip(runtimes, results, strict=True):
        if isinstance(result, Exception):
            logger.warning("run %s 关停收尾异常", run_id, exc_info=result)


class DriverCallPools:
    """驱动调用线程池：按 format 分片的有界线程池，单驱动故障只废自己的分片。

    后台导出线程（每任务独立线程）经 guarded_call 会到达这里；check-then-set
    以线程锁守卫，防两个并发首调各建一个池、输家从注册表脱落泄漏。
    """

    def __init__(self) -> None:
        self._pools: dict[str, ThreadPoolExecutor] = {}
        self._guard = threading.Lock()

    def pool(self, fmt: str) -> ThreadPoolExecutor:
        """取 format 分片池（惰性创建）。"""
        pool = self._pools.get(fmt)
        if pool is None:
            with self._guard:
                pool = self._pools.get(fmt)
                if pool is None:
                    pool = ThreadPoolExecutor(
                        max_workers=_DECIDE_POOL_PER_FORMAT, thread_name_prefix=f"decide:{fmt}"
                    )
                    self._pools[fmt] = pool
        return pool

    def submit(self, fmt: str, fn: Any, *args: Any) -> Future[Any]:
        """把调用提交到 format 分片池。"""
        return self.pool(fmt).submit(fn, *args)

    def shutdown(self) -> None:
        """关停全部分片池。

        卡死驱动的线程不可杀：取消排队项后不等待执行中的调用，等待会把
        整个关停挂死在它身上；被弃调用的迟到结果本就无人消费。
        """
        for pool in self._pools.values():
            pool.shutdown(wait=False, cancel_futures=True)
        self._pools.clear()


def build_export_service(
    run_store: RunStore,
    event_store: Any,
    run_root: Path,
    factory_lookup: Callable[[str], RunDriverFactory | None],
    guarded_call: Callable[..., Awaitable[Any]],
    config: Any,
    workspace: WorkspaceArchiveHooks,
) -> RunExportService:
    """装配导出服务：全局 runtime 与用户目录扫描开关取自宿主配置。

    带状态导出的导出器一并装配：工作区归档动作（WIP、bundle、种子读取）由协调器以
    ``workspace`` 钩子注入——工作区核心只经协调器引用，导出模块不碰它。
    """
    return RunExportService(
        run_store=run_store,
        event_store=event_store,
        run_root=run_root,
        factory_lookup=factory_lookup,
        guarded_call=guarded_call,
        default_runtime=getattr(config, "runtime", "") or "",
        scan_user_homes=getattr(config, "claude_scan_user_homes", False),
        state_exporter=RunStateExporter(
            run_store=run_store,
            run_root=run_root,
            factory_lookup=factory_lookup,
            config=config,
            workspace=workspace,
        ),
    )


async def execute_driver_op(
    rt: RunRuntime,
    op: OpRequest,
    *,
    call_driver_soft: Callable[..., Awaitable[Any]],
    world: Callable[[RunRuntime], Awaitable[RunWorld]],
    persist_snapshot: Callable[[RunRuntime], Awaitable[None]],
    dispatch_op_events: Callable[[RunRuntime, list[RunAction]], Awaitable[None]],
) -> tuple[Any, bool]:
    """单个操作的执行体：projection / world op / 普通 op 三分支。

    返回 (应答, 是否改变了驱动状态)；无 world 面的驱动按未改变计。
    """
    if op.op == "__projection__":
        return await call_driver_soft(rt, "projection"), False
    world_handler = getattr(rt.driver, "handle_world_op", None)
    if not callable(world_handler):
        return await call_driver_soft(rt, "handle_op", op.op, dict(op.args)), False
    result, changed, events = await call_driver_soft(
        rt,
        "handle_world_op",
        await world(rt),
        op.op,
        dict(op.args),
    )
    if changed:
        await persist_snapshot(rt)
    await dispatch_op_events(rt, events)
    return result, changed


async def await_sessions_task(host: RunHost, rt: RunRuntime, action: AwaitSessions) -> None:
    """session 等待后台任务：等待完成（超时已保证停 session）后仅唤醒循环。"""
    try:
        await host.await_sessions(rt.run_id, list(action.ids), action.timeout_s)
    except Exception:
        logger.exception("run %s 成员等待异常", rt.run_id)
    rt.wake.set()


async def apply_pause_state_transition(
    run_store: RunStore,
    run_id: str,
    rt: RunRuntime | None,
    status: str,
    pause_reason: str | None,
) -> None:
    """档位落盘与派生缓存同步：先置缓存立即生效，写库失败时回滚缓存。"""
    if rt is None:
        await run_store.update_pause_state(run_id, status, pause_reason)
        return
    prev = (rt.paused, rt.pause_reason)
    rt.paused, rt.pause_reason = status == RunStatus.PAUSED, pause_reason
    rt.pause_synced = True
    try:
        await run_store.update_pause_state(run_id, status, pause_reason)
    except BaseException:
        rt.paused, rt.pause_reason = prev
        raise


async def apply_paused_controls(
    rt: RunRuntime,
    ctrls: list[ControlNotification],
    call_control: Callable[[RunRuntime, ControlNotification], Awaitable[None]],
) -> None:
    """暂停轮内逐条投递控制通知，并同步 pause_acknowledged 标志。"""
    for ctrl in ctrls:
        await call_control(rt, ctrl)
        if ctrl.kind is ControlKind.PAUSED:
            rt.pause_acknowledged = True
        elif ctrl.kind is ControlKind.RESUMED:
            rt.pause_acknowledged = False


async def serve_driver_ops(
    rt: RunRuntime,
    ops: list[OpRequest],
    execute_op: Callable[[RunRuntime, OpRequest], Awaitable[tuple[Any, bool]]],
) -> bool:
    """消费 OpRequest：run 任务内调驱动方法并回填 Future（异常转应答错误）。

    操作异常只回错误应答、不中毒 run——操作是外部请求（如未知 op 名），
    不构成驱动失效；中毒语义留给 decide/snapshot 这类决策面失败。
    返回是否有操作改变了驱动状态（暂停轮据此触发维护 decide）。
    """
    changed = False
    for op in ops:
        try:
            result, op_changed = await execute_op(rt, op)
        except _DriverError:
            settle_op_reply(op, RuntimeError(f"驱动 {rt.format} 不可用"))
        except Exception as e:
            settle_op_reply(op, e)
        else:
            settle_op_reply(op, result)
            changed = changed or op_changed
    return changed


async def persist_final_projection(
    rt: RunRuntime,
    *,
    timeout_s: float,
    call_driver_soft: Callable[..., Awaitable[Any]],
    save_driver_projection: Callable[[str, dict[str, Any]], Awaitable[None]],
) -> None:
    """终态最终投影：run 任务退出前把 projection() 落盘——终态后 /state 的
    降级首选读源（快照是恢复形状，消费面不可渲染）。软守护：失败/中毒
    不拦收尾，降级读自然回落快照。
    """
    if rt.poisoned:
        return
    try:
        projection = await asyncio.wait_for(
            call_driver_soft(rt, "projection"),
            timeout=timeout_s,
        )
    except Exception:
        logger.debug("终态投影读取失败，回落快照读源", exc_info=True)
    else:
        if isinstance(projection, dict):
            await save_driver_projection(rt.run_id, projection)


async def call_driver_guarded(
    rt: RunRuntime,
    method: str,
    args: tuple[Any, ...],
    *,
    decide_timeout_s: float,
    submit_call: Callable[..., Future[Any]],
    fail_run: Callable[[RunRuntime, str, str], Awaitable[None]],
) -> Any:
    """有界线程池与超时守护的驱动调用；超时或异常即触发失败收尾。"""
    if rt.poisoned:
        raise _DriverError(rt.format)
    fn = getattr(rt.driver, method)
    try:
        return await asyncio.wait_for(
            asyncio.wrap_future(submit_call(rt, fn, *args)),
            timeout=decide_timeout_s,
        )
    except TimeoutError:
        await fail_run(
            rt,
            f"driver_{method}_timeout",
            f"驱动 {rt.format} 第 {rt.rounds} 轮 {method} 超时（>{decide_timeout_s}s）",
        )
        raise _DriverError(rt.format) from None
    except Exception as e:
        await fail_run(
            rt,
            f"driver_{method}_error",
            f"驱动 {rt.format} 第 {rt.rounds} 轮 {method} 异常：{e}",
        )
        raise _DriverError(rt.format) from e


async def _wait_task_exit(task: asyncio.Task[None], timeout_s: float) -> bool:
    """有界等待已取消的 run 任务退出；取消被收尾路径吸收（任务不退出）时返回 False。"""
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout_s)
    except TimeoutError:
        return False
    except asyncio.CancelledError:
        if not task.cancelled():
            raise  # 被取消的是等待方自身：保住外层取消语义
    except Exception:
        return True  # 任务带着自身异常退出：已死即可，异常面由运行环留痕
    return True


async def _drain_driver_calls(rt: RunRuntime, timeout_s: float) -> bool:
    """有界等待该 run 未完成的驱动线程退出；超时返回 False（卡死线程等不到）。"""
    deadline = time.monotonic() + timeout_s
    while rt.driver_calls:
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(0.05)
    return True


async def run_surrogate_snapshot(
    run_id: str,
    rt: RunRuntime,
    task: asyncio.Task[None],
    *,
    cancel_exit_timeout_s: float,
    thread_drain_s: float,
    snapshot_timeout_s: float,
    call_driver_soft: Callable[..., Awaitable[Any]],
    persist_driver_state: Callable[[str, Any], Awaitable[None]],
) -> None:
    """排空超时后的代办快照：依次等任务与驱动线程退出，单写者确立后抓取并落盘。"""
    task.cancel()
    if not await _wait_task_exit(task, cancel_exit_timeout_s):
        logger.warning(
            "run %s 代办快照放弃：任务取消后 %ss 内未退出",
            run_id,
            cancel_exit_timeout_s,
        )
        return
    if not await _drain_driver_calls(rt, thread_drain_s):
        logger.warning(
            "run %s 代办快照放弃：%ss 内驱动线程未退出",
            run_id,
            thread_drain_s,
        )
        return
    try:
        blob = await asyncio.wait_for(call_driver_soft(rt, "snapshot"), timeout=snapshot_timeout_s)
        await persist_driver_state(run_id, blob)
    except Exception as e:
        logger.warning("run %s 代办快照放弃（%s: %s）", run_id, type(e).__name__, e)


async def dispatch_session_action(
    host: RunHost,
    orchestrator: Any,
    notify: Callable[[str, RunNotification], None],
    rt: RunRuntime,
    action: RunAction,
) -> bool:
    """成员类动作派发；返回 False 表示 action 不属本组。"""
    if isinstance(action, StartSession):
        rt.amt_injected = False
        host.start_run_session(rt.run_id, action.spec, action.role, action.context)
    elif isinstance(action, RestartSession):
        rt.amt_injected = False
        host.restart_run_session(
            rt.run_id,
            action.session_id,
            action.policy,
            spec_override=action.spec_override,
            context_override=action.context_override,
        )
    elif isinstance(action, AwaitSessions):
        task = asyncio.create_task(
            await_sessions_task(host, rt, action), name=f"run-await:{rt.run_id}"
        )
        rt.await_tasks.add(task)
        task.add_done_callback(rt.await_tasks.discard)
    elif isinstance(action, ReplaySessionOutcome):
        event = await asyncio.to_thread(
            orchestrator.event_router.get_latest_session_outcome_sync,
            action.session_id,
        )
        outcome = parse_session_outcome(event.data) if event is not None else None
        notify(rt.run_id, SessionOutcomeReplayed(action.session_id, outcome))
    elif isinstance(action, DiscardSession):
        await host.discard_run_session(rt.run_id, action.session_id)
    else:
        return False
    return True


async def dispatch_process_action(
    host: RunHost,
    driver_pause_run: Callable[[str, str], Awaitable[Any]],
    artifact_base_dir: Callable[[RunRuntime, str | None], Awaitable[str | None]],
    rt: RunRuntime,
    action: RunAction,
) -> bool:
    """进程/定时器/事件/持久化类动作派发；返回 False 表示 action 不属本组。"""
    if isinstance(action, StartProcess):
        host.start_process(
            rt.run_id,
            action.cmd,
            action.cwd,
            env=dict(action.env) if action.env else None,
            context=action.context,
            stream=action.stream,
        )
    elif isinstance(action, KillProcesses):
        await host.kill_processes(rt.run_id, action.context)
    elif isinstance(action, ArmTimer):
        host.arm_timer(rt.run_id, action.timer_id, action.delay_s)
    elif isinstance(action, CancelTimer):
        host.cancel_timer(rt.run_id, action.timer_id)
    elif isinstance(action, ReadArtifact):
        base_dir = await artifact_base_dir(rt, action.context)
        await host.read_artifact(
            rt.run_id, action.path, action.field, action.context, base_dir=base_dir
        )
    elif isinstance(action, EmitEvent):
        await host.emit_run_event(
            rt.run_id, action.event_type, action.data or {}, context=action.context
        )
    elif isinstance(action, PersistDriverState):
        await host.persist_driver_state(rt.run_id, dict(action.blob), history=False)
    elif isinstance(action, PauseRun):
        # 驱动自暂停：不杀进行中进程的受理分支（手动路杀进程、回执带 manual）
        await driver_pause_run(rt.run_id, action.reason)
    else:
        return False
    return True
