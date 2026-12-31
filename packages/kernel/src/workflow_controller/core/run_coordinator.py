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

"""RunCoordinator——run 平面的协调组件簇。

run 生命周期、成员编排与决策循环的宿主。对上提供 run 锚定的操作面；
对下只经 Session Orchestrator 原语操作成员；驱动在侧翼经 SDK 协议
（动作/通知）交互，其方法调用全部发生在所属 run 的任务内。

组件按变更轴拆分，防单类膨胀：本模块 = 本体（装配 + 决策循环 + 任务
注册表）+ _GroupControlEngine / _AdmissionGate / _TerminalSequencer /
_RecoveryService（模块内部实现类，`_` 前缀私有命名、
无模块外消费者；可见性与 coord._ 耦合棘轮由架构测试钉死）。
RunHost（成员执行服务面，公共命名 + 显式构造注入）住 core/run_host.py，
此处保留兼容导出。导出实现住 core/run_export.py，export_run 惰性装配、不设组件类。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import shutil
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from workflow_controller.core import run_coordinator_helpers as _rc_helpers
from workflow_controller.core.checkpoints import (
    CheckpointStore,
    CheckpointTrigger,
    checkpoint_to_dict,
)
from workflow_controller.core.run_coordinator_helpers import (
    LoopState as LoopState,
)
from workflow_controller.core.run_coordinator_helpers import (
    RunConfig as RunConfig,
)
from workflow_controller.core.run_coordinator_helpers import (
    RunRuntime as RunRuntime,
)
from workflow_controller.core.run_coordinator_helpers import (
    _DriverError as _DriverError,
)
from workflow_controller.core.run_coordinator_helpers import (
    _Reconciler,
)
from workflow_controller.core.run_coordinator_helpers import (
    next_loop_state as next_loop_state,
)
from workflow_controller.core.run_export import RunStateExportingError, export_state_refusal_reason
from workflow_controller.core.run_host import KILL_GRACE_S as KILL_GRACE_S
from workflow_controller.core.run_host import STOP_DRAIN_TIMEOUT_S as STOP_DRAIN_TIMEOUT_S
from workflow_controller.core.run_host import RunHost
from workflow_controller.core.run_restore import RunRestoreService
from workflow_controller.core.run_state_export import WorkspaceArchiveHooks
from workflow_controller.core.runs import (
    MemberResumeDeniedError,
    RunKind,
    RunNotFoundError,
    RunStatus,
    SessionNotInRunError,
)
from workflow_controller.core.status_maps import (
    TERMINAL_STATUSES,
    implicit_projection_status,
    next_pause_gear,
)
from workflow_controller.core.workspace import ScopeKind, ScopeState
from workflow_controller.core.workspace.actions import (
    AbandonScope as CoreAbandonScope,
)
from workflow_controller.core.workspace.actions import (
    IntegrateScope as CoreIntegrateScope,
)
from workflow_controller.core.workspace.actions import (
    PrepareScopeWorkspace as CorePrepareScopeWorkspace,
)
from workflow_controller.core.workspace.actions import (
    ScopeIntegrated as CoreScopeIntegrated,
)
from workflow_controller.core.workspace.actions import (
    ScopeWorkspaceSpec as CoreScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.claims import (
    WORKSPACE_CLAIM_REJECTED_EVENT,
    ClaimRejectedError,
)
from workflow_controller.core.workspace.manager import RetractTarget, ScopeQuiesceFailedError
from workflow_controller.core.workspace.repository import (
    WorkspaceRepository,
    WorkspaceRepositoryError,
)
from workflow_controller.core.workspace.scope_ledger import tree_root_scope_id
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime, load_tree_config
from workflow_controller.plugin.run_driver import (
    START_LIKE_ACTIONS,
    AllSessionsTerminal,
    CancelTimer,
    ControlKind,
    ControlNotification,
    EmitEvent,
    FinishRun,
    OpRequest,
    PersistDriverState,
    RestartSession,
    RunAction,
    RunNotification,
    RunSessionInfo,
    RunWorld,
    SessionControlApplied,
    SessionOutcomeNotification,
    StartProcess,
    StartSession,
)
from workflow_controller.plugin.workspace import (
    AbandonScope,
    CommitScopeTerminal,
    IntegrateScope,
    PrepareScopeWorkspace,
    RestoreCommitted,
    RetractIntegrationLine,
    WorkspaceScopeKind,
    WorkspaceTreeConfig,
)
from workflow_controller.session.events import EventType, SessionOutcome
from workflow_controller.watchdog.fault import (
    SCOPE_QUIESCE_FAILED_RULE,
    WORKSPACE_CONFLICT_RULE,
    fault_event_type,
)

if TYPE_CHECKING:
    from collections.abc import (
        Awaitable,
        Callable,
        Collection,
        Iterable,
        Iterator,
        Mapping,
        Sequence,
    )
    from concurrent.futures import Future, ThreadPoolExecutor

    from workflow_controller.core.orchestrator import Orchestrator, SessionFacts
    from workflow_controller.core.run_export import RunExportService
    from workflow_controller.core.run_restore import RestoreResult, RestoreWorkspace
    from workflow_controller.core.runs import RunRecord, RunStore, SessionRunAffiliationRecord
    from workflow_controller.core.session_run_affiliation import (
        SessionRunAffiliation,
        SessionRunAffiliationService,
    )
    from workflow_controller.core.workspace.manager import BackgroundDrainHook
    from workflow_controller.core.workspace.scope_tree import ScopeRecord
    from workflow_controller.event.event_bus import EventBus
    from workflow_controller.plugin.run_driver import RunDriver, RunDriverFactory

logger = logging.getLogger(__name__)

# 带状态导出时要打 WIP 的作用域状态：有 worktree 的活动 / 待集成作用域（根检出的未提交状态由集成线承接）
_STATE_LIVE = (ScopeState.ACTIVE, ScopeState.AWAITING_INTEGRATION)

DECIDE_TIMEOUT_S = 60.0  # 单轮驱动调用（decide/snapshot 等）的超时上界
_OP_DRIVER_WAIT_S = (
    75.0  # 操作通道软调上界：高于 decide 守护（60s），慢操作的真实落点先于本层超时回执
)
TASK_CANCEL_EXIT_TIMEOUT_S = (
    5.0  # cancel 后等 run 任务退出的上界：取消可能被收尾路径吸收（任务不退出），关停不随之挂死
)
SURROGATE_THREAD_DRAIN_S = 2.0  # 代办快照前等在途驱动线程退出的上界（保证单写者）
SURROGATE_SNAPSHOT_TIMEOUT_S = 10.0  # 代办快照专用超时：宽于投影短超时（大状态快照需数秒）、紧于 decide 快照超时（不因卡死驱动拖住关停）
OP_REPLY_TIMEOUT_S = 30.0  # OpRequest 应答通道的通用等待上界
STATE_PROJECTION_TIMEOUT_S = 2.0  # /state 投影请求短超时（忙时降级读盘上快照）
_FINAL_PROJECTION_TIMEOUT_S = (
    10.0  # 收尾投影档：与代办快照同界（宽于投影短超时、紧于 decide 守护），不因卡死驱动拖住任务退出
)
_DECIDE_POOL_PER_FORMAT = 2  # 每 format 分片的 decide 线程池 worker 数


class _GroupControlEngine:
    """组控语义：pause/resume/stop/steer 的档位记账、成员扫掠与进程处置。"""

    def __init__(self, coordinator: RunCoordinator) -> None:
        self._coord = coordinator

    async def pause_run(self, run_id: str) -> RunRecord:
        """手动暂停：置档→排空在途出生→挂起在跑 session（记组暂停账）→投受理
        回执（manual）→杀 run 键在途进程。

        回执必须先于杀入队：被杀回执若先到，驱动尚未记下暂停语境，会把
        被杀照真失败结算（「暂停变失败」）。manual 即「宿主已杀在途」，
        驱动据此把被杀回执照暂停终止入账。
        """
        coord = self._coord
        done, rt, _ = await self._begin_pause(run_id, "pause_run")
        if done is not None:
            return done
        await self._suspend_sessions(run_id)
        self._emit_paused(run_id, rt, {"reason": "manual"})
        # 终止不是挂起：暂停窗 run 键进程零存活（先排空在途 spawn 再按注册表杀）
        await coord.drain_run_process_spawns(run_id, STOP_DRAIN_TIMEOUT_S)
        await coord.kill_run_processes(run_id)
        return await self._gated_run(run_id)

    async def driver_pause_run(self, run_id: str, reason: str) -> RunRecord:
        """驱动自暂停受理（不杀在途）：置档→排空在途出生→记组暂停账（不挂
        起 session）→投受理回执（带驱动原 reason，不带 manual）。

        条件暂停卡的是等待，在途 session 的活与等待无关——放行跑完，回执
        滞留 FIFO 到恢复轮一并进 decide；受理期到点的定时器/会话超时是真
        超时，照常结算。auth 保持档不记成员账：该档恢复直落 running、不
        经 resume_run，'run' 账无清理通路，记了必成与事实的漂移残留。
        """
        done, rt, pause_reason = await self._begin_pause(run_id, "driver_pause")
        if done is not None:
            return done
        if pause_reason != "auth":
            await self._mark_all_sessions_paused_by_run(run_id)
        self._emit_paused(run_id, rt, {"reason": reason})
        return await self._gated_run(run_id)

    async def resume_run(self, run_id: str, payload: Mapping[str, Any] | None = None) -> RunRecord:
        """恢复：仅受理用户档（auth 档未恢复时拒绝）；挂起过的 session 恢复、组暂停账全量清。

        payload 随 RESUMED 通知透传给驱动（外部答复等恢复上下文）。从未挂
        起的 'run' 记账（驱动路受理不挂 session，恢复时仍在跑或已落终态）
        仅清账——组暂停窗已结束，残留会让「组暂停压住」与事实漂移。
        """
        coord = self._coord
        run = await self._gated_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run  # 终态重复控制 = no-op
        status, reason = next_pause_gear("resume_run", run.status, run.pause_reason)
        rt = coord.get_runtime(run_id)
        await coord.apply_pause_state(run_id, rt, status, reason)
        for row in await coord.list_run_session_rows(run_id):
            if row.paused_by != "run":
                continue  # 用户手动暂停的照旧跳过、不代劳
            if coord.session_is_resumable(row.session_id):
                try:
                    await coord.resume_session(row.session_id)
                except Exception:
                    continue  # 恢复失败保留记账，下次 resume 重试
            with contextlib.suppress(Exception):
                await coord.set_session_paused_by(run_id, row.session_id, None)
        if rt is not None:
            coord.notify_run(run_id, ControlNotification(kind=ControlKind.RESUMED, payload=payload))
        return await coord.get_run(run_id)

    async def stop_run(self, run_id: str) -> RunRecord:
        """终态控制：受理即取得终态裁决权；run 任务收尾轮后统一走终态序列。"""
        coord = self._coord
        run = await self._gated_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run  # 查账 no-op（驱动裁决先落账的同款受理）
        # 受理标记先置位（本段无 await）：mint→spawn 窗口内受理的 stop 不再拉起。
        # container 无 spawn，置位即永久残留（无 run 任务退出可清），不设。
        if run.kind == RunKind.WORKFLOW:
            coord.mark_stop_accepted(run_id)
        await coord.kill_run_processes(run_id)  # 进程组先于 session 停止
        rt = coord.get_runtime(run_id)
        if rt is not None:
            coord.notify_run(run_id, ControlNotification(kind=ControlKind.STOPPED))
            task = coord.get_run_task(run_id)
            if task is not None:
                await self._drain_run_task(task)
        record = await coord.sequence_run_terminal(
            run_id, finish_status=RunStatus.STOPPED, drain_timeout=STOP_DRAIN_TIMEOUT_S
        )
        if record is None:
            raise RuntimeError("finish_status 给定时必须返回记录行")
        return record

    async def steer_run(self, run_id: str, message: str) -> None:
        """run 级转向：有驱动经通知（驱动决定转向谁）；无驱动直播 RUNNING 成员并留痕。"""
        coord = self._coord
        run = await coord.get_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return
        if run.kind == RunKind.WORKFLOW:
            if coord.get_runtime(run_id) is not None:
                coord.notify_run(
                    run_id,
                    ControlNotification(kind=ControlKind.STEERED, payload={"message": message}),
                )
            return
        for sid in await coord.list_run_session_ids(run_id):
            facts = coord.get_session_facts(sid)
            if facts is not None and facts.state == "running":
                with contextlib.suppress(Exception):
                    await coord.inject_session_prompt(sid, message)
        with contextlib.suppress(Exception):
            await coord.emit_run_event(
                run_id,
                "run_steered",
                {"message": message},
            )

    async def _gated_run(self, run_id: str) -> RunRecord:
        """组控受理门：查账并拒绝 implicit run（状态=成员投影，无独立控制）。"""
        run = await self._coord.get_run(run_id)
        if run.kind == RunKind.IMPLICIT:
            raise ValueError(f"run {run_id} 是隐式 run（状态=成员投影，无独立控制）")
        return run

    async def _drain_run_task(self, task: asyncio.Task[None]) -> None:
        """run 任务的受控收尾：限时等退出，超时 cancel 后彻底收割。"""
        try:
            await asyncio.wait_for(asyncio.shield(task), STOP_DRAIN_TIMEOUT_S)
        except TimeoutError:
            task.cancel()
            with contextlib.suppress(BaseException):
                await task

    async def _begin_pause(
        self, run_id: str, writer: str
    ) -> tuple[RunRecord | None, RunRuntime | None, str | None]:
        """暂停受理公共骨架：终态门→落档→排空在途出生。

        返回 (终态记录行, 运行时, 落定档位)——记录行非 None 即终态重复
        控制，调用方照 no-op 返回。
        """
        coord = self._coord
        run = await self._gated_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run, None, run.pause_reason
        status, pause_reason = next_pause_gear(writer, run.status, run.pause_reason)
        rt = coord.get_runtime(run_id)
        await coord.apply_pause_state(run_id, rt, status, pause_reason)
        await coord.drain_run_session_births(run_id, STOP_DRAIN_TIMEOUT_S)
        return None, rt, pause_reason

    async def _pausable_session_ids(self, run_id: str) -> list[str]:
        """在跑成员 session 清单（跳过已结束/已暂停，绝不覆盖 stop_reason）。"""
        coord = self._coord
        rows = await coord.list_run_session_rows(run_id)
        return [row.session_id for row in rows if coord.session_is_pausable(row.session_id)]

    async def _mark_session_paused_by_run(self, run_id: str, session_id: str) -> None:
        """记组暂停账（paused_by='run'）；记录写失败不阻断扫掠。"""
        with contextlib.suppress(Exception):
            await self._coord.set_session_paused_by(run_id, session_id, "run")

    async def _suspend_sessions(self, run_id: str) -> None:
        """挂起在跑 session 并记组暂停账；挂起失败的跳过（记账与挂起同体）。"""
        coord = self._coord
        for sid in await self._pausable_session_ids(run_id):
            try:
                await coord.pause_session(sid)
            except Exception:
                logger.warning("挂起 session %s 失败，跳过该成员的暂停记账", sid, exc_info=True)
            else:
                await self._mark_session_paused_by_run(run_id, sid)

    async def _mark_all_sessions_paused_by_run(self, run_id: str) -> None:
        """只记组暂停账、不挂起 session（驱动自暂停路：在途照常跑完）。"""
        for sid in await self._pausable_session_ids(run_id):
            await self._mark_session_paused_by_run(run_id, sid)

    def _emit_paused(
        self, run_id: str, rt: RunRuntime | None, payload: dict[str, str] | None
    ) -> None:
        """受理回执 PAUSED 入队（payload reason 表宿主杀在途与否）。"""
        if rt is not None:
            self._coord.notify_run(
                run_id, ControlNotification(kind=ControlKind.PAUSED, payload=payload)
            )


class _AdmissionGate:
    """并发准入：Start 类动作按 run.max_parallel 挂起/放行（驱动不感知）。

    容量语义承接编排信号量：槽位自派发起占用、成员终态才释放（在途出生
    与活成员都占槽；in_flight 另按回执回收，仅作 world 口径）。
    """

    def __init__(self, coordinator: RunCoordinator) -> None:
        self._coord = coordinator

    @staticmethod
    def defer(rt: RunRuntime, action: RunAction) -> None:
        """挂起动作（容量不足或冻结窗）；Start 类计入在途，与 world 口径一致。"""
        rt.deferred.append(action)
        if isinstance(action, START_LIKE_ACTIONS):
            rt.deferred_starts += 1
            rt.in_flight += 1

    @staticmethod
    def _mark_in_flight(rt: RunRuntime, action: RunAction) -> None:
        """在途标记（world 成员 in_flight 投影）：出生记 context，重启记 session。"""
        if isinstance(action, StartSession) and action.context:
            rt.in_flight_contexts.add(action.context)
        elif isinstance(action, RestartSession):
            rt.in_flight_sessions.add(action.session_id)

    def admit(self, rt: RunRuntime, action: RunAction | None = None) -> bool:
        """容量判定：在途出生 + 未终态成员未达上限（None = 不限）。

        在册未终态成员的重启是槽位置换：目标成员自身不占新槽（正在重启的
        成员从活成员计数中剔除）——否则 in_flight 与 deferred_starts 相消后
        active 仍含目标成员，pump 永不弹、run 挂死。
        """
        cap = rt.max_parallel
        if cap is None:
            return True
        replacing = set(rt.in_flight_sessions)
        if isinstance(action, RestartSession):
            replacing.add(action.session_id)
        active = rt.in_flight - rt.deferred_starts
        active += sum(
            1
            for sid in rt.session_ids
            if sid not in replacing and not self._coord.session_is_terminal(sid)
        )
        return active < cap

    def charge(self, rt: RunRuntime, action: RunAction) -> None:
        """直发动作计入在途（与 defer 对称，回执统一回收）。"""
        if isinstance(action, START_LIKE_ACTIONS):
            rt.in_flight += 1
            self._mark_in_flight(rt, action)

    def pump(self, rt: RunRuntime) -> list[RunAction]:
        """容量内按序弹出挂起动作（暂停窗/终态轮由调用方把关，此处不弹）。"""
        out: list[RunAction] = []
        while rt.deferred:
            action = rt.deferred[0]
            if isinstance(action, START_LIKE_ACTIONS) and not self.admit(rt, action):
                break
            rt.deferred.popleft()
            if isinstance(action, START_LIKE_ACTIONS):
                rt.deferred_starts -= 1
                self._mark_in_flight(rt, action)
            out.append(action)
        return out


class _TerminalSequencer:
    """终态收尾原语：冻结在途出生、清挂起、收尾轮与退出后处置的唯一实现。"""

    def __init__(self, coordinator: RunCoordinator, host: RunHost) -> None:
        self._coord = coordinator
        self._host = host

    async def sequence(
        self, run_id: str, *, finish_status: str | None, drain_timeout: float
    ) -> RunRecord | None:
        """终态收尾序列：排空在途出生→停成员→排空 spawn→置杀进程→清定时器→落终态（None=保持非终态）。"""
        coord = self._coord
        await coord.drain_run_session_births(run_id, drain_timeout)
        for sid in await coord.list_run_session_ids(run_id):
            with contextlib.suppress(Exception):
                await coord.stop_session(sid)
        await coord.drain_run_process_spawns(run_id, drain_timeout)
        await coord.kill_run_processes(run_id)
        self._host.cancel_run_timers(run_id)
        if finish_status is None:
            return None
        run = await coord.get_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run  # 落账前查账：终态已定即受理 no-op，不调 finish
        return await coord.finish_run(run_id, finish_status)


class _RecoveryService:
    """boot 恢复对账组件序列：名册成员对账 → 分类判定 → 驱动重建 → 续跑拉起。

    每步按名可独立跳过（skip 名单，启动路径排障用）；run 级与成员级两条
    对账循环共用 _Reconciler 骨架；归属补铸由归属服务在更早的 boot 阶段完成，
    此处不重复。
    """

    def __init__(
        self,
        coordinator: RunCoordinator,
        run_store: RunStore,
        orchestrator: Orchestrator,
        factories: Mapping[str, RunDriverFactory],
        guarded_call: Callable[..., Awaitable[RunDriver]],
        spawner: Callable[..., None],
        state_reconciler: Callable[[RunRecord], Awaitable[None]],
    ) -> None:
        self._coord = coordinator
        self._run_store = run_store
        self._orch = orchestrator
        self._factories = dict(factories)
        self._guarded_call = guarded_call
        self._spawner = spawner
        self._state_reconciler = state_reconciler
        self._runs = _Reconciler("run 恢复", key=lambda run: run.run_id)
        self._members = _Reconciler("名册成员对账")

    async def recover_at_boot(self, *, skip: Collection[str] = ()) -> None:
        """boot 恢复入口：无账面零写入；成员对账后逐 run 走恢复管线。"""
        disabled = frozenset(skip)
        if "reconcile_members" not in disabled:
            # 成员对账不触碰账面，先于账面守卫：runs 族表缺失的旧库升级形态
            # 不因此漏掉 reviewer 重建（全新安装时名册为空，零成本 no-op）
            await self._members.reconcile(
                [s.id for s in self._orch.pool.list_sessions()],
                self._reconcile_member,
            )
        if not await self._run_store.has_runs_table():
            # 判定以账面自身为准：纯 bash run 走进程桥不落 session 名册，
            # 名册为空不代表账面为空，不能据名册跳过恢复
            return
        # 含隐式 run：崩溃时账面停在 running 的隐式 run 若被默认过滤排除
        # 在循环外，ghost 成员重启后不再发状态事件，投影永不重算
        runs = await self._run_store.list_runs(include_implicit=True)
        await self._runs.reconcile(runs, functools.partial(self._recover_run, disabled=disabled))

    async def _reconcile_member(self, session_id: str) -> None:
        """名册成员对账：按持久化 profile 重建 reviewer 快照（进程重启后不缺位）。"""
        await self._orch.ensure_reviewer_snapshot(session_id)

    async def _recover_run(self, run: RunRecord, *, disabled: frozenset[str]) -> None:
        """单 run 恢复流程：分类判定 → 无驱动 run 状态重算 → 驱动重建并续跑（recover_run）。"""
        if run.status == RunStatus.PENDING:
            if "classify" not in disabled:
                # start_run 的异常防护已同步回滚，此处兜底进程崩溃：
                # pending 必然无成员，判失败安全
                await self._run_store.finish(
                    run.run_id, RunStatus.FAILED, error="crash_during_start"
                )
            return
        if run.status in TERMINAL_STATUSES:
            return
        if run.kind != RunKind.WORKFLOW:
            # 无驱动 run：按 ghost 名册事实重算状态（隐式投影/容器收尾）；
            # 状态重算就是无驱动 run 的恢复步，随 restore 步名一并跳过
            if "restore" not in disabled:
                await self._state_reconciler(run)
            return
        if "restore" in disabled:
            return
        try:
            await self.recover_run(run, spawn="resume" not in disabled)
        except RuntimeError as reason:
            await self._fail(run, str(reason))

    async def recover_run(self, run: RunRecord, *, spawn: bool = True) -> RunDriver:
        """单 run 的驱动重建——boot 恢复与状态归档恢复共用的唯一实现（"boot 恢复单路径"不破）：
        取最新快照 → 取成员列表 → 工厂 restore → 拉起 run 任务（成员列表随运行时登记）。

        记录为暂停态时拉起的运行时停在暂停轮、只应答控制与驱动操作，不推进节点；
        ``spawn=False`` 只重建驱动实例。无法重建时抛 ``RuntimeError``，落账方式由调用方
        决定（boot 恢复标 failed；恢复服务回滚本次导入并按 ``RestoreIncompatibleError`` 拒绝）。
        """
        factory = self._factories.get(run.format)
        if factory is None:
            raise RuntimeError(f"格式 {run.format} 没有驱动工厂")
        blob = await self._run_store.load_driver_state(run.run_id)
        if blob is None:
            raise RuntimeError("无驱动快照，无法恢复")
        try:
            sessions = await self._coord.list_run_sessions(run.run_id)
            driver = await self._guarded_call(
                run.format, factory.restore, run, blob, list(sessions)
            )
        except Exception as e:
            raise RuntimeError(f"unrecoverable: {e}") from e
        if spawn:
            self._spawner(
                run.run_id,
                run.format,
                driver,
                max_parallel=run.max_parallel,
                session_ids=[m.session_id for m in sessions],
            )
            logger.info("恢复 run %s（status=%s）", run.run_id, run.status)
        return driver

    async def _fail(self, run: RunRecord, reason: str) -> None:
        logger.error("boot 恢复 run %s 失败：%s", run.run_id, reason)
        await self._run_store.finish(run.run_id, RunStatus.FAILED, error=reason)


# SDK 作用域种类 → 内核记录种类
_WORKSPACE_SCOPE_KINDS = {
    WorkspaceScopeKind.MAIN_WRITER: ScopeKind.MAIN_WRITER,
    WorkspaceScopeKind.SUBAGENT: ScopeKind.SUBAGENT,
}


class RunCoordinator:
    """run 平面协调器：run 生命周期、成员编排与决策循环宿主。

    驱动调用（decide/on_control/snapshot/handle_op/projection）全部发生在
    所属 run 的任务内、经有界线程池与超时守护执行；API 协程经通知 FIFO
    与应答通道交互，不直调驱动。
    """

    def __init__(
        self,
        *,
        orchestrator: Orchestrator,
        run_store: RunStore,
        bus: EventBus,
        driver_factories: Mapping[str, RunDriverFactory],
        affiliation: SessionRunAffiliationService,
        decide_timeout_s: float = DECIDE_TIMEOUT_S,
        workspace_drain_hook: BackgroundDrainHook | None = None,
    ) -> None:
        self._orch = orchestrator
        self._run_store = run_store
        self._bus = bus
        # 工作区闸门的可注入后台写进程排空回调（后台写者清单接线前默认无）
        self._workspace_drain_hook = workspace_drain_hook
        # 冻结映射：工厂集在插件装载后不可变（无热重载），重名注册已在
        # 组合根聚合时 raise——boot 期 fail-fast，而非首次 start_run
        self._driver_factories: dict[str, RunDriverFactory] = dict(driver_factories)
        self._affiliation = affiliation
        self._decide_timeout_s = decide_timeout_s
        self._host = RunHost(
            orchestrator,
            run_store,
            affiliation,
            self._notify,
            self.run_data_root,
            bus,
        )
        self._group_control = _GroupControlEngine(self)
        self._admission = _AdmissionGate(self)
        self._terminal = _TerminalSequencer(self, self._host)
        self._recovery = _RecoveryService(
            self,
            run_store,
            orchestrator,
            self._driver_factories,
            self._guarded_factory_call,
            self._spawn,
            self._reconcile_recovered_run_state,
        )
        self._export_service: RunExportService | None = None
        self._export_service_guard = threading.Lock()
        # run 级状态锁：带状态导出全程持有，控制动作期间非阻塞探测（threading.Lock 而非
        # asyncio.Lock 的理由同 run_export._ExportLockSlot：导出在后台线程的独立 loop 里跑）
        self._state_locks: dict[str, threading.Lock] = {}
        self._state_locks_guard = threading.Lock()
        self._runtimes: dict[str, RunRuntime] = {}
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._workspace_trees: dict[str, WorkspaceTreeRuntime] = {}
        # format → decide 线程子池（惰性创建），驱动调用与工厂调用共用
        self._driver_pools = _rc_helpers.DriverCallPools()
        self._run_kinds: dict[str, str] = {}
        # 重载定义串行锁：冻结/换装/入口清单推进为一次原子序列，防并发
        # 重载把对方尚未换装完成的冻结面当陈旧面清走
        self._reload_lock = asyncio.Lock()
        # 恢复全局互斥：五步全程串行（占用检查、journal 清理、物化、记录导入、运行时登记）。
        # asyncio.Lock 而非 threading.Lock：恢复只在主 loop 的请求协程里跑，不像带状态导出
        # 在后台线程的独立事件循环里跑
        self._restore_lock = asyncio.Lock()
        # stop 受理标记：_spawn 同步复查，关闭 mint→spawn 窗口竞态
        # （标记在 _spawn 拒绝拉起或 run 任务退出时清除）
        self._stop_marked: set[str] = set()
        bus.observe(EventType.SESSION_OUTCOME, self._on_session_outcome_event)
        bus.observe(EventType.SESSION_STATE_CHANGED, self._on_session_state_event)

    # ── 生命周期 ────────────────────────────────────────────────

    _user_paused = staticmethod(_rc_helpers.user_paused)
    _idle = staticmethod(_rc_helpers.runtime_idle)
    _drain_notifications = staticmethod(_rc_helpers.drain_notifications)
    _drain_controls = staticmethod(_rc_helpers.drain_controls)
    _settle_op_reply = staticmethod(_rc_helpers.settle_op_reply)
    _drain_rollback_receipts = staticmethod(_rc_helpers.drain_rollback_receipts)

    def runs_data_root(self) -> Path:
        """项目级 run 数据根（各 run 根的父级）。"""
        return (self._orch.default_project_dir / ".workflow-controller" / "runs").resolve()

    def run_data_root(self, run_id: str) -> Path:
        """run 数据根目录（run 根，程序与产物的家）。"""
        return self.runs_data_root() / run_id

    async def start_run(self, config: RunConfig, program_path: Path | str) -> RunRecord:
        """写序：派发校验 → mint(pending) → 冻结程序 → 建驱动 → running → spawn。

        mint 后任一步失败立即 finish(failed)，不留 pending 残行。
        """
        run, fmt, driver = await _rc_helpers.prepare_workflow_run(
            self._run_store, self._driver_factories, self._freeze_program, config, program_path
        )
        self._spawn(run.run_id, fmt, driver, max_parallel=config.max_parallel)
        return await self.get_run(run.run_id)

    async def create_run(
        self, label: str, *, work_dir: str | None = None, max_parallel: int | None = None
    ) -> RunRecord:
        """创建纯容器 run（无驱动，全员终态自动收尾）。"""
        return await self._run_store.create(
            program_ref="",
            fmt="",
            labels={"name": label} if label else {},
            status=RunStatus.RUNNING,
            kind=RunKind.CONTAINER,
            work_dir=work_dir,
            max_parallel=max_parallel,
        )

    async def get_run(self, run_id: str) -> RunRecord:
        """取 run 账面行。"""
        return await self._run_store.get(run_id)

    async def list_runs(
        self, *, include_implicit: bool = False, status: str | None = None
    ) -> list[RunRecord]:
        """run 列表（默认过滤隐式）。"""
        return await self._run_store.list_runs(
            include_implicit=include_implicit,
            status=status,
        )

    async def run_state(self, run_id: str) -> dict[str, Any]:
        """通用面：run 记录 + session 表 + 进程表 + 驱动投影透传。"""
        run = await self._run_store.get(run_id)
        session_infos = await self.list_run_sessions(run_id)
        driver: dict[str, Any] | None = None
        if run.kind == RunKind.WORKFLOW:
            driver = await self._load_run_state_driver_view(run_id)
        return _rc_helpers.build_run_state_payload(
            run,
            session_infos,
            self._host.process_infos(run_id),
            driver,
            self._runtimes.get(run_id),
            self.run_data_root(run_id),
        )

    async def export_run(
        self,
        run_id: str,
        *,
        archive: bool = False,
        progress_cb: Callable[[int, int], None] | None = None,
        archive_name: str | None = None,
        with_state: bool = False,
    ) -> dict[str, Any]:
        """导出 run 为 workflow bundle，产物落 run 根 export/；with_state 多一个 state.tar.gz。"""
        if self._export_service is None:
            # 惰性装配：不导出不触事件库；全局 runtime 只在首次导出解析。
            # 后台导出线程各自持独立事件循环并发首导，须以线程锁守卫
            # check-then-set，防两线程各建实例、同 run 串行锁被绕过。
            with self._export_service_guard:
                if self._export_service is None:
                    self._export_service = _rc_helpers.build_export_service(
                        self._run_store,
                        self._orch.event_router.default_store,
                        self.run_data_root,
                        self._driver_factories.get,
                        self._guarded_factory_call,
                        self._orch.config,
                        WorkspaceArchiveHooks(
                            tree_dir=self._state_tree_dir,
                            archive_wip=self._archive_state_wip,
                            archive_bundle=self._archive_state_bundle,
                            read_seed_file=self._read_state_seed_file,
                        ),
                    )
        # 带状态导出全程持 run 级锁：切片、WIP 提交与 bundle 分属不同时点，期间受理
        # resume/stop 会导出跨时点的混合状态或因作用域工作区被移除而失败。锁经
        # to_thread 阻塞等处理中的控制动作做完；本等待同样不可取消（约束与
        # RunExportService.export_run 处相同）。不带 with_state 的时点快照不持锁。
        state_lock = self._state_lock(run_id) if with_state else None
        if state_lock is not None:
            await asyncio.to_thread(state_lock.acquire)
        try:
            return await self._export_service.export_run(
                run_id,
                archive=archive,
                progress_cb=progress_cb,
                archive_name=archive_name,
                with_state=with_state,
            )
        except RunNotFoundError:
            if state_lock is not None:
                self._drop_state_lock(run_id)  # run 不在账：为它建的锁条目不留下
            raise
        finally:
            if state_lock is not None:
                state_lock.release()

    def _state_lock(self, run_id: str) -> threading.Lock:
        """run 级状态锁（惰性建，后台线程并发首触须以 guard 守护 check-then-set）。"""
        with self._state_locks_guard:
            lock = self._state_locks.get(run_id)
            if lock is None:
                lock = self._state_locks[run_id] = threading.Lock()
            return lock

    def _drop_state_lock(self, run_id: str) -> None:
        """回收 run 级状态锁条目（run 不在账或已删除）。"""
        with self._state_locks_guard:
            self._state_locks.pop(run_id, None)

    @contextlib.contextmanager
    def _quiescent(self, run_id: str) -> Iterator[None]:
        """控制动作的静默守卫：带状态导出持 run 级锁期间同步拒绝，不等待。"""
        lock = self._state_lock(run_id)
        if not lock.acquire(blocking=False):
            raise RunStateExportingError(run_id)
        try:
            yield
        except RunNotFoundError:
            self._drop_state_lock(run_id)  # run 不在账：守卫为它建的锁条目不留下
            raise
        finally:
            lock.release()

    # ── 带状态导出的私有仓动作（唯一执行手：工作区核心只经这里触达）──

    def export_state_refusal_reason(self, run: RunRecord) -> str | None:
        """带状态导出的同步拒绝原因（路由同步门与核心入口共用）：运行中 → ``running``；
        没有私有仓（未开启工作区隔离）→ ``no_workspace``。"""
        return export_state_refusal_reason(
            run, has_workspace=self._state_repository(run) is not None
        )

    def _state_repository(self, run: RunRecord) -> WorkspaceRepository | None:
        """run 的工作区私有仓；无 work_dir 或私有仓不在（未开启工作区隔离）时为 None。"""
        if not run.work_dir:
            return None
        repository = WorkspaceRepository(Path(run.work_dir), run.run_id)
        return repository if repository.repo_dir.is_dir() else None

    def _state_tree_dir(self, run: RunRecord) -> Path | None:
        repository = self._state_repository(run)
        return repository.tree_dir if repository is not None else None

    async def _archive_state_wip(
        self, run: RunRecord, scope_rows: Sequence[Mapping[str, Any]]
    ) -> None:
        """活动 / 待集成的非根作用域逐个打 WIP 提交到 refs/archive/<作用域>/wip（不动作用域分支）。"""
        repository = self._state_repository(run)
        if repository is None:
            return
        for row in scope_rows:
            if row["scope_kind"] == ScopeKind.ROOT or row["state"] not in _STATE_LIVE:
                continue
            path, _, _ = str(row["workspace_ref"] or "").rpartition("|")
            if path:
                await repository.archive_wip(str(row["scope_id"]), Path(path))

    async def _archive_state_bundle(self, run: RunRecord, dest: Path) -> None:
        repository = self._state_repository(run)
        if repository is not None:
            await repository.archive_bundle(dest)

    async def _read_state_seed_file(self, run: RunRecord, relative_path: str) -> bytes | None:
        repository = self._state_repository(run)
        if repository is None:
            return None
        return await repository.read_seed_file(relative_path)

    async def pause_run(self, run_id: str) -> RunRecord:
        """暂停 run（经组控引擎）。"""
        return await self._group_control.pause_run(run_id)

    async def resume_run(self, run_id: str, payload: Mapping[str, Any] | None = None) -> RunRecord:
        """恢复 run（经组控引擎）；payload 随 RESUMED 通知透传给驱动。"""
        with self._quiescent(run_id):
            return await self._group_control.resume_run(run_id, payload)

    async def stop_run(self, run_id: str) -> RunRecord:
        """终态控制：受理即取得终态裁决权，其后的驱动裁决不再落账。"""
        with self._quiescent(run_id):
            return await self._group_control.stop_run(run_id)

    async def steer_run(self, run_id: str, message: str) -> None:
        """注入用户指示（经组控引擎）。"""
        await self._group_control.steer_run(run_id, message)

    async def restart_run(self, run_id: str) -> RunRecord:
        """终态 run 重开续跑：workflow 恢复驱动，container 立即重估收尾。"""
        with self._quiescent(run_id):
            reopened = await self._run_store.reopen(run_id)  # 非终态/implicit 在 store 拒绝
            self._stop_marked.discard(run_id)
            self._run_kinds.pop(run_id, None)
            if reopened.kind == RunKind.WORKFLOW:
                driver = await self._restore_workflow_run(reopened)
                self._spawn(
                    run_id,
                    reopened.format,
                    driver,
                    max_parallel=reopened.max_parallel,
                    session_ids=[
                        m.session_id for m in await self._run_store.list_run_sessions(run_id)
                    ],
                )
                return await self.get_run(run_id)
            await self._close_container_if_idle(run_id)  # 重开即重估：全终态随即收尾
            return await self.get_run(run_id)

    async def reload_run_definition(
        self,
        run_id: str,
        program_path: Path | str | None = None,
        *,
        rollback_operation_id: str | None = None,
    ) -> dict[str, Any]:
        """重读当前工作流定义并换装到现有 run（不新建 run，仅暂停态受理）。

        翻译先行（工厂侧 I/O，坏定义在此失败、run 零改动）、新定义先冻结到
        run 根 program/ 下的独立重载目录再经 reload_definition 驱动 op 在 run
        任务内完成换装（与驱动调用同序）——驱动快照落盘时 yaml_path 指向的
        内容已在位，换装与冻结之间崩溃不会让恢复按旧副本重翻译；换装被拒
        时旧入口零改写，残留重载面由下次成功重载收敛，成功后入口清单指向
        新目录。
        """
        run = await self._run_store.get(run_id)
        rt = self._runtimes.get(run_id)
        reloader, source, driver = _rc_helpers.validate_reload_preconditions(
            run, rt, self._driver_factories.get(run.format), program_path
        )
        try:
            payload = await self._guarded_factory_call(run.format, reloader, run, driver, source)
        except Exception as e:
            # 翻译/校验失败统一包装为可读错误（保留原因）；此时零改动，
            # run 保持原定义原状态
            raise ValueError(f"工作流定义重读失败：{type(e).__name__}: {e}") from e
        async with self._reload_lock:
            entry, marker_value = await asyncio.to_thread(
                self._freeze_reload_program, run_id, source
            )
            payload["yaml_path"] = str(entry)
            payload["agents_dir_base"] = str(source.parent)
            if rollback_operation_id is not None:
                payload["rollback_operation_id"] = rollback_operation_id
            result = await self.request_driver_op(run_id, "reload_definition", payload)
            # 换装失败不删新冻结面：超时等未知结局下迟到成功的快照仍指向它；
            # 陈旧面统一由下次成功重载的清单推进清走
            await asyncio.to_thread(self._promote_reload_entry, run_id, marker_value)
        return result

    async def delete_run(self, run_id: str) -> None:
        """级联删除：停运行面 → 账面单事务 → 物理删 run 根 → 内存驱逐与成员清理通知。

        可安全重试：run 不存在或已删过不报错，重试只补做物理删除；
        work_dir 在 run 根之外，不删。驱逐成员前先给每个成员广播
        session_delete（只通知不落库），触发插件的按 session 清理。
        run_id 不是 12 位十六进制格式或解析后逃出 runs 根时整体拒绝（记录与磁盘都不碰）。
        """
        run_root = self._deletable_run_root(run_id)
        if run_root is None:
            logger.warning("delete_run: refused malformed run_id %r", run_id)
            return
        with self._quiescent(run_id):
            run: RunRecord | None = None
            with contextlib.suppress(RunNotFoundError):
                run = await self._run_store.get(run_id)
            if run is not None:
                await self._halt_run_activities(run)
            # 删除抑制前置于事务：级联提交后仍在收尾的输出采集不得对已删
            # run_id 复活孤儿行
            self._host.forget_run(run_id)
            session_ids = await self._run_store.delete_run(run_id)
            for sid in session_ids or []:
                await self._broadcast_session_delete(sid)
            await asyncio.to_thread(shutil.rmtree, run_root, ignore_errors=True)
            self._run_kinds.pop(run_id, None)
            self._stop_marked.discard(run_id)
            if session_ids is not None:
                for sid in session_ids:
                    self._affiliation.evict(sid)
                    self._orch.discard_deleted_session(sid)
            # 锁条目随 run 回收。置于记录与 run 根删除之后：等在这把锁上的迟到导出
            # 拿到锁时查不到 run 即 404，不会撞上删除半途
            self._drop_state_lock(run_id)

    async def list_run_sessions(self, run_id: str) -> list[RunSessionInfo]:
        """run 名下 session 成员当前事实视图。"""
        rows = await self._run_store.list_run_sessions(run_id)
        rt = self._runtimes.get(run_id)
        return [self._run_session_info(row, rt) for row in rows]

    async def list_run_scopes(self, run_id: str) -> list[dict[str, Any]]:
        """run 的作用域记录查询：树不在内存时按盘上配置重建。

        重建需要 run 仍在运行（有驱动运行时）；未开启工作区隔离、或 run 已
        无运行时（终态）时返回空。
        """
        await self._run_store.get(run_id)
        tree = await self._ensure_workspace_tree_if_running(run_id)
        if tree is None:
            return []
        return [
            _rc_helpers.scope_record_to_dict(record) for record in await tree.manager.list_scopes()
        ]

    async def list_run_checkpoints(
        self, run_id: str, *, scope_id: str | None = None
    ) -> list[dict[str, Any]]:
        """run 的检查点查询（树根限定本 run 的行；可按作用域过滤）。"""
        await self._run_store.get(run_id)
        store = CheckpointStore(self._run_store.db_path, root_scope_id=tree_root_scope_id(run_id))
        try:
            rows = await store.list_for_tree()
        finally:
            store.close()
        if scope_id is not None:
            rows = [row for row in rows if row.scope_id == scope_id]
        return [checkpoint_to_dict(row) for row in rows]

    # ── 成员 session 管理（成员始终为 session）─────────────────────

    async def pause_run_session(self, run_id: str, session_id: str) -> None:
        """成员级暂停：用户档记账 + 驱动通知。"""
        await self._require_run_session(run_id, session_id)
        await self._orch.pause_session(session_id)
        await self._run_store.set_session_paused_by(run_id, session_id, "user")
        self._notify_session_control_applied(run_id, session_id, "pause")

    async def resume_run_session(self, run_id: str, session_id: str) -> None:
        """成员级恢复：清暂停记账 + 驱动通知。"""
        await self._require_run_session(run_id, session_id)
        run = await self._run_store.get(run_id)
        _rc_helpers.validate_member_resume(
            run,
            session_id,
            in_runtimes=run_id in self._runtimes,
            stop_marked=run_id in self._stop_marked,
            is_resumable=self._orch.is_resumable,
        )
        await self._orch.resume_session(session_id)
        await self._run_store.set_session_paused_by(run_id, session_id, None)
        self._notify_session_control_applied(run_id, session_id, "resume")

    # ── 成员级操作（run 平面唯一写者通道）────────────────────────

    async def stop_run_session(self, run_id: str, session_id: str) -> None:
        """成员级停止：驱动通知。"""
        await self._require_run_session(run_id, session_id)
        await self._orch.stop_session(session_id)
        self._notify_session_control_applied(run_id, session_id, "stop")

    async def inject_run_session(self, run_id: str, session_id: str, prompt: str) -> None:
        """成员级定向注入：驱动通知。"""
        await self._require_run_session(run_id, session_id)
        await self._orch.inject_prompt(session_id, prompt)
        self._notify_session_control_applied(run_id, session_id, "inject")

    async def send_run_session(
        self,
        run_id: str,
        session_id: str,
        prompt: str,
        *,
        allow_resume: bool = True,
    ) -> bool:
        """Run 成员的单请求发送；恢复资格沿用成员恢复规则。

        allow_resume=False 时只注入不恢复（前端同目录冲突等仲裁信号），返回
        False 让调用方提示「已入队未恢复」。注入是非幂等步骤，先落账再谈恢复：
        并发 run 暂停/停止落在注入与恢复之间时，恢复被拒返回 False 而非抛 409，
        避免调用方回填输入重试造成同一条消息重复注入。
        """
        await self._require_run_session(run_id, session_id)
        run = await self._run_store.get(run_id)
        # 同步 SQLite 读不上事件循环：经 Orchestrator 缝隙走线程池
        if self._orch.pool.get(session_id) is None and not await asyncio.to_thread(
            self._orch.restore_session_from_store,
            session_id,
        ):
            raise ValueError(f"session not found: {session_id}")
        await self._orch.inject_prompt(session_id, prompt)
        self._notify_session_control_applied(run_id, session_id, "inject")
        if not allow_resume:
            return False
        can_resume = run.kind != RunKind.WORKFLOW or (
            run.status == RunStatus.RUNNING
            and run_id in self._runtimes
            and run_id not in self._stop_marked
        )
        if can_resume and self._orch.is_resumable(session_id):
            try:
                await self.resume_run_session(run_id, session_id)
            except (MemberResumeDeniedError, ValueError, RunNotFoundError, SessionNotInRunError):
                # 注入已完成（非幂等步骤）；恢复阶段的并发竞态失败只入队不抛错，
                # 避免调用方回填输入重试造成同一条消息二次注入。
                logger.warning(
                    "run %s session %s 恢复被拒或竞态失败，仅入队",
                    run_id,
                    session_id,
                    exc_info=True,
                )
                return False
            return True
        return False

    async def driver_projection(
        self, run_id: str, *, timeout_s: float = OP_REPLY_TIMEOUT_S
    ) -> dict[str, Any]:
        """驱动投影：经应答通道以 __projection__ 伪 op 取回。"""
        return await self.request_driver_op(run_id, "__projection__", {}, timeout_s=timeout_s)

    async def request_driver_op(
        self,
        run_id: str,
        op: str,
        args: Mapping[str, Any] | None = None,
        *,
        timeout_s: float = OP_REPLY_TIMEOUT_S,
    ) -> dict[str, Any]:
        """应答通道：请求经 FIFO 在 run 任务内执行，API 协程只等 Future。"""
        await self._run_store.get(run_id)  # 先查账：不在账 404、在账无运行时 503
        with self._quiescent(run_id):  # 持锁到应答：驱动 op 可能改动工作区，导出须等它做完
            rt = self._runtimes.get(run_id)
            if rt is None or rt.poisoned:
                raise RuntimeError(f"run {run_id} 无可用驱动运行时")
            reply: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            self._notify(run_id, OpRequest(op=op, args=dict(args or {}), reply=reply))
            return await asyncio.wait_for(reply, timeout_s)

    async def load_driver_snapshot(self, run_id: str) -> dict[str, Any] | None:
        """最新驱动快照（读盘；配置重读与外部对账用）。"""
        return await self._run_store.load_driver_state(run_id)

    async def recover_at_boot(self, *, skip: Collection[str] = ()) -> None:
        """boot 恢复对账入口（skip 按步名单跳过，启动路径排障用）。"""
        await self._discard_restored_terminal_sessions()
        await self._recovery.recover_at_boot(skip=skip)

    async def recover_run(self, run_id: str, *, spawn: bool = True) -> RunDriver:
        """单个 run 的驱动重建（状态归档恢复的步 5 入口）：与 boot 恢复同一实现。"""
        run = await self._run_store.get(run_id)
        return await self._recovery.recover_run(run, spawn=spawn)

    def _restore_workspace(self, root_dir: Path, tree_id: str) -> RestoreWorkspace:
        """状态恢复的私有仓动作面：工作区核心只经这里触达，恢复模块本身不 import 它。"""
        return WorkspaceRepository(root_dir, tree_id)

    async def restore_run(
        self, source_dir: Path, *, work_dir: str | None = None, reset: bool = False
    ) -> RestoreResult:
        """把状态归档（运行包目录或 state.tar.gz）恢复为暂停态的新 run（设计稿 §8.3 五步）。

        全局互斥：并发的恢复请求在这里串行，同一归档的第二个请求等第一个完成后才做占用检查，
        落到既有的 409（同目录 → 工作目录已被活动 run 占用；另一目录 → 成员会话已存在于本库），
        而不是两个请求同时通过检查、交错检出根目录与重写 status.json 后以底层冲突失败；
        journal「run 已不在记录库即死尝试」的清理也不再与处理中的恢复赛跑。
        """
        service = RunRestoreService(
            run_store=self._run_store,
            run_root_fn=self.run_data_root,
            coordinator=self,
            factory_lookup=self._driver_factories.get,
            guarded_call=self._guarded_factory_call,
            workspace_for=self._restore_workspace,
            workspace_error=WorkspaceRepositoryError,
        )
        async with self._restore_lock:
            return await service.restore(source_dir, work_dir=work_dir, reset=reset)

    # ── 驱动通道 ────────────────────────────────────────────────

    async def shutdown(self) -> None:
        """关停步骤位：各 run 并发收尾（单 run 有界，多 run 不串行累加）；记录保持非终态。"""
        await _rc_helpers.shutdown_run_runtimes(list(self._runtimes.items()), self._shutdown_run)
        self._driver_pools.shutdown()

    # ── 组件服务面（模块内组件类经此访问协调器状态与成员原语）──

    def get_runtime(self, run_id: str) -> RunRuntime | None:
        """run 运行时查询（None = 未拉起）。"""
        return self._runtimes.get(run_id)

    def get_run_task(self, run_id: str) -> asyncio.Task[None] | None:
        """run 任务查询（None = 无在途任务）。"""
        return self._tasks.get(run_id)

    def mark_stop_accepted(self, run_id: str) -> None:
        """置 stop 受理标记（_spawn 同步复查，关闭 mint→spawn 窗口竞态）。"""
        self._stop_marked.add(run_id)

    def notify_run(self, run_id: str, notification: RunNotification) -> None:
        """通知入队并唤醒对应 run 任务。"""
        self._notify(run_id, notification)

    def session_is_resumable(self, session_id: str) -> bool:
        """成员是否可恢复。"""
        return self._orch.is_resumable(session_id)

    def session_is_pausable(self, session_id: str) -> bool:
        """成员是否可挂起。"""
        return self._orch.is_pausable(session_id)

    def session_is_terminal(self, session_id: str) -> bool:
        """成员是否已终态。"""
        return self._orch.is_terminal(session_id)

    def get_session_facts(self, session_id: str) -> SessionFacts | None:
        """成员运行事实（不在池返回 None）。"""
        return self._orch.get_session_facts(session_id)

    async def resume_session(self, session_id: str) -> None:
        """恢复成员 session。"""
        await self._orch.resume_session(session_id)

    async def pause_session(self, session_id: str) -> None:
        """挂起成员 session。"""
        await self._orch.pause_session(session_id)

    async def stop_session(self, session_id: str) -> None:
        """停止成员 session。"""
        await self._orch.stop_session(session_id)

    async def inject_session_prompt(self, session_id: str, prompt: str) -> None:
        """向成员 session 注入 prompt。"""
        await self._orch.inject_prompt(session_id, prompt)

    async def kill_run_processes(self, run_id: str) -> None:
        """杀 run 键全部进程。"""
        await self._host.kill_processes(run_id)

    async def drain_run_process_spawns(self, run_id: str, timeout_s: float) -> None:
        """排空 run 键在途进程派生。"""
        await self._host.drain_process_spawns(run_id, timeout_s)

    async def drain_run_session_births(self, run_id: str, timeout_s: float) -> None:
        """排空 run 键在途成员出生。"""
        await self._host.drain_session_births(run_id, timeout_s)

    async def emit_run_event(
        self, run_id: str, event_type: str, data: Mapping[str, Any], *, context: str | None = None
    ) -> None:
        """发射 run 级事件。"""
        await self._host.emit_run_event(run_id, event_type, data, context=context)

    async def list_run_session_rows(self, run_id: str) -> list[SessionRunAffiliationRecord]:
        """run 成员归属行（含 paused_by 归属原样）。"""
        return await self._run_store.list_run_sessions(run_id)

    async def list_run_session_ids(self, run_id: str) -> list[str]:
        """run 成员 session id 清单。"""
        return await self._run_store.list_session_ids(run_id)

    async def set_session_paused_by(
        self, run_id: str, session_id: str, paused_by: str | None
    ) -> None:
        """记/清成员组暂停归属（paused_by：'run'/'user'/None）。"""
        await self._run_store.set_session_paused_by(run_id, session_id, paused_by)

    async def apply_pause_state(
        self, run_id: str, rt: RunRuntime | None, status: str, pause_reason: str | None
    ) -> None:
        """档位落账 + 派生缓存同步。"""
        await self._apply_pause_state(run_id, rt, status, pause_reason)

    async def finish_run(self, run_id: str, finish_status: str) -> RunRecord:
        """run 落终态并返回记录行。"""
        return (await self._run_store.finish(run_id, finish_status)).record

    async def sequence_run_terminal(
        self, run_id: str, *, finish_status: str | None, drain_timeout: float
    ) -> RunRecord | None:
        """终态收尾序列（None = 保持非终态）。"""
        return await self._terminal.sequence(
            run_id, finish_status=finish_status, drain_timeout=drain_timeout
        )

    async def _load_run_state_driver_view(self, run_id: str) -> dict[str, Any] | None:
        """workflow run 的驱动投影：应答不可用时逐级降级读盘。"""
        driver: dict[str, Any] | None = None
        if run_id in self._runtimes:
            with contextlib.suppress(Exception):
                driver = await self.driver_projection(run_id, timeout_s=STATE_PROJECTION_TIMEOUT_S)
        # 投影应答不可用（任务忙超时 / runtime 已退出）降级：优先终态收尾
        # 落盘的最终投影（消费面要的投影形状）；未落盘（忙时窗 / 收尾投影
        # 软失败 / v4 前旧 run）回落盘上最新快照，快照亦缺保持 None
        if driver is None:
            with contextlib.suppress(Exception):
                driver = await self._run_store.load_driver_projection(run_id)
        if driver is None:
            with contextlib.suppress(Exception):
                driver = await self._run_store.load_driver_state(run_id)
        return driver

    def _deletable_run_root(self, run_id: str) -> Path | None:
        """物理删除目标：run_id 须为 12 位十六进制格式且解析后仍是 runs 根的严格子路径，否则 None。"""
        return _rc_helpers.deletable_run_root(
            self.runs_data_root(), self.run_data_root(run_id), run_id
        )

    def _freeze_program(self, run_id: str, program: Path) -> Path:
        """程序冻结进 run 根 program/：run 的执行不随外部文件漂移。

        拷贝范围是程序目录全树（多文件程序：SKILL.md、prompt_file 伴生文件）
        加组件面（manifest 程序走 vendor 记录、其余走 layr.yaml 扫描面，见
        _rc_helpers._freeze_vendor_face / _freeze_scan_face）；入口文件名记 .workflow-controller-entry。
        """
        return _rc_helpers.freeze_program(self.run_data_root(run_id), program)

    def _freeze_reload_program(self, run_id: str, program: Path) -> tuple[Path, str]:
        """重载定义冻结到 program/ 下唯一新目录：旧入口与伴生树零改写。

        返回（入口路径, 清单相对值）；换装 op 发出前新内容已落盘，驱动
        快照指向的入口不随后续崩溃漂移回旧定义。
        """
        return _rc_helpers.freeze_reload_program(self.run_data_root(run_id), program)

    def _promote_reload_entry(self, run_id: str, marker_value: str) -> None:
        """换装成功后的冻结面收尾：入口清单指向新入口并清走陈旧重载面。"""
        _rc_helpers.promote_reload_entry(self.run_data_root(run_id), marker_value)

    # ── 恢复与关停 ──────────────────────────────────────────────

    async def _restore_workflow_run(self, run: RunRecord) -> RunDriver:
        """终态重开的驱动重建：优先快照 restore，缺快照回退冻结程序 re-create。"""
        return await _rc_helpers.restore_workflow_driver(
            run,
            run_store=self._run_store,
            driver_factories=self._driver_factories,
            list_sessions=self.list_run_sessions,
            guarded_call=self._guarded_factory_call,
            frozen_program_fn=self._frozen_program,
        )

    def _frozen_program(self, run_id: str) -> Path:
        """run 根冻结程序入口（.workflow-controller-entry 记录的入口文件名——目录内排序
        取首文件会错选 README.md / SKILL.md 这类伴生文件）。
        """
        return _rc_helpers.resolve_frozen_program(self.run_data_root(run_id), run_id)

    async def _guarded_factory_call(self, fmt: str, fn: Any, *args: Any) -> Any:
        """工厂调用相同有界线程池 + 超时守护（与驱动调用一致）。"""
        loop = asyncio.get_running_loop()
        return await asyncio.wait_for(
            loop.run_in_executor(self._driver_pools.pool(fmt), functools.partial(fn, *args)),
            timeout=self._decide_timeout_s,
        )

    async def _broadcast_session_delete(self, session_id: str) -> None:
        """成员的 session_delete 清理通知：只分发、不落库——成员事件行已随删除事务清零。"""
        await self._bus.emit_ephemeral(_rc_helpers.build_session_delete_event(session_id))

    async def _halt_run_activities(self, run: RunRecord) -> None:
        """删除前的运行面停机：已停的跳过，失败不阻断——记录以删除事务为准。"""
        if run.kind == RunKind.WORKFLOW and run.run_id in self._runtimes:
            with contextlib.suppress(Exception):
                await self._group_control.stop_run(run.run_id)
            return
        with contextlib.suppress(Exception):
            await self._terminal.sequence(
                run.run_id, finish_status=None, drain_timeout=STOP_DRAIN_TIMEOUT_S
            )

    def _run_session_info(self, row: Any, rt: RunRuntime | None) -> RunSessionInfo:
        """记录归属行叠池内实时态，组装 world/API 共用的 RunSessionInfo。"""
        return _rc_helpers.build_run_session_info(
            row, self._orch.get_session_facts(row.session_id), rt
        )

    async def _require_run_session(self, run_id: str, session_id: str) -> None:
        """成员操作前置：run 在账且 session 隶属该 run（单行定向查询）。"""
        await self._run_store.get(run_id)
        if not await self._run_store.session_in_run(run_id, session_id):
            raise SessionNotInRunError(f"session {session_id} 不隶属 run {run_id}")

    # ── 决策循环 ────────────────────────────────────────────────

    def _notify_session_control_applied(self, run_id: str, session_id: str, operation: str) -> None:
        """成员操作回执：仅进在册 run 任务的 FIFO。"""
        if run_id in self._runtimes:
            self._notify(run_id, SessionControlApplied(session_id=session_id, operation=operation))

    async def _discard_restored_terminal_sessions(self) -> None:
        """按驱动工厂的内存保留策略清理已恢复的终态成员。"""
        if not await self._run_store.has_runs_table():
            return
        for run in await self._run_store.list_runs():
            factory = self._driver_factories.get(run.format)
            if not getattr(factory, "discard_terminal_sessions_at_boot", False):
                continue
            for member in await self._run_store.list_run_sessions(run.run_id):
                self._orch.discard_terminal_session(member.session_id)

    async def _reconcile_recovered_run_state(self, run: RunRecord) -> None:
        """boot 后无驱动 run 的状态重算：隐式投影随 ghost 事实、容器全员终态即收尾。"""
        if run.kind == RunKind.IMPLICIT:
            await self._project_implicit(run.run_id)
        elif run.kind == RunKind.CONTAINER:
            await self._close_container_if_idle(run.run_id, ghost_recalc=True)

    async def _shutdown_run(self, run_id: str, rt: RunRuntime) -> None:
        """单 run 关停收尾：投递 stopped、排空窗（超时走代办快照）后走终态序列。"""
        task = self._tasks.get(run_id)
        if task is not None and not task.done():
            self._notify(run_id, ControlNotification(kind=ControlKind.STOPPED))
            try:
                await asyncio.wait_for(asyncio.shield(task), STOP_DRAIN_TIMEOUT_S)
            except TimeoutError:
                await self._surrogate_snapshot(run_id, rt, task)
            except asyncio.CancelledError:
                if not task.cancelled():
                    raise  # 被取消的是关停自身：保住外层取消语义
                # run 任务被并发路径取消（stop_run 超时兜底 / delete_run 链）：
                # 按意外退场处理，终态序列照常执行，不向外抛出打断关停序
                logger.warning("run %s 任务在关停排空窗内被并发取消", run_id)
            except Exception:
                logger.exception("run %s 关停排空异常", run_id)
        await self._terminal.sequence(
            run_id, finish_status=None, drain_timeout=STOP_DRAIN_TIMEOUT_S
        )
        for waiter in list(rt.await_tasks):
            waiter.cancel()

    async def _surrogate_snapshot(
        self, run_id: str, rt: RunRuntime, task: asyncio.Task[None]
    ) -> None:
        """排空超时后的代办快照（run 任务未自行退出，由关停方代为落盘）：
        「驱动调用全在 run 任务内」的唯一显式例外。

        cancel 杀不死执行中的驱动线程——线程退出（而非任务退出）才算拿到
        单写者：依次有界等待任务与在途驱动线程退出，任一等不到即放弃快照
        （撕裂内存落盘成唯一恢复源，不如无快照——boot 恢复落确定性 failed，
        留痕可查）；快照超时/落盘失败同样留痕放弃。
        """
        await _rc_helpers.run_surrogate_snapshot(
            run_id,
            rt,
            task,
            cancel_exit_timeout_s=TASK_CANCEL_EXIT_TIMEOUT_S,
            thread_drain_s=SURROGATE_THREAD_DRAIN_S,
            snapshot_timeout_s=SURROGATE_SNAPSHOT_TIMEOUT_S,
            call_driver_soft=self._call_driver_soft,
            persist_driver_state=self._host.persist_driver_state,
        )

    def _spawn(
        self,
        run_id: str,
        fmt: str,
        driver: RunDriver,
        *,
        max_parallel: int | None = None,
        session_ids: Iterable[str] = (),
    ) -> None:
        """run 任务唯一 spawn 口；全部驱动调用发生在此任务内。

        session_ids 为账面 session 种子（重开/恢复的运行时据此对账容量与 AMT）。
        """
        if run_id in self._stop_marked:
            self._stop_marked.discard(run_id)
            # stop 已在 mint→spawn 窗口内受理收口：不再拉起（账面已终态）
            return
        rt = RunRuntime(
            run_id=run_id,
            format=fmt,
            driver=driver,
            max_parallel=max_parallel,
        )
        _rc_helpers.bind_driver_checkpoint(driver, rt, self._commit_checkpoint)
        rt.session_ids = set(session_ids)
        self._runtimes[run_id] = rt
        task = asyncio.create_task(self._run_loop(rt), name=f"run:{run_id}")
        self._tasks[run_id] = task
        task.add_done_callback(functools.partial(self._on_run_task_done, run_id))

    async def _commit_checkpoint(
        self,
        rt: RunRuntime,
        action: PersistDriverState,
    ) -> None:
        async with rt.checkpoint_lock:
            if rt.poisoned or self._runtimes.get(rt.run_id) is not rt:
                return  # 已弃用的驱动线程不得覆写新运行时或终态快照
            await self._run_store.save_driver_state(rt.run_id, action.blob)

    def _on_run_task_done(self, run_id: str, task: asyncio.Task[None]) -> None:
        """run 任务退出回调：清运行时/任务注册表与 stale 停止标记，异常留痕。"""
        if self._tasks.get(run_id) is task:
            self._tasks.pop(run_id, None)
            # 旧任务迟到回调不得清掉同一 run 新任务的停止受理标记。
            self._stop_marked.discard(run_id)
        tree = self._workspace_trees.pop(run_id, None)
        if tree is not None:
            tree.close()  # 释放记录连接（磁盘产物留给 GC）
        if not task.cancelled() and task.exception() is not None:
            logger.error("run %s 任务异常结束", run_id, exc_info=task.exception())

    def _notify(self, run_id: str, notification: RunNotification) -> None:
        """通知入队并唤醒对应 run 任务。"""
        rt = self._runtimes.get(run_id)
        if rt is None:
            return
        _rc_helpers.apply_session_activated(rt, notification)
        rt.notifications.append(notification)
        rt.wake.set()

    async def _on_session_outcome_event(self, event: Any) -> None:
        """终态事件路由：按归属进通知 FIFO，再做 run 态核对。"""
        aff = self._affiliation.resolve(event.session_id)
        if aff is not None and aff.run_id in self._runtimes:
            try:
                outcome = SessionOutcome(**event.data)
            except TypeError:
                outcome = None
            if outcome is not None:
                self._notify(aff.run_id, SessionOutcomeNotification(outcome=outcome))
        await self._reconcile_session_run(aff)

    async def _on_session_state_event(self, event: Any) -> None:
        """状态事件观察：implicit 投影与 container 收尾对账入口。"""
        await self._reconcile_session_run(self._affiliation.resolve(event.session_id))

    async def _reconcile_session_run(self, aff: SessionRunAffiliation | None) -> None:
        """run 态对账：implicit 重算投影（唯一写者）、container 评估全员终态收尾。"""
        if aff is None:
            return
        kind = await self._run_kind(aff.run_id)
        if kind == RunKind.IMPLICIT:
            await self._project_implicit(aff.run_id)
        elif kind == RunKind.CONTAINER:
            await self._close_container_if_idle(aff.run_id)

    async def _run_kind(self, run_id: str) -> str:
        """run 类别懒缓存（kind 不可变；避免逐事件读账面）。"""
        kind = self._run_kinds.get(run_id)
        if kind is None:
            kind = (await self._run_store.get(run_id)).kind
            self._run_kinds[run_id] = kind
        return kind

    async def _project_implicit(self, run_id: str) -> None:
        """implicit 投影唯一写点：任一成员运行→running，否则 paused(projection)；有变才写。"""
        any_running = False
        for row in await self._run_store.list_run_sessions(run_id):
            facts = self._orch.get_session_facts(row.session_id)
            if facts is not None and facts.state == "running":
                any_running = True
                break
        status, reason = implicit_projection_status(any_running)
        run = await self._run_store.get(run_id)
        if run.status == status and run.pause_reason == reason:
            return
        with contextlib.suppress(Exception):
            await self._run_store.update_pause_state(run_id, status, reason)

    async def _close_container_if_idle(self, run_id: str, *, ghost_recalc: bool = False) -> None:
        """container 收尾规则：全员终态即 finish(completed)（与决策循环共用 Orchestrator 终态谓词）。

        ghost_recalc 是 boot 重算形态：恢复成员无活 runtime，改用 ghost 谓词
        （陈旧 loop_status=yes 不代表成员仍在跑，与隐式投影的 state 判据一致）。
        """
        run = await self._run_store.get(run_id)
        if run.kind != RunKind.CONTAINER or run.status in TERMINAL_STATUSES:
            return
        session_ids = await self._run_store.list_session_ids(run_id)
        final = self._ghost_final if ghost_recalc else self._orch.is_terminal
        # 重启窗内的终态是瞬态（session 平面直通重启的 stop→重激活之间），不计收口
        if all(final(sid) and not self._orch.is_restarting(sid) for sid in session_ids):
            with contextlib.suppress(Exception):
                await self._run_store.finish(run_id, RunStatus.COMPLETED)

    def _ghost_final(self, sid: str) -> bool:
        """boot 重算的成员终态谓词：ghost 无活运行时，非 running 且非用户暂停即计终态。"""
        return _rc_helpers.is_ghost_final(self._orch.get_session_facts(sid))

    async def _apply_pause_state(
        self,
        run_id: str,
        rt: RunRuntime | None,
        status: str,
        pause_reason: str | None,
    ) -> None:
        """档位落账 + 派生缓存同步（缓存先置使冻结即时生效，账面写失败回滚）。"""
        await _rc_helpers.apply_pause_state_transition(
            self._run_store, run_id, rt, status, pause_reason
        )

    def _all_sessions_terminal(self, rt: RunRuntime) -> bool:
        """全员终态谓词：无在途/挂起且成员全终态；首轮后零成员（真空为真）防挂死。"""
        # 首轮 decide 前不注入（驱动还没派发机会）；其后零成员（全员出生
        # 失败，失败回执不进 session_ids）同属全员终态，防 run 无 wake 源挂死
        has_in_flight_or_deferred = bool(rt.in_flight) or bool(rt.deferred)
        no_members_before_first_round = not rt.session_ids and rt.rounds < 1
        if has_in_flight_or_deferred or no_members_before_first_round:
            return False
        return all(self._orch.is_terminal(sid) for sid in rt.session_ids)

    def _should_defer(self, rt: RunRuntime, action: RunAction, *, terminal: bool) -> bool:
        """派发点冻结与准入门：终态轮冻 Start 类；暂停窗冻 Start 类与进程；容量不足挂起。"""
        if isinstance(action, START_LIKE_ACTIONS):
            return terminal or self._user_paused(rt) or not self._admission.admit(rt, action)
        if isinstance(action, StartProcess):
            return self._user_paused(rt) and not terminal
        return False

    async def _run_loop(self, rt: RunRuntime) -> None:
        """决策循环体：事件驱动唤醒，无轮询；退出与等待不交叠。"""
        state = LoopState.BOOTING
        first = True  # 首轮无通知也 decide（驱动先拿到初始 world）
        carried: list[ControlNotification] = []  # 暂停分支已消费的终态控制，携带入主路径收尾
        try:
            # rt 缺席窗口（mint→spawn / 重开 restore→spawn）受理的组控只落账面：拉起即回灌；
            # 期间组控直写已同步过（pause_synced），回灌让位不覆盖
            await self._resync_pause_from_ledger(rt)
            while state is not LoopState.EXITED and not rt.poisoned:
                # 失败收尾已落账（含异常被吞的路径），不再推进
                state, first, carried, finished = await self._step_run_loop(
                    rt, state, first, carried
                )
                if finished:
                    return
        except _DriverError:
            pass  # 账面已收口
        except Exception as e:
            logger.exception("run %s 决策循环异常退出", rt.run_id)
            await self._fail_run(rt, "run_loop_error", f"{type(e).__name__}: {e}")
        finally:
            await self._detach_runtime(rt)

    async def _step_run_loop(
        self,
        rt: RunRuntime,
        state: LoopState,
        first: bool,
        carried: list[ControlNotification],
    ) -> tuple[LoopState, bool, list[ControlNotification], bool]:
        """推进决策循环单步：处理暂停轮或常规决策轮，返回 (新状态, first, carried, 是否退出)。"""
        terminal_pending = _rc_helpers.has_terminal_control(carried, rt.notifications)
        prev_state = state
        state = next_loop_state(
            state,
            is_user_paused=self._user_paused(rt),
            terminal=terminal_pending,
        )
        if state is LoopState.PAUSED:
            if prev_state is not LoopState.PAUSED:
                # 进入暂停态：崩溃前登记的回滚链（恢复已退回登记态）
                # 与暂停前未完成的链都由首个暂停轮的维护 decide 推进
                rt.rollback_maintenance_due = True
            # 暂停期排空控制通知与应答请求；成员事件滞留 FIFO，恢复后一并
            # 进 decide。应答通道不属 decide 冻结面——投影等只读请求被一并
            # 冻结会把 /state 饿到超时，降级读到快照形状而非投影形状
            return state, first, await self._run_paused_round(rt), False
        notes, ctrls, op_changed = await self._drain_round_notifications(rt)
        terminal = await self._settle_round_terminality(rt, carried, ctrls)
        if not notes and not rt.amt_injected and self._all_sessions_terminal(rt):
            rt.amt_injected = True
            notes = [AllSessionsTerminal()]
        # 改变了驱动状态的操作（如登记回滚）算本轮活动，不等无关事件即跑 decide
        has_round_activity = bool(notes or ctrls or terminal or op_changed)
        ran_decide = has_round_activity or first
        # decide 轮与首轮合并判定：FinishRun 落账即整循环退出（finally 清注册表）
        if ran_decide and await self._run_decide_round(rt, notes, terminal):
            return state, first, [], True
        if ran_decide:
            first = False
        if terminal:
            return await self._finish_terminal_round(rt), first, [], False
        if self._idle(rt) and not rt.stopping:
            # 挂起前落快照；全员终态且未注入时不挂起、回顶注入防挂起通知
            await self._wait_idle_round(rt)
        return state, first, [], False

    async def _detach_runtime(self, rt: RunRuntime) -> None:
        """run 任务退出时在检查点锁内摘除运行时登记。"""
        async with rt.checkpoint_lock:
            if self._runtimes.get(rt.run_id) is rt:
                self._runtimes.pop(rt.run_id, None)

    async def _resync_pause_from_ledger(self, rt: RunRuntime) -> None:
        """拉起时按存储的暂停记录恢复状态（组控已同步过则让位不覆盖）。

        恢复到暂停档时驱动已由工厂按持久化状态恢复暂停语境，维护 decide 可直接运行。
        """
        ledger = await self._run_store.get(rt.run_id)
        if not rt.pause_synced:
            rt.paused = ledger.status == RunStatus.PAUSED
            rt.pause_reason = ledger.pause_reason
            rt.pause_acknowledged = rt.paused

    async def _finish_terminal_round(self, rt: RunRuntime) -> LoopState:
        """终态收尾轮：最终快照/投影落盘后交 DRAINING（迁移表送 EXITED）。"""
        await self._persist_snapshot(rt)
        await self._persist_final_projection(rt)
        rt.stopping = True
        return LoopState.DRAINING

    async def _run_paused_round(self, rt: RunRuntime) -> list[ControlNotification]:
        """暂停轮：排空控制/应答、维护 decide、落快照；返回待携带入主路径收尾的终态控制。

        维护 decide 让节点回滚链在暂停期推进（登记态发动作、回执落账），
        Run 保持暂停直到外部 resume。触发源有三：应答通道里有操作改变了
        驱动状态（如登记回滚）、回滚链回执到达、进入暂停态（含重启恢复到
        暂停态时崩溃前登记的链）。只在驱动已确认暂停语境后运行（置档与
        PAUSED 控制送达之间有窗口，未确认时驱动会按运行态调度）；维护期
        间被 resume 则不再跑，交给主路径的完整 decide。
        """
        ctrls, ops = self._drain_controls(rt)
        await _rc_helpers.apply_paused_controls(rt, ctrls, self._call_control)
        changed = await self._serve_ops(rt, ops)
        due = rt.rollback_maintenance_due or changed
        if not due:
            due = any(isinstance(n, _rc_helpers.ROLLBACK_RECEIPTS) for n in rt.notifications)
        rt.rollback_maintenance_due = due
        if due and rt.pause_acknowledged and self._user_paused(rt):
            rt.rollback_maintenance_due = False
            await self._run_paused_maintenance(rt, self._drain_rollback_receipts(rt))
        await self._persist_snapshot(rt)
        carried = [c for c in ctrls if c.is_terminal()]
        if not carried:
            await rt.wake.wait()
            rt.wake.clear()
        return carried

    async def _run_paused_maintenance(
        self, rt: RunRuntime, receipts: list[RunNotification]
    ) -> None:
        """暂停轮的维护 decide：回滚链动作与事件直接派发，其余动作挂起到 resume。"""
        actions = await self._decide(rt, receipts)
        for act in actions:
            if isinstance(act, _rc_helpers.PAUSED_ROUND_ACTIONS):
                await self._dispatch(rt, act)
            else:
                self._admission.defer(rt, act)

    async def _drain_round_notifications(
        self, rt: RunRuntime
    ) -> tuple[list[RunNotification], list[ControlNotification], bool]:
        """排空通知 FIFO：控制类即时处理、应答类服务，返回成员事件、控制通知及驱动状态是否变更。"""
        notes, ctrls, ops = _rc_helpers.split_round_notifications(self._drain_notifications(rt))
        for c in ctrls:
            await self._call_control(rt, c)
        op_changed = await self._serve_ops(rt, ops)
        return notes, ctrls, op_changed

    async def _settle_round_terminality(
        self,
        rt: RunRuntime,
        carried: list[ControlNotification],
        ctrls: list[ControlNotification],
    ) -> list[ControlNotification]:
        """受理终态控制（冻结挂起出生）或按容量补放挂起动作；返回本轮终态控制。"""
        terminal = carried + [c for c in ctrls if c.is_terminal()]
        if terminal:
            rt.terminal_accepted = True
            rt.deferred.clear()  # 终态收尾轮冻结在途出生（旧挂起不再派发）
            rt.deferred_starts = 0
        elif not self._user_paused(rt):
            # 容量已释放则按序补放挂起动作（冻结窗/终态轮不泵）
            for act in self._admission.pump(rt):
                await self._dispatch(rt, act)
        return terminal

    async def _run_decide_round(
        self, rt: RunRuntime, notes: list[RunNotification], terminal: list[ControlNotification]
    ) -> bool:
        """有活动轮（或首轮）的 decide 与动作派发；返回 True 表示 FinishRun 已落账退出。"""
        actions = await self._decide(rt, notes)
        for act in actions:
            if self._should_defer(rt, act, terminal=bool(terminal)):
                self._admission.defer(rt, act)
                continue
            self._admission.charge(rt, act)
            if isinstance(act, FinishRun):
                await self._apply_driver_finish(rt, act)
                return True
            await self._dispatch(rt, act)
        return False

    async def _wait_idle_round(self, rt: RunRuntime) -> bool:
        """空闲挂起前落快照；全员终态且未注入时回顶注入（返回 True 表示回顶）。"""
        await self._persist_snapshot(rt)
        if not rt.amt_injected and self._all_sessions_terminal(rt):
            return True
        await rt.wake.wait()
        rt.wake.clear()
        return False

    async def _decide(self, rt: RunRuntime, notes: list[RunNotification]) -> list[RunAction]:
        """一轮决策：先组装 world 快照，再调驱动 decide。"""
        rt.rounds += 1
        world = await self._world(rt)
        return cast("list[RunAction]", await self._call_driver(rt, "decide", world, notes))

    async def _world(self, rt: RunRuntime) -> RunWorld:
        """每轮 decide 前即时组装的输入快照，不缓存陈值。"""
        run = await self._run_store.get(rt.run_id)
        rows = await self._run_store.list_run_sessions(rt.run_id)
        return RunWorld(
            run=run,
            sessions=tuple(self._run_session_info(row, rt) for row in rows),
            processes=tuple(self._host.process_infos(rt.run_id)),
            in_flight=rt.in_flight,
        )

    async def _call_control(self, rt: RunRuntime, control: ControlNotification) -> None:
        """控制通知转驱动 on_control（同款守护）；即时动作只放行事件类。"""
        result = await self._call_driver(rt, "on_control", control)
        for act in result or ():
            if isinstance(act, (*START_LIKE_ACTIONS, StartProcess)):
                continue  # 出生类不在控制反应里派发（冻结窗语义由派发点把关）
            await self._dispatch(rt, act)

    async def _serve_ops(self, rt: RunRuntime, ops: list[OpRequest]) -> bool:
        """消费 OpRequest：run 任务内调驱动方法并回填 Future（异常转应答错误）。"""
        return await _rc_helpers.serve_driver_ops(rt, ops, self._execute_op)

    async def _execute_op(self, rt: RunRuntime, op: OpRequest) -> tuple[Any, bool]:
        """单个操作的执行体：projection / world op / 普通 op 三分支。"""
        return await _rc_helpers.execute_driver_op(
            rt,
            op,
            call_driver_soft=self._call_driver_soft,
            world=self._world,
            persist_snapshot=self._persist_snapshot,
            dispatch_op_events=self._dispatch_op_events,
        )

    async def _dispatch_op_events(self, rt: RunRuntime, events: list[RunAction]) -> None:
        """应答通道只派发事件与定时器回收，不借读路径出生成员。"""
        for act in events:
            if isinstance(act, (EmitEvent, CancelTimer)):
                await self._dispatch(rt, act)

    async def _call_driver_soft(self, rt: RunRuntime, method: str, *args: Any) -> Any:
        """有界线程池调用但不因异常收尾 run（操作通道专用，见 _serve_ops）。"""
        fn = getattr(rt.driver, method)
        return await asyncio.wait_for(
            asyncio.wrap_future(self._submit_driver_call(rt, fn, *args)),
            timeout=_OP_DRIVER_WAIT_S,
        )

    async def _dispatch(self, rt: RunRuntime, action: RunAction) -> None:
        """动作 → 执行面；Start 类派发即返回，回执经通知回投。"""
        if await self._dispatch_session_action(rt, action):
            return
        if await self._dispatch_process_action(rt, action):
            return
        if await self._dispatch_workspace_action(rt, action):
            return
        raise NotImplementedError(f"动作 {type(action).__name__} 的执行面尚未落地")

    async def _dispatch_session_action(self, rt: RunRuntime, action: RunAction) -> bool:
        """成员类动作派发；返回 False 表示 action 不属本组。"""
        return await _rc_helpers.dispatch_session_action(
            self._host,
            self._orch,
            self._notify,
            rt,
            action,
        )

    async def _dispatch_process_action(self, rt: RunRuntime, action: RunAction) -> bool:
        """进程/定时器/事件/持久化类动作派发；返回 False 表示 action 不属本组。"""
        return await _rc_helpers.dispatch_process_action(
            self._host,
            self._group_control.driver_pause_run,
            self._artifact_base_dir,
            rt,
            action,
        )

    async def _dispatch_workspace_action(self, rt: RunRuntime, action: RunAction) -> bool:
        """工作区类动作派发：经每 run 工作区树执行，结果以通知回投。"""
        if isinstance(action, PrepareScopeWorkspace):
            await self._execute_workspace_prepare(rt, action)
            return True
        if isinstance(action, CommitScopeTerminal):
            await self._execute_workspace_terminal(rt, action)
            return True
        if isinstance(action, IntegrateScope):
            await self._execute_workspace_integrate(rt, action)
            return True
        if isinstance(action, AbandonScope):
            await self._execute_workspace_abandon(rt, action)
            return True
        if isinstance(action, RetractIntegrationLine):
            await self._execute_integration_retract(rt, action)
            return True
        # 恢复落账确认：协调器侧无文件态动作，紧随的建区回执即确认
        return isinstance(action, RestoreCommitted)

    async def _ensure_workspace_tree(
        self, rt: RunRuntime, config: WorkspaceTreeConfig | None = None
    ) -> WorkspaceTreeRuntime | None:
        """取本 run 的工作区树；缺失时按持久化配置（或建区携带的配置）重建。

        建区动作携带完整配置，可全新初始化；私有仓已存在时携带配置须与
        盘上持久化值一致（不一致显式失败，不以新配置解释既有仓）。废弃、
        回退与查询面不携带配置，只能依据仓树目录里持久化的配置经深度恢
        复重建——两者都不可得时返回 None（该 run 未开启工作区隔离）。建
        树按运行时互斥：
        树配置先于私有仓根引用落盘，建树窗口里并发到场的重建者若不等待
        会读到半成品仓；等待者随后直接取到已登记的树，只建一次。
        """
        async with rt.workspace_tree_lock:
            tree = self._workspace_trees.get(rt.run_id)
            if tree is not None:
                return tree
            if config is None:
                config = await self._persisted_tree_config(rt.run_id)
                if config is None:
                    return None
            tree = WorkspaceTreeRuntime(
                config,
                rt.run_id,
                CheckpointStore(
                    self._run_store.db_path, root_scope_id=tree_root_scope_id(rt.run_id)
                ),
                drain_background_writers=self._workspace_drain_hook,
            )
            await tree.initialize()
            if self._runtimes.get(rt.run_id) is not rt:
                # 建树期间运行时已被替换或退出（查询面触发时可能）：树无人清理，不登记
                tree.close()
                return None
            self._workspace_trees[rt.run_id] = tree
            return tree

    async def _persisted_tree_config(self, run_id: str) -> WorkspaceTreeConfig | None:
        """读回 run 盘上持久化的树配置；未开启工作区隔离的 run 返回 None。"""
        run = await self._run_store.get(run_id)
        return load_tree_config(run.work_dir, run_id)

    async def _ensure_workspace_tree_if_running(self, run_id: str) -> WorkspaceTreeRuntime | None:
        """run 任务之外的取树入口（作用域查询）。

        树不在内存而 run 仍有驱动运行时则重建；run 已无运行时或盘上没有
        树配置时返回 None，由调用方按各自语义收尾。
        """
        tree = self._workspace_trees.get(run_id)
        if tree is not None:
            return tree
        rt = self._runtimes.get(run_id)
        if rt is None:
            return None
        return await self._ensure_workspace_tree(rt)

    async def _require_workspace_tree(
        self,
        rt: RunRuntime,
        action: (CommitScopeTerminal | IntegrateScope | AbandonScope | RetractIntegrationLine),
    ) -> WorkspaceTreeRuntime | None:
        """取本 run 的工作区树；缺失时直接回投失败通知并返回 None。"""
        tree = await self._ensure_workspace_tree(rt)
        if tree is None:
            self._notify(
                rt.run_id,
                _rc_helpers.build_workspace_action_failed(action, f"run {rt.run_id} 无工作区树"),
            )
            return None
        return tree

    async def _execute_workspace_prepare(
        self, rt: RunRuntime, action: PrepareScopeWorkspace
    ) -> None:
        """执行建区：首动作惰性建树，再建子工作区并落 scope_start 检查点。"""
        try:
            prepared = await self._prepare_scope_and_checkpoint(rt, action)
        except Exception as e:
            await self._reply_workspace_failure(rt, action, error=e)
            return
        self._notify(
            rt.run_id, _rc_helpers.build_scope_workspace_prepared(prepared, action.context)
        )

    async def _prepare_scope_and_checkpoint(
        self, rt: RunRuntime, action: PrepareScopeWorkspace
    ) -> Any:
        """建区执行体：先落编排状态版本，再建工作区并写 scope_start 检查点。"""
        tree = await self._ensure_workspace_tree(rt, action.config)
        orchestration_ref = await self._persist_orchestration_ref(rt)
        scope_kind = _WORKSPACE_SCOPE_KINDS.get(action.scope_kind)
        if scope_kind is None:
            raise ValueError(f"未知作用域种类：{action.scope_kind!r}")
        claims = tuple(action.writes)
        parent_scope_id = (
            tree.root_scope_id if action.parent_scope_id is None else action.parent_scope_id
        )
        prepared = await tree.manager.prepare_scope_workspace(
            CorePrepareScopeWorkspace(
                parent_scope_id=parent_scope_id,
                scope_key=action.scope_key,
                spec=CoreScopeWorkspaceSpec(
                    scope_kind=scope_kind, owner_ref=action.owner_ref, claims=claims
                ),
                client_op_id=action.client_op_id,
            )
        )
        scope = await tree.manager.get_scope(prepared.scope_id)
        if scope is None:
            raise RuntimeError(f"建区后作用域记录缺行：{prepared.scope_id}")
        await tree.record_lifecycle_checkpoint(
            scope=scope,
            trigger=CheckpointTrigger.SCOPE_START,
            workspace_commit=prepared.base_commit,
            integration_commit=prepared.integration_base_commit,
            orchestration_state_ref=orchestration_ref,
            claims=claims,
        )
        return prepared

    async def _reply_workspace_failure(
        self,
        rt: RunRuntime,
        action: (
            PrepareScopeWorkspace
            | CommitScopeTerminal
            | IntegrateScope
            | AbandonScope
            | RetractIntegrationLine
        ),
        *,
        error: BaseException,
    ) -> None:
        """动作失败统一回执：run 平面故障先落事件，再回投失败通知。"""
        if isinstance(error, ClaimRejectedError):
            await self._emit_run_event_best_effort(
                rt,
                WORKSPACE_CLAIM_REJECTED_EVENT,
                _rc_helpers.claim_rejected_payload(error),
                context=action.context,
            )
        elif isinstance(error, ScopeQuiesceFailedError):
            await self._emit_run_event_best_effort(
                rt,
                fault_event_type(SCOPE_QUIESCE_FAILED_RULE),
                {"action": type(action).__name__, "error": str(error)},
                context=action.context,
            )
        self._notify(
            rt.run_id,
            _rc_helpers.build_workspace_action_failed(action, f"{type(error).__name__}: {error}"),
        )

    async def _emit_run_event_best_effort(
        self,
        rt: RunRuntime,
        event_type: str,
        data: dict[str, Any],
        *,
        context: str | None = None,
    ) -> None:
        """run 键事件尽力落库：失败只记日志，不吞掉原动作的失败回执。"""
        try:
            await self._host.emit_run_event(rt.run_id, event_type, data, context=context)
        except Exception:
            logger.warning("run %s 事件 %s 落库失败", rt.run_id, event_type, exc_info=True)

    async def _execute_workspace_terminal(
        self, rt: RunRuntime, action: CommitScopeTerminal
    ) -> None:
        """执行终态提交：闸门内提交执行态并落 terminal 检查点后回执。"""
        tree = await self._require_workspace_tree(rt, action)
        if tree is None:
            return
        try:
            orchestration_ref = await self._persist_orchestration_ref(rt)
            commit, _branch = await tree.manager.commit_scope_terminal(action.scope_id)
            scope = await tree.manager.get_scope(action.scope_id)
            if scope is None:
                raise RuntimeError(f"终态提交后作用域记录缺行：{action.scope_id}")
            integration_head = await tree.manager.current_integration_head()
            checkpoint_id = await tree.record_lifecycle_checkpoint(
                scope=scope,
                trigger=CheckpointTrigger.TERMINAL,
                workspace_commit=commit,
                integration_commit=integration_head,
                orchestration_state_ref=orchestration_ref,
            )
        except Exception as e:
            await self._reply_workspace_failure(rt, action, error=e)
            return
        self._notify(
            rt.run_id,
            _rc_helpers.build_scope_terminal_committed(
                action.scope_id, commit, checkpoint_id, action.context
            ),
        )

    async def _execute_workspace_integrate(self, rt: RunRuntime, action: IntegrateScope) -> None:
        """执行集成：父闸门内串行集成，成功默认释放工作区，冲突显式拒绝。"""
        tree = await self._require_workspace_tree(rt, action)
        if tree is None:
            return
        try:
            outcome = await tree.manager.integrate_scope(
                CoreIntegrateScope(
                    scope_id=action.scope_id,
                    receipt=action.receipt,
                    client_op_id=action.client_op_id,
                )
            )
        except Exception as e:
            await self._reply_workspace_failure(rt, action, error=e)
            return
        await self._report_integration_outcome(rt, tree, action, outcome)

    async def _report_integration_outcome(
        self,
        rt: RunRuntime,
        tree: WorkspaceTreeRuntime,
        action: IntegrateScope,
        outcome: Any,
    ) -> None:
        """根据集成结果释放工作区并回投成功或冲突通知。"""
        if isinstance(outcome, CoreScopeIntegrated):
            await self._release_integrated_scope(tree, action.scope_id)
            self._notify(rt.run_id, _rc_helpers.build_scope_integrated(outcome, action.context))
            return
        conflict = outcome.conflict
        await self._emit_run_event_best_effort(
            rt,
            fault_event_type(WORKSPACE_CONFLICT_RULE),
            _rc_helpers.workspace_conflict_payload(conflict),
            context=action.context,
        )
        self._notify(
            rt.run_id, _rc_helpers.build_scope_integration_rejected(conflict, action.context)
        )

    async def _release_integrated_scope(self, tree: WorkspaceTreeRuntime, scope_id: str) -> None:
        """未开启合并后保留时释放已集成作用域，释放失败仅留告警日志。"""
        if tree.retain_after_merge:
            return
        try:
            await tree.manager.release_scope(scope_id)
        except Exception:
            logger.warning("作用域 %s 集成后释放失败，工作区暂时保留", scope_id, exc_info=True)

    async def _persist_orchestration_ref(self, rt: RunRuntime) -> str:
        """先落编排状态快照再取其版本引用（检查点持久化顺序的第一步）。"""
        blob = await self._call_driver(rt, "snapshot")
        await self._run_store.save_driver_state(rt.run_id, dict(blob))
        seq = await self._run_store.append_driver_snapshot(rt.run_id, dict(blob))
        if seq is None:  # 内容未变：最新历史行即当前版本
            seq = await self._run_store.latest_driver_snapshot_id(rt.run_id)
        if seq is None:
            raise RuntimeError("编排状态快照版本缺失：检查点前置持久化失败")
        return f"driver-snapshot:{seq}"

    async def _execute_workspace_abandon(self, rt: RunRuntime, action: AbandonScope) -> None:
        """执行废弃：移除作用域及后代工作区并各自换代。"""
        tree = await self._require_workspace_tree(rt, action)
        if tree is None:
            return
        try:
            abandoned = await tree.manager.abandon_scope(
                CoreAbandonScope(
                    scope_id=action.scope_id,
                    expected_scope_epoch=action.expected_scope_epoch,
                    client_op_id=action.client_op_id,
                )
            )
        except Exception as e:
            await self._reply_workspace_failure(rt, action, error=e)
            return
        self._notify(rt.run_id, _rc_helpers.build_scope_abandoned(abandoned, action.context))

    async def _execute_integration_retract(
        self, rt: RunRuntime, action: RetractIntegrationLine
    ) -> None:
        """执行集成线回退：逐目标核验检查点后先校验后 reset 回退。"""
        tree = await self._require_workspace_tree(rt, action)
        if tree is None:
            return
        try:
            targets = await self._collect_retract_targets(tree, action.targets)
            result = await tree.manager.retract_integration_line(
                targets=targets,
                expected_root_epoch=action.expected_root_epoch,
                client_op_id=action.client_op_id,
            )
        except Exception as e:
            await self._reply_workspace_failure(rt, action, error=e)
            return
        self._notify(
            rt.run_id, _rc_helpers.build_integration_line_retracted(result, action.context)
        )

    async def _collect_retract_targets(
        self, tree: WorkspaceTreeRuntime, entries: Iterable[Any]
    ) -> list[RetractTarget]:
        """校验各回退目标对应的 scope_start 检查点并组装回退目标清单。"""
        targets: list[RetractTarget] = []
        for entry in entries:
            checkpoint = await tree.checkpoints.get(entry.checkpoint_id)
            if checkpoint is None:
                raise ValueError(f"回退目标检查点未在作用域记录登记：{entry.checkpoint_id}")
            if checkpoint.trigger is not CheckpointTrigger.SCOPE_START:
                raise ValueError(f"回退目标须为 scope_start 检查点：{entry.checkpoint_id}")
            if checkpoint.scope_id != entry.scope_id:
                raise ValueError(
                    f"检查点不属于回退目标作用域：{entry.checkpoint_id}（{checkpoint.scope_id}）"
                )
            if not checkpoint.integration_commit:
                raise ValueError(f"检查点缺少集成提交引用：{entry.checkpoint_id}")
            targets.append(
                RetractTarget(
                    scope_id=entry.scope_id,
                    base_commit=checkpoint.integration_commit,
                )
            )
        return targets

    async def _active_scope_of_node(
        self, tree: WorkspaceTreeRuntime, node_id: str
    ) -> ScopeRecord | None:
        """节点的活动作用域；没有返回 None。

        只认活动态：节点重试会废弃旧作用域并换键重建，旧作用域仍以相同属主
        留账。不应出现多个活动作用域并存（重试恒先废弃旧作用域）；并存时
        会话跑在最近建区的一个里，取它并留痕。
        """
        active = [
            record
            for record in await tree.manager.list_scopes()
            if record.owner_ref == node_id and record.state is ScopeState.ACTIVE
        ]
        if len(active) > 1:
            logger.warning(
                "节点 %s 有多个活动作用域，取最近建立的 %s：%s",
                node_id,
                active[-1].scope_id,
                [record.scope_id for record in active],
            )
        return active[-1] if active else None

    async def _artifact_base_dir(self, rt: RunRuntime, context: str | None) -> str | None:
        """产物读取的基准目录：发起方节点有活动作用域时是其工作区，否则返回 None（读根检出）。

        未开启工作区隔离、树重建不出、节点没有活动作用域（产物已集成释放）
        都回落根检出。读取是只读动作，树的问题只留痕、不中断 run。
        """
        node_id = _rc_helpers.node_id_of_context(context)
        if not node_id:
            return None
        try:
            tree = await self._ensure_workspace_tree(rt)
            if tree is None:
                return None
            scope = await self._active_scope_of_node(tree, node_id)
            if scope is None or not scope.workspace_ref:
                return None
            # 工作区路径是工作区引用（路径|分支）的前段
            return scope.workspace_ref.rpartition("|")[0]
        except Exception as e:
            logger.warning(
                "节点 %s 的产物读取基准目录解析失败，回落根检出：%s: %s",
                node_id,
                type(e).__name__,
                e,
            )
            return None

    async def _apply_driver_finish(self, rt: RunRuntime, action: FinishRun) -> None:
        """驱动终态收口：先快照再扫掠、落账（与 stop/失败收尾同序）。

        成员仍在跑时收口是文档化模式：账面终态是「成员已收口」的观测点，
        不留守孤儿；终态控制已受理时不落账（控制拥有终态优先权）。收尾前
        快照保证终态 run 的最终驱动状态已落盘——终态受理后的 FinishRun 直接退出
        循环、绕过收尾轮的边界快照，最终裁决只能在此落盘。
        """
        rt.stopping = True
        await self._persist_snapshot(rt)
        await self._persist_final_projection(rt)
        if rt.terminal_accepted:
            return
        await self._terminal.sequence(
            rt.run_id, finish_status=None, drain_timeout=STOP_DRAIN_TIMEOUT_S
        )
        # 已终态（竞态落败，如扫掠期间 stop 先落账）不覆账
        with contextlib.suppress(Exception):
            await self._run_store.finish(rt.run_id, action.outcome.value, error=action.summary)

    async def _persist_snapshot(self, rt: RunRuntime) -> None:
        """边界快照：动作批后/控制后/收尾前；最新 + 追加历史两落点。"""
        if rt.poisoned:
            return
        try:
            blob = await self._call_driver(rt, "snapshot")
        except _DriverError:
            return
        await self._host.persist_driver_state(rt.run_id, blob)

    async def _persist_final_projection(self, rt: RunRuntime) -> None:
        """终态最终投影：run 任务退出前把 projection() 落盘。"""
        await _rc_helpers.persist_final_projection(
            rt,
            timeout_s=_FINAL_PROJECTION_TIMEOUT_S,
            call_driver_soft=self._call_driver_soft,
            save_driver_projection=self._run_store.save_driver_projection,
        )

    async def _call_driver(self, rt: RunRuntime, method: str, *args: Any) -> Any:
        """有界线程池 + 超时守护；超时/异常即中毒弃用并按驱动失败收尾。"""
        return await _rc_helpers.call_driver_guarded(
            rt,
            method,
            args,
            decide_timeout_s=self._decide_timeout_s,
            submit_call=self._submit_driver_call,
            fail_run=self._fail_run,
        )

    def _decide_pool(self, fmt: str) -> ThreadPoolExecutor:
        """按 format 分片的有界线程池（驱动调用与工厂调用共用）。"""
        return self._driver_pools.pool(fmt)

    def _submit_driver_call(self, rt: RunRuntime, fn: Any, *args: Any) -> Future[Any]:
        """驱动调用入 format 分片池并登记在途：cf.Future 完成即线程已返回。"""
        fut = self._driver_pools.submit(rt.format, fn, *args)
        rt.driver_calls.add(fut)
        fut.add_done_callback(rt.driver_calls.discard)
        return fut

    async def _fail_run(self, rt: RunRuntime, code: str, detail: str) -> None:
        """驱动失败收尾：实例中毒弃用 + 成员尽力扫掠 + run 落 failed + run 事件留痕。"""
        async with rt.checkpoint_lock:
            rt.poisoned = True
        rt.wake.set()  # 异常被吞的路径（如边界快照）下循环也能立即醒来退出
        logger.error("run %s 失败收尾：%s：%s", rt.run_id, code, detail)
        with contextlib.suppress(Exception):
            await self._host.emit_run_event(
                rt.run_id,
                code,
                {"detail": detail, "round": rt.rounds},
            )
        await self._terminal.sequence(
            rt.run_id, finish_status=None, drain_timeout=STOP_DRAIN_TIMEOUT_S
        )
        # 已终态（竞态）不覆账
        with contextlib.suppress(Exception):
            await self._run_store.finish(rt.run_id, RunStatus.FAILED, error=f"{code}: {detail}")
