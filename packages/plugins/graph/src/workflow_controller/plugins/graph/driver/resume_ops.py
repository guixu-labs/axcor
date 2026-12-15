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

"""恢复、成员控制、并发成员与停止协调器：承接驱动的恢复核对、续跑、重复成员
处置与停机收尾。

纯同步决策代码，经 ResumeHost 公有面读驱动状态并产出动作，不触碰驱动私有成员。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Protocol

from workflow_controller.plugin.run_driver import (
    AwaitSessions,
    ReplaySessionOutcome,
    RestartPolicy,
    RestartSession,
)
from workflow_controller.plugins.graph.driver.activity import (
    PHASE_PAUSED_WAIT,
    PHASE_RUNNING,
    PHASE_SPAWN,
    PHASE_VERDICT_RUNNING,
    PHASE_VERDICT_SPAWN,
    PHASE_VERIFY_PAUSED_WAIT,
    PHASE_VERIFY_RUNNING,
    PHASE_VERIFY_SPAWN,
    NodeActivity,
    _user_paused,
    build_resume_model_spec,
    duplicate_phase_sessions,
    naturally_finished,
    restart_context,
    resumable_member,
    resume_reconcile_target,
    world_session,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from workflow_controller.plugin.run_driver import (
        RunAction,
        RunWorld,
        SessionControlApplied,
    )
    from workflow_controller.plugins.graph.driver.state import GraphState

logger = logging.getLogger(__name__)


def _resume_wait_phase(act: NodeActivity) -> None:
    """续跑等待相位的换挡（验收侧/执行侧按进入前相位判定）。"""
    was_verify = act.phase == PHASE_VERIFY_PAUSED_WAIT
    act.phase = PHASE_VERIFY_RUNNING if was_verify else PHASE_RUNNING


def _spawn_wait_phase(act: NodeActivity) -> None:
    """出生等待相位换挡（验收侧/执行侧按暂停前相位判定）。"""
    was_verify = act.phase == PHASE_VERIFY_PAUSED_WAIT
    act.phase = PHASE_VERIFY_SPAWN if was_verify else PHASE_SPAWN


def _has_live_member(world: RunWorld, session_id: str) -> bool:
    """world 中该成员是否仍在活跃或请求进行中。"""
    for member in world.sessions:
        if member.session_id == session_id and (member.state or member.in_flight):
            return True
    return False


def _has_missing_affiliation(world: RunWorld, session_id: str) -> bool:
    """成员池中已消失但 Run 归属行仍在（state 与 in_flight 均为空）。"""
    for item in world.sessions:
        if item.session_id == session_id and not item.state and not item.in_flight:
            return True
    return False


# ── 恢复、成员控制、并发成员与停止协调器 ──────────────────────


class ResumeHost(Protocol):
    """恢复与核对协调器所需的驱动公有面（由 GraphDriver 实现，不触碰私有成员）。"""

    @property
    def state(self) -> GraphState:
        """节点状态机与档案。"""
        ...

    @property
    def work_dir(self) -> Path:
        """执行工作目录。"""
        ...

    @property
    def active_nodes(self) -> dict[str, NodeActivity]:
        """当前处于活动期的节点表。"""
        ...

    def runtime_options(self) -> dict[str, Any]:
        """当前运行配置项。"""
        ...

    def node_workspace(self, node_id: str) -> str | None:
        """节点当前的作用域工作区路径。"""
        ...

    def backfill_workspace_mapping(self, act: NodeActivity) -> None:
        """把节点档案的作用域映射回填到重建的活动。"""
        ...

    def cancel_timer(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """取消节点活动上的定时器（幂等）。"""
        ...

    def arm_member_timer(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """按节点/验收配置挂成员超时定时器。"""
        ...

    def arm_verdict_timer(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """挂二次判定 agent 超时定时器。"""
        ...

    def reset_node_for_rerun(self, node_id: str, *, keep_attempts: bool = False) -> None:
        """节点按全新执行重排。"""
        ...

    def drop_activity(self, act: NodeActivity) -> None:
        """活动出表。"""
        ...

    def set_node_status(self, actions: list[RunAction], node_id: str, status: str) -> None:
        """节点状态变更 + node_state 事件。"""
        ...

    def sync_graph_status(self, actions: list[RunAction]) -> None:
        """按全体节点状态推导并同步 graph 状态。"""
        ...

    def emit_graph_event(self, actions: list[RunAction], event_name: str, **extra: Any) -> None:
        """图事件动作 + 投影变更信号。"""
        ...

    def emit_node_history(self, actions: list[RunAction], node_id: str, status: str) -> None:
        """节点尝试档案事件动作。"""
        ...


class GraphResumeController:
    """组恢复、投影核对、成员级控制、并发重复成员停杀与 stop 结束协调器。"""

    def __init__(self, host: ResumeHost) -> None:
        self._host = host

    def resume_member_action(self, act: NodeActivity, session_id: str) -> RestartSession:
        """既有成员的续跑重启动作（保留模型，暂停中的先续跑）。"""
        cwd = self._host.node_workspace(act.node_id) or str(self._host.work_dir)
        spec = build_resume_model_spec(act.node_id, cwd, self._host.runtime_options())
        return RestartSession(
            session_id=session_id,
            policy=RestartPolicy.RESUME_IF_PAUSED,
            spec_override=spec,
            context_override=restart_context(act),
        )

    def reconcile_projection(self, world: RunWorld) -> tuple[bool, list[RunAction]]:
        """详情读取时核对已消失的运行成员，返回 (是否有变更, 修正事件动作)。"""
        actions: list[RunAction] = []
        changed = False
        spawn_phases = (PHASE_SPAWN, PHASE_VERIFY_SPAWN, PHASE_VERDICT_SPAWN)
        for node_id, info in self._host.state.snapshot()["nodes"].items():
            if info.get("status") != "running":
                continue
            act = self._host.active_nodes.get(node_id)
            if act is not None and act.phase in spawn_phases:
                continue
            sid = info.get("verify_session_id") or info.get("workflow_controller_session_id")
            if not sid or _has_live_member(world, sid):
                continue
            if act is not None:
                self._host.cancel_timer(act, actions)
                self._host.drop_activity(act)
            self._host.set_node_status(actions, node_id, "stopped")
            self._host.emit_node_history(actions, node_id, "stopped")
            changed = True
        if changed:
            self._host.sync_graph_status(actions)
        return changed, actions

    def on_member_control(
        self,
        note: SessionControlApplied,
        world: RunWorld,
        actions: list[RunAction],
    ) -> None:
        """成员级控制的节点态同步（组控成员操作经通知回投）。"""
        nid = self._node_bound_to_session(note.session_id)
        if nid is None:
            return
        if note.operation == "pause":
            if self._host.state.status(nid) == "running":
                self._host.set_node_status(actions, nid, "stopped")
                self._host.sync_graph_status(actions)
            return
        if note.operation == "resume":
            self._apply_member_resume(nid, note.session_id, world, actions)

    def apply_group_resume(
        self,
        world: RunWorld,
        actions: list[RunAction],
        *,
        recovering: bool,
        resume_nodes: frozenset[str] | None,
    ) -> None:
        """组恢复复位：failed/skipped 保留 attempt 重跑；stopped/running 按 world 核对存续。"""
        snapshot = self._host.state.snapshot()
        for nid, info in snapshot["nodes"].items():
            if resume_nodes is not None and nid not in resume_nodes:
                continue
            status = info.get("status")
            if status in ("failed", "skipped"):
                # 续跑保留 attempts：node_history 按 (gen, attempt) 去重时不覆盖既有失败记录
                self._host.reset_node_for_rerun(nid, keep_attempts=True)
            elif status in ("stopped", "running"):
                self._resume_active_node(status, nid, world, info, recovering, actions)
        self._host.state.set_graph_status("running")
        self._host.emit_graph_event(actions, "graph_resumed")

    def stop_duplicate_members(self, world: RunWorld, actions: list[RunAction]) -> None:
        """已有成员事实显示同节点同相位并发时，停止它们而非再出生。"""
        snapshot = self._host.state.snapshot()
        by_phase = duplicate_phase_sessions(snapshot, world)
        for (node_id, kind), ids in by_phase.items():
            if len(ids) <= 1 or self._host.state.status(node_id) == "failed":
                continue
            related = set(ids)
            for (other_node, _), other_ids in by_phase.items():
                if other_node == node_id:
                    related.update(other_ids)
            info = snapshot["nodes"][node_id]
            for sid in (
                info.get("workflow_controller_session_id"),
                info.get("verify_session_id"),
            ):
                if sid:
                    related.add(sid)
            self._quash_duplicate_phase(node_id, kind, related, actions)

    def finalize_stop(self, actions: list[RunAction]) -> None:
        """stop 结束轮：活动节点落 stopped 断点，graph 落 paused（终态归控制侧）。"""
        for act in list(self._host.active_nodes.values()):
            self._host.cancel_timer(act, actions)
            self._host.set_node_status(actions, act.node_id, "stopped")
            self._host.emit_node_history(actions, act.node_id, "stopped")
        self._host.active_nodes.clear()
        status = self._host.state.snapshot().get("status")
        if status not in ("completed", "failed"):
            self._host.state.set_graph_status("paused")
            self._host.emit_graph_event(actions, "graph_paused")

    def _apply_member_resume(
        self, nid: str, session_id: str, world: RunWorld, actions: list[RunAction]
    ) -> None:
        """单个成员 resume 回执：节点回 running，按成员存续挂守护、发续跑或重排。"""
        if self._host.state.status(nid) != "stopped":
            return
        self._host.set_node_status(actions, nid, "running")
        self._host.sync_graph_status(actions)
        act = self._host.active_nodes.get(nid) or self._reuse_activity(nid, session_id)
        info = world_session(world, session_id)
        if info is not None and info.state == "running":
            self._rearm_resumed_member(act, actions)
        elif info is not None and info.state == "idle" and info.stop_reason == "user_pause":
            self._resume_paused_member(act, session_id, actions)
        else:
            # 成员已消亡：节点按全新执行重排，否则调度器永不再选中
            self._host.drop_activity(act)
            self._host.reset_node_for_rerun(nid, keep_attempts=True)

    def _resume_active_node(
        self,
        status: str,
        nid: str,
        world: RunWorld,
        info: Mapping[str, Any],
        recovering: bool,
        actions: list[RunAction],
    ) -> None:
        """stopped/running 节点复位：先按 world 核对目标成员，再按原态分支处置。"""
        act = self._host.active_nodes.get(nid)
        verify_side, recon_sid = resume_reconcile_target(act, info)
        member = world_session(world, recon_sid) if recon_sid else None
        if status == "stopped":
            self._resume_stopped_node(
                nid, act, world, verify_side, recon_sid, member, recovering, actions
            )
            return
        self._resume_running_node(nid, act, verify_side, recon_sid, member, recovering, actions)

    def _resume_stopped_node(
        self,
        nid: str,
        act: NodeActivity | None,
        world: RunWorld,
        verify_side: bool,
        recon_sid: str | None,
        member: Any,
        recovering: bool,
        actions: list[RunAction],
    ) -> None:
        """stopped 断点复位：可续则续，自然终结重放结局，池缺归属续原，消亡重排。"""
        if recon_sid and resumable_member(member):
            # 验收侧恢复不覆写执行器档案（workflow_controller_session_id 仍指执行器）
            self._host.state.set_node_status(
                nid, "running", session_id=None if verify_side else recon_sid
            )
            reused = self._reuse_activity(nid, recon_sid)
            if member is not None and member.state == "running":
                self._rearm_resumed_member(reused, actions)
            else:
                self._resume_paused_member(reused, recon_sid, actions)
        elif recon_sid and member is not None and naturally_finished(member):
            self._host.state.set_node_status(nid, "running")
            self._replay_finished_member(nid, recon_sid, verify_side, actions)
        elif recon_sid and _has_missing_affiliation(world, recon_sid):
            self._resume_missing_member(nid, act, recon_sid, actions)
        else:
            # 无 session（bash 被组暂停终止）或成员已消亡/终态：重排重跑
            self._host.reset_node_for_rerun(nid, keep_attempts=recovering or bool(recon_sid))

    def _resume_missing_member(
        self,
        nid: str,
        act: NodeActivity | None,
        recon_sid: str,
        actions: list[RunAction],
    ) -> None:
        """池中消失但 Run 归属仍在：尝试从持久层续原 session。"""
        if act is not None:
            self._host.cancel_timer(act, actions)
            self._host.drop_activity(act)
        self._host.state.set_node_status(nid, "running")
        reused = self._reuse_activity(nid, recon_sid)
        _spawn_wait_phase(reused)
        reused.restoring_missing = True
        actions.append(self.resume_member_action(reused, recon_sid))

    def _resume_running_node(
        self,
        nid: str,
        act: NodeActivity | None,
        verify_side: bool,
        recon_sid: str | None,
        member: Any,
        recovering: bool,
        actions: list[RunAction],
    ) -> None:
        """running 节点复位：滞留暂停结局按 world 核对，消亡才重排。"""
        if member is not None and member.state == "running" and recon_sid:
            reused = self._reuse_activity(nid, recon_sid)
            if reused.phase in (PHASE_PAUSED_WAIT, PHASE_VERIFY_PAUSED_WAIT):
                _resume_wait_phase(reused)
            if reused.phase == PHASE_VERDICT_RUNNING:
                self._host.arm_verdict_timer(reused, actions)
            else:
                self._host.arm_member_timer(reused, actions)
        elif _user_paused(member) and recon_sid:
            reused = self._reuse_activity(nid, recon_sid)
            self._resume_paused_member(reused, recon_sid, actions)
        elif recon_sid and member is not None and naturally_finished(member):
            self._replay_finished_member(nid, recon_sid, verify_side, actions)
        elif member is None:
            self._rerun_disappeared_member(nid, act, recon_sid, recovering, actions)

    def _rearm_resumed_member(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """在跑成员的复位：切回等待相并重挂超时定时器。"""
        _resume_wait_phase(act)
        self._host.arm_member_timer(act, actions)

    def _resume_paused_member(
        self, act: NodeActivity, session_id: str, actions: list[RunAction]
    ) -> None:
        """暂停断点成员的复位：切到出生等待相并发续跑动作。"""
        _spawn_wait_phase(act)
        actions.append(self.resume_member_action(act, session_id))

    def _rerun_disappeared_member(
        self,
        nid: str,
        act: NodeActivity | None,
        recon_sid: str | None,
        recovering: bool,
        actions: list[RunAction],
    ) -> None:
        """成员已消亡（world 无此成员）：弃置活动并重排 pending 重跑（出生回执滞留时除外）。"""
        if act is not None and act.phase in (PHASE_SPAWN, PHASE_VERIFY_SPAWN, PHASE_VERDICT_SPAWN):
            return
        gone = self._host.active_nodes.pop(nid, None)
        if gone is not None:
            self._host.cancel_timer(gone, actions)
        self._host.reset_node_for_rerun(nid, keep_attempts=recovering or bool(recon_sid))

    def _replay_finished_member(
        self,
        node_id: str,
        session_id: str,
        verify: bool,
        actions: list[RunAction],
    ) -> None:
        """请求重放已自然结束成员的结局事件。"""
        act = self._reuse_activity(node_id, session_id)
        act.phase = PHASE_VERIFY_RUNNING if verify else PHASE_RUNNING
        act.session_id = session_id
        if verify:
            act.verify_sid = session_id
        actions.append(ReplaySessionOutcome(session_id))

    def _quash_duplicate_phase(
        self,
        node_id: str,
        kind: str,
        related: set[str],
        actions: list[RunAction],
    ) -> None:
        """停掉同节点并发成员，弃置绑定活动并落失败。"""
        kept = [
            action
            for action in actions
            if not (isinstance(action, RestartSession) and action.session_id in related)
        ]
        actions[:] = kept
        bound = self._host.active_nodes.pop(node_id, None)
        if bound is not None:
            self._host.cancel_timer(bound, actions)
        actions.append(AwaitSessions(ids=tuple(sorted(related)), timeout_s=0))
        self._host.state.set_failure_reason(node_id, f"检测到并发重复{kind} session，已停止")
        self._host.set_node_status(actions, node_id, "failed")
        self._host.sync_graph_status(actions)

    def _node_bound_to_session(self, session_id: str) -> str | None:
        """session → node 定位：活动优先，回退节点档案绑定（一个 session 至多隶属一个 node）。"""
        for act in self._host.active_nodes.values():
            if act.session_id == session_id:
                return act.node_id
        for nid, info in self._host.state.snapshot()["nodes"].items():
            if (
                info.get("workflow_controller_session_id") == session_id
                or info.get("verify_session_id") == session_id
            ):
                return nid
        return None

    def _reuse_activity(self, node_id: str, session_id: str) -> NodeActivity:
        """为 stopped 节点重建等待活动（组恢复/成员恢复的续跑面），带回档案里的作用域映射。"""
        act = self._host.active_nodes.get(node_id)
        if act is not None:
            return act
        verify = self._host.state.verify_session_id(node_id) == session_id
        act = NodeActivity(
            node_id=node_id,
            phase=PHASE_VERIFY_PAUSED_WAIT if verify else PHASE_PAUSED_WAIT,
            attempt=self._host.state.attempts(node_id),
            session_id=session_id,
            verify_sid=session_id if verify else None,
            # 复用路径保持原超时语义：不续跑，超时即失败
            max_continues=0,
        )
        self._host.backfill_workspace_mapping(act)
        self._host.active_nodes[node_id] = act
        return act
