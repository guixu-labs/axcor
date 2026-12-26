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

"""graph 正规驱动：decide 步进驱动 DAG 编排，执行机制经动作表达。

节点执行建模为阶段机：成员出生/等待、进程执行、产物读取与终态裁决全部
经 run 平面动作派发，执行结果以通知回投推进阶段迁移。决策数学（就绪/
传播/回滚/验收判定/提示词）在包内纯函数模块；本模块只持步进状态。
回滚操作链（受理、推进、回执落账与收尾）由 GraphRollbackController 承
接：驱动只经其公有入口登记请求、轮内推进并转交回执，并以 RollbackHost
公面向控制器提供状态、拓扑、活动收尾、事件与图状态。
恢复核对、续跑、重复成员处置与停机收尾由 GraphResumeController 承接（同
样的公有面约定）；节点活动模型与阶段常量住 activity，回滚链状态机住
rollback_ops，恢复协调器住 resume_ops。
当前定义换装走 reload_definition op：工厂侧翻译成 payload、暂停态下纯
换装，节点状态与运行档案原样保留。
"""

from __future__ import annotations

# 供同包与插件层复用（历史对外导入路径保持不变）
__all__ = ["RUNNER_OPTION_KEYS", "GraphDriver", "NodeActivity", "pick_runner_options"]

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.plugin.run_driver import (
    ArmTimer,
    ArtifactRead,
    AwaitSessions,
    CancelTimer,
    ControlKind,
    ControlNotification,
    EmitEvent,
    FinishOutcome,
    FinishRun,
    KillProcesses,
    PersistDriverState,
    ProcessExit,
    ProcessOutput,
    ReadArtifact,
    RestartPolicy,
    RestartSession,
    RunAction,
    RunNotification,
    RunWorld,
    SessionActivated,
    SessionControlApplied,
    SessionOutcomeNotification,
    SessionOutcomeReplayed,
    SessionSpec,
    StartProcess,
    StartSession,
    TimerFired,
)
from workflow_controller.plugin.workspace import (
    AbandonScope,
    CommitScopeTerminal,
    IntegrateScope,
    IntegrationLineRetracted,
    PrepareScopeWorkspace,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeTerminalCommitted,
    ScopeWorkspacePrepared,
    WorkspaceActionFailed,
    WorkspaceScopeKind,
    WorkspaceTreeConfig,
)
from workflow_controller.plugins.graph import translator
from workflow_controller.plugins.graph.driver import activity, gates, prompts, scheduler, verdicts
from workflow_controller.plugins.graph.driver.activity import (
    PHASE_CONTINUE,
    PHASE_EXEC_PROC,
    PHASE_INTEGRATION,
    PHASE_PAUSED_WAIT,
    PHASE_REPORT,
    PHASE_RUNNING,
    PHASE_SPAWN,
    PHASE_STOPPING,
    PHASE_SUB_READ,
    PHASE_TERMINAL,
    PHASE_VERDICT_RUNNING,
    PHASE_VERDICT_SPAWN,
    PHASE_VERIFY_CONTINUE,
    PHASE_VERIFY_PAUSED_WAIT,
    PHASE_VERIFY_PROC,
    PHASE_VERIFY_RUNNING,
    PHASE_VERIFY_SPAWN,
    PHASE_VERIFY_STOPPING,
    PHASE_WORKSPACE,
    PROCESS_CONTEXTS,
    RUNNER_OPTION_KEYS,
    TIMER_MEMBER,
    TIMER_VERDICT,
    TIMER_VERIFY_SCRIPT,
    VERDICT_FALLBACK_TIMEOUT_S,
    VERIFY_PHASES,
    VERIFY_SCRIPT_TIMEOUT_S,
    NodeActivity,
    pick_runner_options,
)
from workflow_controller.plugins.graph.driver.dag import subgraph_topology
from workflow_controller.plugins.graph.driver.resume_ops import GraphResumeController
from workflow_controller.plugins.graph.driver.rollback_ops import GraphRollbackController
from workflow_controller.plugins.graph.driver.state import MAX_FAILURE_REASON_CHARS, GraphState
from workflow_controller.plugins.graph.template import render

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from workflow_controller.plugins.graph.driver.dag import DAG
    from workflow_controller.plugins.graph.translator import GraphProgram

logger = logging.getLogger(__name__)


class GraphDriver:
    """graph-yaml@1 正规驱动：decide 产出动作；状态写入经宿主同步 checkpoint。"""

    def __init__(
        self,
        *,
        graph_id: str,
        program: GraphProgram,
        state: GraphState,
        work_dir: Path,
        yaml_path: Path,
        input_variables: Mapping[str, Any] | None = None,
        agents_dir_base: Path | None = None,
        starting_prompt: str | None = None,
        user_prompt_path: Path | None = None,
        applied_reopen_at: str | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> None:
        self._graph_id = graph_id
        self._program = program
        self._dag = program.dag
        # 主图节点集（构造/换装时冻结）：换装据此判定「删除/改名既有
        # 节点」并拒绝；运行期动态合并的子图节点不在此列（随生成器重建）
        self._main_node_ids = frozenset(program.dag.all_ids())
        self._state = state
        self._work_dir = work_dir
        self._yaml_path = yaml_path
        # 原始入参变量（翻译产物不可逆推，恢复按原入参重翻译）
        self._input_variables = dict(input_variables or {})
        # 相对 agents 资源的解析基准（快照往返；直连 run 为原始程序目录）
        self._agents_dir_base = agents_dir_base
        self._starting_prompt = starting_prompt
        self._user_prompt_path = user_prompt_path
        self._applied_reopen_at = applied_reopen_at
        self._options = activity.init_runner_options(options or {})
        # 工作区隔离配置：未开启为 None，出生派发与目录注入据此分流
        self._workspace_config = activity.workspace_tree_config(program.config, work_dir)
        self._dag_needs_members = any(activity.node_needs_member(n) for n in self._dag.nodes)
        # 建区键序号与定时器序号：驱动生命周期内单调递增，保证不重号
        self._workspace_seq = 0
        self._timer_seq = 0
        # 步进状态（runtime-only；恢复后由调度重建）
        self._nodes: dict[str, NodeActivity] = {}
        self._last_verify_reason: dict[str, str] = {}
        self._early_outcomes: dict[str, list[Any]] = {}
        self._paused_held: list[RunNotification] = []
        self._retired_prepare_scopes: set[str] = set()
        self._agents_ready = program.agents_dir is None
        self._agents_prep_inflight = False
        self._agents_prep_failures = 0
        self._started = False
        self._group_paused = False
        self._stopping = False
        self._stop_finalized = False
        self._resume_pending = False
        self._resume_nodes: frozenset[str] | None = None
        self._recovering = False
        # 恢复/成员核对与回滚操作协调器：均经本驱动的公有面交互
        self._resume = GraphResumeController(self)
        self._rollback = GraphRollbackController(self)

    # ── 协议面 ──────────────────────────────────────────────────

    @property
    def state(self) -> GraphState:
        """节点状态机与档案（只读面）。"""
        return self._state

    @property
    def description(self) -> str:
        return self._program.description

    @property
    def dag(self) -> DAG:
        """工作流拓扑（只读面）。"""
        return self._dag

    @property
    def work_dir(self) -> Path:
        """执行工作目录（只读面）。"""
        return self._work_dir

    @property
    def agents_dir(self) -> Path | None:
        """解析后的 agents 资源目录（相对基准由程序翻译决定）。"""
        return self._program.agents_dir

    @property
    def yaml_path(self) -> Path:
        """程序 yaml 路径（快照往返用，只读面）。"""
        return self._yaml_path

    @property
    def starting_prompt(self) -> str | None:
        """创建期提示词（列表展示用，只读面）。"""
        return self._starting_prompt

    @property
    def variables(self) -> dict[str, Any]:
        """原始入参变量（快照往返用）。"""
        return dict(self._input_variables)

    @property
    def prompt_fallback(self) -> str:
        """YAML 归一并渲染后的 OP（创建期提示词缺省值）。"""
        return self._program.variables.get("OP", "")

    @property
    def workspace_config(self) -> WorkspaceTreeConfig | None:
        """工作区隔离配置（未开启为 None；回滚受理面据此拒绝文件回滚）。"""
        return self._workspace_config

    @property
    def maintenance_paused(self) -> bool:
        """处于暂停维护期（已暂停且无待处理的恢复）：只推进回滚链，不调度、不建工作区。"""
        return self._group_paused and not self._resume_pending

    @property
    def active_nodes(self) -> dict[str, NodeActivity]:
        """当前处于活动期的节点表（供恢复协调器读取与更新）。"""
        return self._nodes

    @property
    def _model(self) -> Any:
        return self._options.get("model")

    @_model.setter
    def _model(self, value: Any) -> None:
        self._options["model"] = value

    @property
    def _provider_index(self) -> Any:
        return self._options.get("provider_index")

    @_provider_index.setter
    def _provider_index(self, value: Any) -> None:
        self._options["provider_index"] = value

    @property
    def _model_pinned(self) -> bool:
        return bool(self._options.get("model_pinned", False))

    @_model_pinned.setter
    def _model_pinned(self, value: bool) -> None:
        self._options["model_pinned"] = bool(value)

    @staticmethod
    def cancel_timer(act: NodeActivity, actions: list[RunAction]) -> None:
        """取消节点活动上的定时器（幂等）。"""
        if act.timer_id is not None:
            actions.append(CancelTimer(timer_id=act.timer_id))
            act.timer_id = None
            act.timer_kind = ""

    @staticmethod
    def _verify_extra_fields(act: NodeActivity, reason: str) -> dict[str, Any]:
        """验收结论的档案附加字段（方式/成员/原因）。"""
        return {
            "verify_type": (act.verify or {}).get("verify_type"),
            "verify_session_id": act.verify_sid,
            "verify_reason": reason or "",
            **(
                {"verify_receipt": act.verify["verify_receipt"]}
                if act.verify and "verify_receipt" in act.verify
                else {}
            ),
        }

    def decide(self, world: RunWorld, notifications: Sequence[RunNotification]) -> list[RunAction]:
        """消费通知、产出动作：先复位组恢复，再消费通知、调度就绪、评估终局。

        暂停期的维护 decide 只推进节点回滚链与落账回执：不调度、不复位
        成员、不评估终局，图状态保持暂停。
        """
        prior_state = self._state.snapshot()
        actions: list[RunAction] = []
        # 整轮批式提交：轮内全部字段变更合并为轮末一次 checkpoint
        with self._state.batch():
            if self.maintenance_paused:
                for note in notifications:
                    self._consume_paused(note, world, actions)
                self._rollback.advance(actions)
                self._rollback.complete_paused()
                return self._persist_before_actions(prior_state, actions)
            if self._resume_pending:
                # 组恢复的复位需要 world 核对成员存活与运行态，落在 decide 内做
                self._resume_pending = False
                self._group_paused = False
                recovering, self._recovering = self._recovering, False
                resume_nodes, self._resume_nodes = self._resume_nodes, None
                self._resume.apply_group_resume(
                    world, actions, recovering=recovering, resume_nodes=resume_nodes
                )
            if not self._stopping and not self._group_paused:
                self._resume.stop_duplicate_members(world, actions)
            # 暂停期滞留的回执先于本轮通知处理（保序：滞留者更早到达）
            held, self._paused_held = self._paused_held, []
            for note in (*held, *notifications):
                self._consume(note, world, actions)
            if self._stopping:
                if not self._stop_finalized:
                    self._stop_finalized = True
                    self._resume.finalize_stop(actions)
                return self._persist_before_actions(prior_state, actions)
            if self._group_paused:
                return self._persist_before_actions(prior_state, actions)
            if not self._started:
                self._started = True
                self._state.set_graph_status("running")
                self.emit_graph_event(actions, "graph_started")
            self._rollback.advance(actions)
            actions.extend(self._schedule(world))
            # 就绪节点启动会改变图状态；本轮返回前与节点档案保持一致。
            self.sync_graph_status(actions)
            actions.extend(self._maybe_finish(world))
            # 终局评估可能传播失败跳过：重建相操作的收尾判定放在其后，
            # 同轮终态化（skipped/failed）不悬挂到下一轮
            self._rollback.complete_rebuilding()
            return self._persist_before_actions(prior_state, actions)

    def prepare_recovery(
        self,
        *,
        running: bool,
        reopened_at: str | None = None,
        paused: bool = False,
    ) -> None:
        """显式重开检查整图；普通崩溃仅恢复被中断的 running 节点。

        paused 为真表示持久化状态处于暂停档：恢复驱动的暂停语境，暂停轮的
        维护 decide 据此走只推进回滚链的分支，不调度、不复位成员。
        """
        self._rollback.demote_for_recovery()
        self._paused_held.clear()
        self._group_paused = paused
        if not running:
            return
        if reopened_at and reopened_at != self._applied_reopen_at:
            self._applied_reopen_at = reopened_at
            self._resume_nodes = None
            self._resume_pending = True
            self._recovering = True
            self._stopping = False
            self._stop_finalized = False
        elif self._state.interrupted_nodes:
            self._resume_nodes = self._state.interrupted_nodes
            self._resume_pending = True
            self._recovering = True
        else:
            return
        # 恢复的是已启动过的 run：首轮 decide 的 _apply_group_resume 已发
        # graph_resumed，再补 graph_started 会把同一次续跑描述成两段启动
        self._started = True

    def on_control(self, control: ControlNotification) -> list[RunAction]:
        """控制受理反应：暂停即时落图状态（可返回事件动作），复位/停止记标记待 decide。"""
        if control.kind is ControlKind.PAUSED:
            self._group_paused = True
            # 有失败节点时保持 failed（并行一个暂停一个失败必须标 failed）
            status = "failed" if self._state.has_failed() else "paused"
            snap = self._state.snapshot()
            actions: list[RunAction] = []
            # 墙钟定时器不随暂停冻结：成员定时器取消、恢复对账时全额重挂，
            # 否则暂停时长吃掉超时预算、滞留 TimerFired 恢复后被当活超时；
            # 进程定时器所属进程已被组杀，同样作废
            for act in self._nodes.values():
                self.cancel_timer(act, actions)
            if status != snap.get("status"):
                self._state.set_graph_status(status)
                if status == "failed":
                    self.emit_graph_event(actions, "graph_failed", failed=self._failed_node_ids())
                else:
                    self.emit_graph_event(actions, "graph_paused")
            return self._persist_before_actions(snap, actions)
        if control.kind is ControlKind.RESUMED:
            self._resume_nodes = None
            self._resume_pending = True
        elif control.kind is ControlKind.STOPPED:
            self._stopping = True
        return []

    def projection(self) -> dict[str, Any]:
        """带 schema_version 的状态投影（详情/状态端点透传）。"""
        from workflow_controller.plugins.graph.projection import build_projection

        return build_projection(
            self._state.snapshot(),
            self._dag,
            workflow=self._state.workflow,
            description=self._program.description,
            work_dir=str(self._work_dir),
            model=self._options.get("model"),
            provider_index=self._options.get("provider_index"),
        )

    def reconcile_projection(
        self,
        world: RunWorld,
    ) -> tuple[dict[str, Any], bool, list[RunAction]]:
        """详情读取时核对已消失的运行成员，沿 Run 串行通道保存修正。

        修正迁移照常产事件（node_state/node_history/graph_*/projection_updated）
        并随返回值交宿主派发：读路径不在事件流里静默改状态。
        """
        changed, actions = self._resume.reconcile_projection(world)
        return self.projection(), changed, actions

    def snapshot(self) -> dict[str, Any]:
        """不透明状态 blob：节点档案 + 运行配置 + 程序定位，恢复的完整输入。"""
        snap = self._state.snapshot()
        return {
            "schema_version": 1,
            "graph_id": snap.get("graph_id"),
            "status": snap.get("status"),
            "workflow": self._state.workflow,
            "description": self._program.description,
            "yaml_path": str(self._yaml_path),
            "work_dir": str(self._work_dir),
            "agents_dir_base": (str(self._agents_dir_base) if self._agents_dir_base else None),
            "variables": self._input_variables,
            "starting_prompt": self._starting_prompt,
            "user_prompt_path": str(self._user_prompt_path) if self._user_prompt_path else None,
            "applied_reopen_at": self._applied_reopen_at,
            # 未设置项不落键：键集即「已显式配置」的事实
            "options": {k: v for k, v in self.runtime_options().items() if v is not None},
            "workspace_seq": self._workspace_seq,
            "state": {
                "nodes": snap.get("nodes", {}),
                "rollbacks": snap.get("rollbacks", {}),
                "rollback_edges": snap.get("rollback_edges", []),
                "retired_instances": snap.get("retired_instances", {}),
                "operations": snap.get("operations", {}),
                "gen_high_water": snap.get("gen_high_water", 0),
            },
            "pending_timers": [],
        }

    def resume_workspace_seq(self, value: int) -> None:
        """恢复快照里的建区序号：重开后的动作号/作用域键不与既有账撞号。"""
        self._workspace_seq = max(self._workspace_seq, int(value))

    def bind_checkpoint(self, emit: Callable[[PersistDriverState], None]) -> None:
        """通过宿主动作端口同步提交节点状态，不直接接触存储。"""
        self._state.bind_checkpoint(lambda: emit(PersistDriverState(blob=self.snapshot())))

    def handle_world_op(
        self,
        world: RunWorld,
        op: str,
        args: Mapping[str, Any],
    ) -> tuple[dict[str, Any], bool, list[RunAction]]:
        """应答通道操作：投影核对走 world 面；换装与回滚登记改变驱动状态。

        返回的 changed 标记驱动状态已变（换装定义、登记回滚操作），宿主
        据此补落快照；暂停轮还以它为维护 decide 的触发源。
        """
        if op == "reconcile_projection":
            return self.reconcile_projection(world)
        result = self.handle_op(op, args)
        if op == "reload_definition":
            event = EmitEvent(
                event_type="definition_reloaded",
                data={
                    "workflow": result.get("workflow"),
                    "added_nodes": list(result.get("added_nodes") or []),
                    "removed_nodes": list(result.get("removed_nodes") or []),
                    "rollback_operation_id": result.get("rollback_operation_id"),
                    "yaml_path": str(self._yaml_path),
                },
            )
            return result, True, [event]
        changed = op in ("rollback_node", "rollback_nodes")
        return result, changed, []

    # ── 组控反应 ────────────────────────────────────────────────

    def handle_op(self, op: str, args: Mapping[str, Any]) -> dict[str, Any]:
        """驱动自定义操作：reload 重读运行配置，update_model 切换模型，rollback_node/get_operation 服务回滚异步链，reload_definition 换装当前定义。"""
        if op == "reload":
            self.apply_runtime_config(dict(args.get("options") or {}))
            return {"reloaded": True}
        if op == "update_model":
            updates = {
                "model": args.get("model"),
                "provider_index": args.get("provider_index"),
                "model_pinned": args.get("model_pinned"),
            }
            runtime_config = {}
            for k, v in updates.items():
                if v is not None:
                    runtime_config[k] = v
            self.apply_runtime_config(runtime_config)
            return {
                "updated": True,
                "model": args.get("model"),
                "provider_index": args.get("provider_index"),
            }
        if op == "rollback_node":
            return self._rollback.rollback_node(args)
        if op == "rollback_nodes":
            return self._rollback.rollback_nodes(args)
        if op == "get_operation":
            return self._rollback.operation_status(str(args.get("operation_id") or ""))
        if op == "reload_definition":
            return self._apply_reload_definition(args)
        raise NotImplementedError(f"未知驱动操作 {op}")

    def runtime_options(self) -> dict[str, Any]:
        """当前运行配置项（快照往返与热切换共用的键集）。"""
        return dict(self._options)

    def apply_runtime_config(self, cfg: Mapping[str, Any]) -> None:
        """运行配置热切换：仅覆盖给出的键，新出生成员即时生效。"""
        for key in RUNNER_OPTION_KEYS:
            if key in cfg:
                self._options[key] = cfg[key]

    # ── 协调器宿主面（GraphRollbackController / GraphResumeController 共用公有面）──

    def has_node(self, node_id: str) -> bool:
        """节点是否在当前拓扑（含运行期合并的子图节点）。"""
        return self._dag_node(node_id) is not None

    def next_workspace_seq(self) -> int:
        """取下一个建区序号（驱动生命周期内单调递增，动作号与作用域键不重号）。"""
        self._workspace_seq += 1
        return self._workspace_seq

    def reset_node_activity(
        self, node_id: str, actions: list[RunAction], *, process_exited: bool = False
    ) -> None:
        """回滚重置节点的旧活动收尾：出表、撤定时器、作废未回执建区、结束在跑进程。

        process_exited：节点自己的进程已退出（验收失败的节点），只撤定时器。
        """
        act = self._nodes.pop(node_id, None)
        if act is not None and process_exited:
            self.cancel_timer(act, actions)
        elif act is not None:
            self._close_reset_activity(act, actions)
        self._last_verify_reason.pop(node_id, None)

    def workspace_pending_nodes(self) -> frozenset[str]:
        """建区回执未到的节点（所建作用域被废弃时随核心的失效清单一起重置）。"""
        return frozenset(nid for nid, act in self._nodes.items() if act.phase == PHASE_WORKSPACE)

    def node_workspace(self, node_id: str) -> str | None:
        """节点当前的作用域工作区路径：活动优先，回退节点档案（恢复后续跑）。"""
        act = self._nodes.get(node_id)
        if act is not None and act.workspace_path is not None:
            return act.workspace_path
        mapping = self._state.node_workspace(node_id)
        return mapping[2] if mapping is not None else None

    def backfill_workspace_mapping(self, act: NodeActivity) -> None:
        """把节点档案的作用域映射回填到重建的活动（缺了映射会跳过终态提交与集成）。"""
        mapping = self._state.node_workspace(act.node_id)
        if mapping is None:
            return
        act.workspace_scope_id, act.workspace_scope_epoch, act.workspace_path = mapping

    def arm_member_timer(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """按节点/验收配置挂成员超时定时器。"""
        node = self._dag_node(act.node_id)
        timeout: float | None = 7200.0
        if node is not None:
            if act.phase == PHASE_VERIFY_RUNNING:
                timeout = activity.resolve_timeout((node.get("acceptance") or {}).get("timeout"))
            else:
                timeout = activity.resolve_timeout(node.get("timeout"))
        if timeout is not None:
            self._arm_timer(act, TIMER_MEMBER, timeout, actions)

    def arm_verdict_timer(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """挂二次判定 agent 超时定时器。"""
        self._arm_timer(act, TIMER_VERDICT, VERDICT_FALLBACK_TIMEOUT_S, actions)

    def reset_node_for_rerun(self, node_id: str, *, keep_attempts: bool = False) -> None:
        """节点按全新执行重排；恢复中失效成员的已消耗次数仍需保留。

        ``attempts``（展示/历史计数）按 keep_attempts 决定是否保留；
        ``retries``（本续跑周期的重试预算）无论是否保留 attempt 都清零，
        让每次重跑拿到完整重试预算，同时上一次的失败原因随之失效。
        """
        self._state.set_node_status(node_id, "pending")
        self._state.clear_failure_reason(node_id)
        self._state.clear_session_id(node_id)
        self._state.clear_verify_session_id(node_id)
        self._state.reset_retries(node_id)
        self._last_verify_reason.pop(node_id, None)
        if not keep_attempts:
            self._state.reset_attempts(node_id)

    def drop_activity(self, act: NodeActivity) -> None:
        """活动出表。"""
        node_id = act.node_id
        if self._nodes.get(node_id) is act:
            self._nodes.pop(node_id, None)

    def set_node_status(self, actions: list[RunAction], node_id: str, status: str) -> None:
        """节点状态变更 + node_state 事件。"""
        self._state.set_node_status(node_id, status)
        self.emit_graph_event(actions, "node_state", node_id=node_id, status=status)

    def sync_graph_status(self, actions: list[RunAction]) -> None:
        """按全体节点状态推导并同步 graph 状态（推导在 scheduler）。"""
        status = scheduler.derive_graph_status(self._state.snapshot())
        if self._group_paused and status == "pending":
            status = "paused"
        self.set_graph_status(actions, status)

    def emit_graph_event(
        self,
        actions: list[RunAction],
        event_name: str,
        **extra: Any,
    ) -> None:
        """图事件动作 + 投影变更信号（消费端按需拉取详情）。"""
        actions.append(
            EmitEvent(
                event_type=event_name,
                data={"graph_id": self._graph_id, **extra},
            )
        )
        actions.append(
            EmitEvent(
                event_type="projection_updated",
                data={"graph_id": self._graph_id},
            )
        )

    def set_graph_status(self, actions: list[RunAction], status: str) -> None:
        """graph 状态有变才写 + graph_{status} 事件。"""
        if status != self._state.snapshot().get("status"):
            self._state.set_graph_status(status)
            extra: dict[str, Any] = {}
            if status == "failed":
                extra["failed"] = self._failed_node_ids()
            self.emit_graph_event(actions, f"graph_{status}", **extra)

    def emit_node_history(
        self,
        actions: list[RunAction],
        node_id: str,
        status: str,
        *,
        attempt: int | None = None,
        failure_reason: str | None = None,
        verify: dict[str, Any] | None = None,
    ) -> None:
        """节点尝试档案事件动作（运行中事件附本代 scope_start 检查点引用）。"""
        payload = activity.build_node_history_payload(
            self._graph_id,
            self._state,
            node_id,
            status,
            attempt=attempt,
            failure_reason=failure_reason,
            verify=verify,
        )
        actions.append(EmitEvent(event_type="node_history", data=payload))

    def _persist_before_actions(
        self,
        prior_state: dict[str, Any],
        actions: list[RunAction],
    ) -> list[RunAction]:
        """节点状态先落 Run 快照，再允许本轮动作产生外部副作用。

        checkpoint 钩子在位时轮末提交（batch 退出/逐次落盘）已同步写
        run_driver_state 最新槽位，动作再写一遍是热路径冗余；钩子缺席
        （直连/测试路径）时动作列表才是唯一持久化通道。
        """
        if prior_state != self._state.snapshot() and not self._state.checkpoint_bound:
            actions.insert(0, PersistDriverState(blob=self.snapshot()))
        return actions

    def _consume(self, note: RunNotification, world: RunWorld, actions: list[RunAction]) -> None:
        """按通知类型分派到对应处理面。"""
        if isinstance(note, SessionOutcomeNotification):
            self._on_outcome(note, world, actions)
        elif isinstance(note, SessionOutcomeReplayed):
            act = self._activity_by_session(note.session_id)
            if act is not None:
                if note.outcome is None:
                    self.drop_activity(act)
                    self.reset_node_for_rerun(act.node_id, keep_attempts=True)
                else:
                    self._on_outcome(
                        SessionOutcomeNotification(note.outcome),
                        world,
                        actions,
                    )
        elif isinstance(note, SessionActivated):
            self._on_activated(note, world, actions)
        elif isinstance(note, ProcessOutput):
            self._on_proc_output(note)
        elif isinstance(note, ProcessExit):
            self._on_proc_exit(note, actions)
        elif isinstance(note, ArtifactRead):
            self._on_artifact(note, actions)
        elif isinstance(note, TimerFired):
            self._on_timer(note, actions)
        elif isinstance(note, ScopeWorkspacePrepared):
            self._on_workspace_prepared(note, actions)
        elif isinstance(note, ScopeAbandoned):
            self._on_workspace_abandoned(note, actions)
        elif isinstance(note, IntegrationLineRetracted):
            self._rollback.on_retracted(note, actions)
        elif isinstance(note, ScopeTerminalCommitted):
            self._on_scope_terminal_committed(note, actions)
        elif isinstance(note, ScopeIntegrated):
            self._on_scope_integrated(note, actions)
        elif isinstance(note, ScopeIntegrationRejected):
            self._on_scope_integration_rejected(note, actions)
        elif isinstance(note, WorkspaceActionFailed):
            self._on_workspace_failed(note, actions)
        elif isinstance(note, SessionControlApplied):
            self._resume.on_member_control(note, world, actions)

    def _consume_paused(
        self, note: RunNotification, world: RunWorld, actions: list[RunAction]
    ) -> None:
        """暂停期回执路由：回滚链回执由链消费，非链的同类回执滞留到 resume 后处理。

        成员事件照常消费（对齐既有暂停中 decide 的语义）；只有工作区回执
        在暂停期可能属于重试路径，提前处理会让欠账清理与 resume 后的复位
        交错，滞留到 resume 后按原序处理。
        """
        if isinstance(note, ScopeAbandoned):
            if self._rollback.on_abandoned(note, actions):
                return
        elif isinstance(note, IntegrationLineRetracted):
            if self._rollback.on_retracted(note, actions):
                return
        elif isinstance(note, WorkspaceActionFailed):
            if self._rollback.on_action_failed(note):
                return
        else:
            self._consume(note, world, actions)
            return
        self._paused_held.append(note)

    # ── 调度 ────────────────────────────────────────────────────

    def _on_activated(
        self,
        note: SessionActivated,
        world: RunWorld,
        actions: list[RunAction],
    ) -> None:
        """出生/续跑回执：换相等待、挂定时器、重放早到结局。"""
        act = self._activity_by_context(note.context)
        if act is None:
            return
        if not note.ok:
            self._on_activate_failed(act, note.error or "成员激活失败", actions)
            return
        act.session_id = note.session_id
        act.restoring_missing = False
        if act.phase in (PHASE_SPAWN, PHASE_CONTINUE):
            self._on_executor_activated(act, note, world, actions)
        elif act.phase in (PHASE_VERIFY_SPAWN, PHASE_VERIFY_CONTINUE):
            self._on_verify_activated(act, note, world, actions)
        elif act.phase == PHASE_VERDICT_SPAWN:
            act.phase = PHASE_VERDICT_RUNNING
            self._arm_timer(act, TIMER_VERDICT, VERDICT_FALLBACK_TIMEOUT_S, actions)
            self._replay_early_outcomes(act, note.session_id, world, actions)

    def _on_activate_failed(
        self,
        act: NodeActivity,
        error: str,
        actions: list[RunAction],
    ) -> None:
        """出生失败回执：按所处相位分别记执行错误或验收失败（暂停等待相归入各自侧）。"""
        if act.restoring_missing:
            self.drop_activity(act)
            self.reset_node_for_rerun(act.node_id, keep_attempts=True)
            return
        if act.phase in (PHASE_SPAWN, PHASE_CONTINUE, PHASE_PAUSED_WAIT):
            act.executor_error = f"agent session 出生失败: {error}"
            self._after_executor(act, actions)
        elif act.phase in (
            PHASE_VERIFY_SPAWN,
            PHASE_VERIFY_CONTINUE,
            PHASE_VERIFY_PAUSED_WAIT,
        ):
            self._conclude_verify(act, False, f"验收 agent 出生失败: {error}", actions)
        elif act.phase == PHASE_VERDICT_SPAWN:
            self._conclude_verify(act, False, "兜底判定 agent 出生失败", actions)

    def _on_executor_activated(
        self,
        act: NodeActivity,
        note: SessionActivated,
        world: RunWorld,
        actions: list[RunAction],
    ) -> None:
        """执行侧出生回执：换 running 相、挂定时器、重放早到结局。"""
        from_continue = act.phase == PHASE_CONTINUE
        act.phase = PHASE_RUNNING
        self._state.set_node_status(act.node_id, "running", session_id=note.session_id)
        self.arm_member_timer(act, actions)
        if act.continues == 0:
            self.emit_node_history(actions, act.node_id, "running", attempt=act.attempt)
        # 秒回成员的早到结局在此重放（回执先核对、结局再分类）
        self._replay_early_outcomes(
            act,
            note.session_id,
            world,
            actions,
            skip_leading_stopped=from_continue,
        )

    def _on_verify_activated(
        self,
        act: NodeActivity,
        note: SessionActivated,
        world: RunWorld,
        actions: list[RunAction],
    ) -> None:
        """验收侧出生回执：记录验收 session、挂定时器、重放早到结局。"""
        from_continue = act.phase == PHASE_VERIFY_CONTINUE
        act.phase = PHASE_VERIFY_RUNNING
        act.verify_sid = note.session_id
        self._state.set_verify_session_id(act.node_id, note.session_id)
        self.arm_member_timer(act, actions)
        self._emit_verify_running_history(actions, act)
        self._replay_early_outcomes(
            act,
            note.session_id,
            world,
            actions,
            skip_leading_stopped=from_continue,
        )

    def _replay_early_outcomes(
        self,
        act: NodeActivity,
        session_id: str,
        world: RunWorld,
        actions: list[RunAction],
        *,
        skip_leading_stopped: bool = False,
    ) -> None:
        """重放该成员的早到结局；活动已在此间收口则剩余结局作废。

        skip_leading_stopped：续跑回执先丢内部停止产生的 stopped 结局
        （停止的旧结局不是分类输入，续跑后的新结局才是）。
        """
        early = self._early_outcomes.pop(session_id, None)
        if not early:
            return
        if skip_leading_stopped and early[0].outcome.kind == "stopped":
            early = early[1:]
        for outcome_note in early:
            if self._nodes.get(act.node_id) is not act:
                return  # 活动已收口（如秒过验收），余下结局作废
            self._on_outcome(outcome_note, world, actions)

    def _buffer_early_outcome(self, note: SessionOutcomeNotification) -> None:
        """结局入早到缓冲（有界：单成员至多 4 条、缓冲至多 64 键）。"""
        early = self._early_outcomes.setdefault(note.outcome.session_id, [])
        if len(early) < 4 and len(self._early_outcomes) < 64:
            early.append(note)

    def _on_outcome(
        self,
        note: SessionOutcomeNotification,
        world: RunWorld,
        actions: list[RunAction],
    ) -> None:
        """成员结局分类：暂停落断点、停止保断点、完成交验收。"""
        outcome = note.outcome
        act = self._activity_by_session(outcome.session_id)
        if act is None:
            # 未对上账的结局：可能是早于出生回执到达的秒回结局，入缓冲重放；
            # 无关成员的结局随缓冲上限自然淘汰
            self._buffer_early_outcome(note)
            return
        kind = outcome.kind
        if act.phase in (PHASE_CONTINUE, PHASE_VERIFY_CONTINUE):
            # 续跑中：停止产生的旧结局入缓冲，由续跑回执重放时判别
            self._buffer_early_outcome(note)
            return
        if act.phase == PHASE_STOPPING:
            self._after_executor(act, actions)
            return
        if act.phase == PHASE_VERIFY_STOPPING:
            reason = (act.verify or {}).get("verify_reason") or "验收 agent 超时"
            self._conclude_verify(act, False, reason, actions)
            return
        if kind == "paused":
            self._on_paused_outcome(act, world, outcome, actions)
            return
        if kind == "stopped":
            self._node_stopped_outcome(act, actions)
            return
        # completed / failed：session 跑完即交验收判定（失败语义由 verdict 决定）
        # 成员已终态，其定时器使命结束：先取消，防在 report/验收/兜底的
        # 换相窗口内对已完成成员误触发续跑或落假超时
        self.cancel_timer(act, actions)
        self._on_final_outcome(act, outcome, actions)

    def _on_paused_outcome(
        self,
        act: NodeActivity,
        world: RunWorld,
        outcome: Any,
        actions: list[RunAction],
    ) -> None:
        """paused 结局：节点落 stopped 断点并同步 graph 状态。"""
        # 陈旧判定以 world 为准：成员当前在跑说明暂停已被恢复超越
        info = activity.world_session(world, outcome.session_id)
        if info is not None and info.state == "running":
            return
        self.cancel_timer(act, actions)
        act.phase = PHASE_VERIFY_PAUSED_WAIT if act.phase in VERIFY_PHASES else PHASE_PAUSED_WAIT
        if self._state.status(act.node_id) != "stopped":
            self.set_node_status(actions, act.node_id, "stopped")
            self.emit_node_history(actions, act.node_id, "stopped")
        self.sync_graph_status(actions)

    def _on_final_outcome(
        self,
        act: NodeActivity,
        outcome: Any,
        actions: list[RunAction],
    ) -> None:
        """completed/failed 结局：按相位交执行收尾或验收判定。"""
        if act.phase == PHASE_RUNNING:
            act.result_digest = outcome.result_digest
            act.result_iteration = outcome.iteration
            self._after_executor(act, actions)
        elif act.phase == PHASE_VERIFY_RUNNING:
            self._judge_verify(act, outcome.result_digest or "", actions)
        elif act.phase == PHASE_VERDICT_RUNNING:
            self._conclude_verify_from_verdict(
                act,
                gates.judge_verdict_last_line(outcome.result_digest or "") is True,
                actions,
            )
        elif act.phase == PHASE_PAUSED_WAIT:
            # 暂停成员续跑后的正常结束：graph 回运行态，交验收
            self._state.set_graph_status("running")
            act.result_digest = outcome.result_digest
            act.result_iteration = outcome.iteration
            self._after_executor(act, actions)
        elif act.phase == PHASE_VERIFY_PAUSED_WAIT:
            self._state.set_graph_status("running")
            self._judge_verify(act, outcome.result_digest or "", actions)

    def _node_stopped_outcome(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """成员被停止（非暂停）：节点落 stopped 断点，不算失败。"""
        self.cancel_timer(act, actions)
        self.set_node_status(actions, act.node_id, "stopped")
        self.emit_node_history(actions, act.node_id, "stopped")
        self.sync_graph_status(actions)
        self.drop_activity(act)

    # ── 节点阶段推进 ─────────────────────────────────────────────

    def _on_proc_output(self, note: ProcessOutput) -> None:
        """进程输出流：bash 落节点档案、验收脚本留尾部。"""
        act = self._activity_by_context(note.context)
        if act is None:
            return
        if act.phase == PHASE_EXEC_PROC:
            self._state.append_output(act.node_id, note.line)
        elif act.phase == PHASE_VERIFY_PROC:
            act.verify_tail.append(note.line)

    def _on_proc_exit(self, note: ProcessExit, actions: list[RunAction]) -> None:
        """进程退出分类：执行/报告/验收三相位各自收口。"""
        context = note.context or ""
        if context == "prep:agents":
            self._on_agents_prep_exit(note)
            return
        act = self._activity_by_context(context)
        if act is None:
            return
        mark = note.exit_mark
        if act.phase == PHASE_EXEC_PROC:
            self._on_exec_proc_exit(note, act, mark, actions)
        elif act.phase == PHASE_REPORT:
            self._on_report_proc_exit(note, act, mark, actions)
        elif act.phase == PHASE_VERIFY_PROC:
            self._on_verify_proc_exit(note, act, mark, actions)

    def _on_agents_prep_exit(self, note: ProcessExit) -> None:
        """agents 软链准备退出：失败重试有界，超限后放行调度。"""
        self._agents_ready = note.returncode == 0
        self._agents_prep_inflight = False
        if not self._agents_ready:
            # 软链准备是尽力面：失败重试有界，超限后放行调度
            # （缺链的成员问题由其自身的执行失败呈现）
            self._agents_prep_failures += 1
            if self._agents_prep_failures >= 3:
                logger.warning("agents 目录准备连续失败，放行调度（无软链）")
                self._agents_ready = True

    def _on_exec_proc_exit(
        self,
        note: ProcessExit,
        act: NodeActivity,
        mark: str | None,
        actions: list[RunAction],
    ) -> None:
        """执行 bash 进程退出：组杀走断点，其余按退出码记执行错误。"""
        if mark == "plane_killed":
            self._bash_killed_outcome(act, actions)
            return
        err = activity.classify_exec_proc_error(note.returncode, mark)
        if err is not None:
            act.executor_error = err
        self._after_executor(act, actions)

    def _on_report_proc_exit(
        self,
        note: ProcessExit,
        act: NodeActivity,
        mark: str | None,
        actions: list[RunAction],
    ) -> None:
        """报告落盘进程退出：组杀不进验收，失败仅告警。"""
        if mark == "plane_killed":
            # 停止/暂停组杀落在 report 相位：报告未落盘即工作未完成，
            # 不得进验收（终局轮仍会派发残留的验收进程动作）
            self._bash_killed_outcome(act, actions)
            return
        if note.returncode != 0:
            logger.warning(
                "node %s 报告落盘失败 (exit %s)",
                act.node_id,
                note.returncode,
            )
        self._enter_verify(act, actions)

    def _on_verify_proc_exit(
        self,
        note: ProcessExit,
        act: NodeActivity,
        mark: str | None,
        actions: list[RunAction],
    ) -> None:
        """验收脚本退出：超时组杀/起动失败/正常判定三路收尾。"""
        self.cancel_timer(act, actions)
        if act.verify_kill_pending:
            act.verify_kill_pending = False
            self._conclude_verify(
                act,
                False,
                f"验收脚本超时 (exit {note.returncode})",
                actions,
            )
            return
        if mark == "plane_killed":
            self._bash_killed_outcome(act, actions)
            return
        outcome = gates.classify_process_exit(note.returncode, False, mark)
        if outcome == "spawn_failed":
            self._conclude_verify(
                act,
                False,
                f"验收脚本起动失败 (exit {note.returncode})",
                actions,
            )
            return
        out_tail = "\n".join(act.verify_tail[-5:]).strip()[-300:]
        script = (act.verify or {}).get("script", "")
        self._conclude_verify(
            act,
            outcome == "ok",
            gates.script_verify_reason(script, note.returncode, out_tail),
            actions,
        )

    def _bash_killed_outcome(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """run 键进程被组杀（暂停/停止）：不算失败，保留断点或重排重跑。"""
        if self._stopping or self._group_paused:
            self.set_node_status(actions, act.node_id, "stopped")
            self.emit_node_history(actions, act.node_id, "stopped")
            self.sync_graph_status(actions)
        else:
            # 恢复后才到达的暂停期组杀：工作未完成，重排为 pending 重跑
            self.reset_node_for_rerun(act.node_id)
            self.emit_graph_event(
                actions,
                "node_state",
                node_id=act.node_id,
                status="pending",
            )
        self.drop_activity(act)

    def _on_artifact(self, note: ArtifactRead, actions: list[RunAction]) -> None:
        """子图 yaml 读取结果：解析校验通过挂待合并，失败走执行错误。"""
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_SUB_READ:
            return
        prefixed, error = activity.parse_subgraph_artifact(note, self._state.workflow, act.node_id)
        if error is not None:
            act.executor_error = error
        else:
            act.pending_subgraph = prefixed
        self._after_executor(act, actions)

    def _on_timer(self, note: TimerFired, actions: list[RunAction]) -> None:
        """定时器到期：验收脚本组杀、兜底判定收口、成员超时续跑或判败。"""
        node_id = note.timer_id.removeprefix("t:").rsplit(":", 1)[0]
        act = self._nodes.get(node_id)
        if act is None or act.timer_id != note.timer_id:
            return
        act.timer_id = None
        kind = act.timer_kind
        act.timer_kind = ""
        if kind == TIMER_VERIFY_SCRIPT:
            act.verify_kill_pending = True
            actions.append(KillProcesses(context=f"node={node_id}/verify"))
            return
        if kind == TIMER_VERDICT:
            # 兜底 agent 超时：结论按无判定收（False），停掉兜底成员
            actions.append(AwaitSessions(ids=(act.session_id,), timeout_s=0))
            self._conclude_verify_from_verdict(act, False, actions)
            return
        self._on_member_timeout(act, actions)

    def _on_member_timeout(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """成员超时：续跑（checkpoint 语义）；预算耗尽按超时失败。"""
        act.continues += 1
        if act.continues > act.max_continues:
            detail = (
                f"({act.timer_delay_s}s x {act.continues}, continues exhausted)"
                if act.max_continues > 0
                else f"({act.timer_delay_s}s)"
            )
            error = f"agent session {act.session_id} timed out {detail}"
            if act.phase == PHASE_VERIFY_RUNNING:
                act.verify = {"verify_type": "agent", "verify_reason": error}
                act.phase = PHASE_VERIFY_STOPPING
            else:
                act.executor_error = error
                act.phase = PHASE_STOPPING
            actions.append(AwaitSessions(ids=(act.session_id,), timeout_s=0))
            return
        logger.info(
            "member session %s timed out (%ss), continuing (%d/%d)",
            act.session_id,
            act.timer_delay_s,
            act.continues,
            act.max_continues,
        )
        continue_prompt = (
            prompts.VERIFY_CONTINUE_PROMPT
            if act.phase == PHASE_VERIFY_RUNNING
            else prompts.CONTINUE_PROMPT
        )
        if act.phase == PHASE_VERIFY_RUNNING and self._json_verdict(act):
            continue_prompt = "请继续上次验收。\n" + verdicts.instructions(
                self._verdict_binding(act)
            )
        act.phase = PHASE_VERIFY_CONTINUE if act.phase == PHASE_VERIFY_RUNNING else PHASE_CONTINUE
        actions.append(
            RestartSession(
                session_id=act.session_id,
                policy=RestartPolicy.CONTINUE,
                spec_override=SessionSpec(
                    name=f"graph:{act.node_id}",
                    prompt=continue_prompt,
                    cwd=self.node_workspace(act.node_id) or str(self._work_dir),
                ),
                context_override=activity.restart_context(act),
            )
        )

    def _on_workspace_prepared(
        self, note: ScopeWorkspacePrepared, actions: list[RunAction]
    ) -> None:
        """建区回执：记录工作区映射（活动与节点档案），补发被挂起的执行出生。"""
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_WORKSPACE:
            return
        if note.scope_id in self._retired_prepare_scopes:
            self._retired_prepare_scopes.discard(note.scope_id)
            return
        act.pending_scope = None
        act.workspace_path = note.workspace_path
        act.workspace_scope_id = note.scope_id
        act.workspace_scope_epoch = note.scope_epoch
        self._state.set_node_workspace(
            act.node_id,
            note.scope_id,
            note.scope_epoch,
            note.workspace_path,
            scope_commit=note.base_commit,
        )
        self._rollback.on_workspace_ready(act.node_id, note.integration_base_commit)
        node = self._dag_node(act.node_id)
        if node is None:
            self.drop_activity(act)
            return
        ctx = self._node_context(act.node_id, act.attempt)
        member_node = node.get("task_type") == "agent" or (
            node.get("task_type") == "generator" and node.get("generator_type", "agent") != "bash"
        )
        if member_node:
            act.phase = PHASE_SPAWN
            self._spawn_member_node(node, act.node_id, ctx, act.attempt, actions)
        else:
            self._spawn_bash_node(node, act.node_id, ctx, act.attempt, actions)

    def _on_workspace_abandoned(self, note: ScopeAbandoned, actions: list[RunAction]) -> None:
        """废弃回执：回滚操作链优先（切片/失效计划落账），否则清档案补建区（重试路径）。"""
        if self._rollback.on_abandoned(note, actions):
            return
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_WORKSPACE:
            return
        self._state.clear_node_workspace(act.node_id)
        node = self._dag_node(act.node_id) or {}
        self._emit_prepare_scope(act, actions, writes=activity.node_writes(node))

    def _on_scope_terminal_committed(
        self, note: ScopeTerminalCommitted, actions: list[RunAction]
    ) -> None:
        """终态提交回执：执行态已静止落账，继续执行收尾后的推进。"""
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_TERMINAL:
            return
        node = self._dag_node(act.node_id)
        if node is None:
            self.drop_activity(act)
            return
        self._advance_after_executor(act, node, actions)

    def _on_scope_integrated(self, note: ScopeIntegrated, actions: list[RunAction]) -> None:
        """集成成功回执：节点此刻才落 passed，下游随调度解锁。"""
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_INTEGRATION:
            return
        verify = act.pass_verify
        act.pass_verify = None
        self._finish_node(act, "passed", actions, verify=verify)

    def _on_scope_integration_rejected(
        self, note: ScopeIntegrationRejected, actions: list[RunAction]
    ) -> None:
        """集成冲突回执：节点未通过，按验收失败路径处理（重试先废弃旧作用域）。"""
        act = self._activity_by_context(note.context)
        if act is None or act.phase != PHASE_INTEGRATION:
            return
        paths = ", ".join(note.conflict_paths)
        reason = f"集成冲突: {paths}" if paths else "集成冲突"
        self._fail_verify(act, reason, actions)

    def _fail_verify(self, act: NodeActivity, reason: str, actions: list[RunAction]) -> None:
        """非验收环节的失败（集成冲突/集成失败）按验收失败路径处理：重试、跳过、回滚或终局。"""
        acc = (self._dag_node(act.node_id) or {}).get("acceptance") or {}
        self._apply_verify_failure(
            act, acc, self._verify_extra_fields(act, reason), reason, actions
        )

    def _on_workspace_failed(self, note: WorkspaceActionFailed, actions: list[RunAction]) -> None:
        """工作区动作失败回执：按所处相位收尾，不降级共享目录继续跑。"""
        self._rollback.on_action_failed(note)
        act = self._activity_by_context(note.context)
        if act is None:
            return
        if act.phase == PHASE_WORKSPACE:
            verb = "建立" if note.action == "PrepareScopeWorkspace" else "废弃"
            act.executor_error = f"节点工作区{verb}失败: {note.error}"
            self._after_executor(act, actions)
            return
        if act.phase == PHASE_TERMINAL:
            self._conclude_verify(act, False, f"节点终态提交失败: {note.error}", actions)
            return
        if act.phase == PHASE_INTEGRATION:
            self._fail_verify(act, f"节点集成失败: {note.error}", actions)

    # ── 组装与工具 ──────────────────────────────────────────────

    def _schedule(self, world: RunWorld) -> list[RunAction]:
        """就绪节点调度：agents 软链先备，节点容量门内逐个起步。"""
        actions: list[RunAction] = []
        claimed = self._rollback.claimed_nodes()
        ready = [
            n
            for n in scheduler.select_ready_nodes(self._dag, self._state)
            if n["id"] not in claimed
        ]
        if not ready:
            return actions
        # 工作区隔离开启时软链必须先进基线（首个建区动作触发基线导入，
        # 之后才落的软链不会出现在任何作用域工作区），故按全图是否含
        # 成员节点把关，不限当轮就绪集
        if not self._agents_ready:
            agents_link_needed = any(activity.node_needs_member(n) for n in ready) or (
                self._workspace_config is not None and self._dag_needs_members
            )
            if agents_link_needed:
                # agent 成员出生前先备好 cwd 下的 agents 软链（opencode 发现面）
                if not self._agents_prep_inflight:
                    self._agents_prep_inflight = True
                    actions.append(
                        StartProcess(
                            cmd=activity.agents_link_command(self._program.agents_dir),
                            cwd=str(self._work_dir),
                            context="prep:agents",
                            stream=False,
                        )
                    )
                return actions
        for node in ready:
            if len(self._nodes) >= self._program.max_parallel:
                break
            actions.extend(self._start_node(node, world))
        return actions

    def _start_node(self, node: dict[str, Any], world: RunWorld) -> list[RunAction]:
        """节点起步：bash 派进程、agent 复用或新出生，attempt 记账。"""
        node_id = node["id"]
        task_type = node.get("task_type")
        actions: list[RunAction] = []
        existing_sid = (
            self._state.snapshot()["nodes"].get(node_id, {}).get("workflow_controller_session_id")
        )
        # resume 场景不增 attempts：节点已有在跑/被暂停的 session，本次走
        # 复用路径（继续同一次运行）；只有全新起 session 或 bash 才增
        member_node = task_type == "agent" or (
            task_type == "generator" and node.get("generator_type", "agent") != "bash"
        )
        resuming = member_node and activity.reusable_session(existing_sid, world) is not None
        if not resuming:
            self._state.increment_attempts(node_id)
        attempt = self._state.attempts(node_id)
        self._state.set_node_status(node_id, "running")
        self._state.clear_output(node_id)
        ctx = self._node_context(node_id, attempt)

        if task_type == "generator":
            # 已合并过（续跑/恢复）或已编排完成的 generator：直接进验收/读挂
            if self._start_merged_generator(node, node_id, ctx, attempt, actions):
                return actions
            if node.get("generator_type") == "bash":
                if self._await_node_workspace(node, node_id, attempt, actions):
                    return actions
                return self._spawn_bash_node(node, node_id, ctx, attempt, actions)

        if task_type == "bash":
            if self._await_node_workspace(node, node_id, attempt, actions):
                return actions
            return self._spawn_bash_node(node, node_id, ctx, attempt, actions)

        # agent 成员（执行器或 generator 编排）
        reused = self._reuse_member_node(node, node_id, existing_sid, attempt, world, actions)
        if reused is not None:
            return reused
        if self._await_node_workspace(node, node_id, attempt, actions):
            return actions
        self._spawn_member_node(node, node_id, ctx, attempt, actions)
        return actions

    def _await_node_workspace(
        self,
        node: dict[str, Any],
        node_id: str,
        attempt: int,
        actions: list[RunAction],
    ) -> bool:
        """开启工作区隔离且本代无在用工作区时先补工作区动作。

        节点档案残留旧作用域（重试/回滚重排）时先废弃再建新，避免旧
        作用域留 ACTIVE 无人回收；无残留直接建区。回执到达后再出生执行。
        """
        if self._workspace_config is None:
            return False
        act = self._nodes.get(node_id)
        if act is not None and act.workspace_path is not None:
            return False
        if act is None:
            act = NodeActivity(node_id=node_id, phase=PHASE_WORKSPACE, attempt=attempt)
            self._nodes[node_id] = act
        act.phase = PHASE_WORKSPACE
        stale = self._state.node_workspace(node_id)
        if stale is not None:
            act.pending_scope = None
            self._workspace_seq += 1
            actions.append(
                AbandonScope(
                    scope_id=stale[0],
                    expected_scope_epoch=stale[1],
                    # 操作号按作用域与代次定死：崩溃后重发的是同一请求，核心按它识别重放
                    client_op_id=f"abandon-{stale[0]}-e{stale[1]}",
                    context=f"node={node_id}",
                )
            )
            return True
        self._emit_prepare_scope(act, actions, writes=activity.node_writes(node))
        return True

    def _emit_prepare_scope(
        self, act: NodeActivity, actions: list[RunAction], *, writes: tuple[str, ...] = ()
    ) -> None:
        """发建区动作：键序号驱动内单调递增，保证不重号。"""
        seq = self.next_workspace_seq()
        scope_key = f"{act.node_id}-w{seq}"
        act.pending_scope = scope_key
        actions.append(
            PrepareScopeWorkspace(
                config=self._workspace_config,
                scope_key=scope_key,
                client_op_id=f"prepare-{seq}",
                scope_kind=WorkspaceScopeKind.MAIN_WRITER,
                owner_ref=act.node_id,
                writes=writes,
                context=f"node={act.node_id}",
            )
        )

    def _start_merged_generator(
        self,
        node: dict[str, Any],
        node_id: str,
        ctx: dict[str, Any],
        attempt: int,
        actions: list[RunAction],
    ) -> bool:
        """已合并/已编排的 generator 短路进验收或读挂；返回是否已收尾。"""
        merged = self._state.subgraph_node_ids(node_id)
        if not merged and not (
            node.get("_xlsx_subgraph") or self._state.subgraph_generated(node_id)
        ):
            return False
        act = NodeActivity(node_id=node_id, phase=PHASE_SUB_READ, attempt=attempt)
        # 已编排的 generator 沿用原作用域：执行与终态提交已在其中完成
        self.backfill_workspace_mapping(act)
        self._nodes[node_id] = act
        if merged:
            self._enter_verify(act, actions)
        else:
            self._dispatch_subgraph_read(node, ctx, act, actions)
        return True

    def _reuse_member_node(
        self,
        node: dict[str, Any],
        node_id: str,
        existing_sid: str | None,
        attempt: int,
        world: RunWorld,
        actions: list[RunAction],
    ) -> list[RunAction] | None:
        """agent 成员起步：复用在池成员（暂停的先续跑）；无可复用返回 None。

        复用保持原超时语义——不续跑，超时即失败（max_continues=0）。
        """
        reuse_sid = activity.reusable_session(existing_sid, world)
        act = NodeActivity(
            node_id=node_id,
            phase=PHASE_SPAWN,
            attempt=attempt,
            max_continues=int(node.get("max_session_continues", 2) or 0),
        )
        self._nodes[node_id] = act
        if reuse_sid is None:
            return None
        # 仅复用分支回填：全新执行的工作区由后续建区动作建立、回执再填映射，
        # 提前回填会让建区判定误以为工作区已在位
        self.backfill_workspace_mapping(act)
        act.max_continues = 0
        act.session_id = reuse_sid
        info = activity.world_session(world, reuse_sid)
        if info is not None and info.state != "running":
            actions.append(self._resume.resume_member_action(act, reuse_sid))
            return actions
        act.phase = PHASE_RUNNING
        self.arm_member_timer(act, actions)
        self.emit_node_history(actions, node_id, "running", attempt=attempt)
        return actions

    def _spawn_member_node(
        self,
        node: dict[str, Any],
        node_id: str,
        ctx: dict[str, Any],
        attempt: int,
        actions: list[RunAction],
    ) -> None:
        """全新 agent 成员出生（执行器或 generator 编排）。"""
        retry_ctx = ""
        if attempt > 1 and self._last_verify_reason.get(node_id):
            retry_ctx = prompts.build_retry_context(
                node,
                ctx,
                self._last_verify_reason[node_id],
            )
        prompt = prompts.build_node_prompt(
            node,
            ctx,
            "" if node.get("task_type") == "generator" else retry_ctx,
            workflow_system_prompt=self._program.config.get("system_prompt", ""),
        )
        actions.append(
            StartSession(
                spec=self._member_spec(
                    name=f"graph:{node_id}",
                    prompt=prompt,
                    agent_name=node.get("executor", ""),
                    loop_max_iter=self._options.get("max_iterations")
                    or node.get("max_iterations", 1),
                    loop_evaluator=self._options.get("evaluator") or "always_complete",
                    node_id=node_id,
                    verify=False,
                ),
                role="executor",
                context=f"node={node_id}",
            )
        )

    def _spawn_bash_node(
        self, node: dict, node_id: str, ctx: dict, attempt: int, actions: list[RunAction]
    ) -> list[RunAction]:
        """bash 节点起进程（generator 与 task 两条派发入口共用）。"""
        act = self._nodes.get(node_id)
        if act is None:
            act = NodeActivity(node_id=node_id, phase=PHASE_EXEC_PROC, attempt=attempt)
            self._nodes[node_id] = act
        act.phase = PHASE_EXEC_PROC
        workspace = self.node_workspace(node_id)
        # bash 节点无会话出生回执：派进程即本代执行起点，running 档案事件
        # 在此补发（外部超时检测的事实源；成员节点由激活回执路径发）
        self.emit_node_history(actions, node_id, "running", attempt=attempt)
        actions.append(
            StartProcess(
                cmd=render(node.get("command", "true"), ctx),
                cwd=workspace or str(self._work_dir),
                context=f"node={node_id}",
                env=activity.graph_env(self._work_dir, self._user_prompt_path, workspace),
            )
        )
        return actions

    def _dispatch_subgraph_read(
        self,
        node: dict[str, Any],
        ctx: dict[str, Any],
        act: NodeActivity,
        actions: list[RunAction],
    ) -> None:
        """读子图 yaml（ReadArtifact）：驱动文件读取的合法通道。"""
        subgraph_cfg = node.get("subgraph") or {}
        output_rel = render(subgraph_cfg.get("output", ""), ctx)
        if not output_rel:
            act.executor_error = "generator 节点缺少 subgraph.output"
            self._after_executor(act, actions)
            return
        if not self._state.subgraph_output(node["id"]):
            # 持久化实际解析的 output 路径，供恢复复用（与生成上下文一致）
            self._state.set_subgraph_output(node["id"], output_rel)
        actions.append(ReadArtifact(path=output_rel, context=f"node={node['id']}"))

    def _maybe_finish(self, world: RunWorld) -> list[RunAction]:
        """终局评估：传播失败跳过后按 graph 状态裁决 FinishRun。"""
        actions: list[RunAction] = []
        if self._nodes or self._group_paused or self._stopping:
            return actions
        while True:
            if scheduler.select_ready_nodes(self._dag, self._state):
                actions.extend(self._schedule(world))
                self.sync_graph_status(actions)
                return actions
            # 事件驱动循环不能等待下一轮空通知：同轮传播到稳定，
            # 才能让多级失败依赖后的 run_on_failure 节点出生。
            if not scheduler.propagate_failure_skips(self._dag, self._state):
                break
        self.sync_graph_status(actions)
        status = self._state.snapshot().get("status")
        if status == "failed":
            scheduler.skip_pending_on_failure(self._dag, self._state)
            actions.append(FinishRun(FinishOutcome.FAILED, summary="存在失败节点"))
        elif status == "completed":
            actions.append(FinishRun(FinishOutcome.COMPLETED))
        # paused/有 stopped 断点：不收口，等组恢复或用户控制
        return actions

    def _after_executor(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """执行阶段收尾：隔离时先过闸门落终态执行态，再按节点形态推进。"""
        node = self._dag_node(act.node_id)
        if node is None:
            self.drop_activity(act)
            return
        if act.phase == PHASE_SUB_READ:
            self._merge_or_verify(act, actions)
            return
        if (
            self._workspace_config is not None
            and act.workspace_scope_id is not None
            and act.executor_error is None
        ):
            # 执行态先静止落账（闸门内提交 + terminal 检查点），回执到达
            # 才允许验收单元出生——否则验收可能读到仍在变化的文件
            act.phase = PHASE_TERMINAL
            actions.append(
                CommitScopeTerminal(
                    scope_id=act.workspace_scope_id,
                    client_op_id=f"terminal-{self.next_workspace_seq()}",
                    context=f"node={act.node_id}",
                )
            )
            return
        self._advance_after_executor(act, node, actions)

    def _advance_after_executor(
        self, act: NodeActivity, node: dict[str, Any], actions: list[RunAction]
    ) -> None:
        """执行收尾后的推进：generator 读子图、report 落盘或直接进验收。"""
        ctx = self._node_context(act.node_id, act.attempt)
        if node.get("task_type") == "generator" and not act.executor_error:
            act.phase = PHASE_SUB_READ
            self._dispatch_subgraph_read(node, ctx, act, actions)
            return
        report_cfg = node.get("report") or {}
        if report_cfg.get("enabled"):
            act.phase = PHASE_REPORT
            actions.append(
                StartProcess(
                    cmd=activity.build_report_command(act, node, ctx, self._state.snapshot()),
                    cwd=self.node_workspace(act.node_id) or str(self._work_dir),
                    context=f"node={act.node_id}/report",
                    stream=False,
                )
            )
            return
        self._enter_verify(act, actions)

    def _merge_or_verify(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """子图读取后：通过硬校验则挂起待验收合并，随后进验收。"""
        if act.executor_error:
            self._enter_verify(act, actions)
            return
        if act.pending_subgraph:
            self._state.set_subgraph_generated(act.node_id, True)
        self._enter_verify(act, actions)

    def _enter_verify(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """验收起步：执行错误直判、脚本起进程、agent 起验收成员。"""
        node = self._dag_node(act.node_id)
        if node is None:
            self.drop_activity(act)
            return
        acc = node.get("acceptance") or {}
        if act.executor_error:
            self._conclude_verify(act, False, act.executor_error, actions)
            return
        if not acc.get("enabled", False):
            self._merge_subgraph(act)
            self._pass_node(act, actions)
            return
        ctx = self._node_context(act.node_id, act.attempt)
        if acc.get("type", "script") == "agent":
            self._spawn_verifier(act, node, acc, ctx, actions)
            return
        self._start_verify_script(act, acc, ctx, actions)

    def _spawn_verifier(
        self,
        act: NodeActivity,
        node: dict,
        acc: Mapping[str, Any],
        ctx: dict[str, Any],
        actions: list[RunAction],
    ) -> None:
        """agent 验收起步：起验收成员（提示词按节点与验收配置组装）。"""
        act.phase = PHASE_VERIFY_SPAWN
        act.verify = {"verify_type": "agent"}
        prompt = prompts.build_verifier_prompt(
            node, ctx, workflow_system_prompt=self._program.config.get("system_prompt", "")
        )
        if self._json_verdict(act):
            prompt += "\n\n" + verdicts.instructions(self._verdict_binding(act))
        actions.append(
            StartSession(
                spec=self._member_spec(
                    name=f"graph:verify:{act.node_id}",
                    prompt=prompt,
                    agent_name=acc.get("verifier", ""),
                    loop_max_iter=self._options.get("max_iterations")
                    or node.get("max_iterations", 10),
                    loop_evaluator=self._options.get("evaluator") or "feedback",
                    node_id=act.node_id,
                    verify=True,
                ),
                role="verifier",
                context=f"node={act.node_id}/verify",
            )
        )

    def _start_verify_script(
        self,
        act: NodeActivity,
        acc: Mapping[str, Any],
        ctx: dict[str, Any],
        actions: list[RunAction],
    ) -> None:
        """script 验收起步：渲染脚本、挂超时定时器、在节点工作区内起验收进程。"""
        act.phase = PHASE_VERIFY_PROC
        script = render(acc.get("script", "true"), ctx)
        act.verify = {"verify_type": "script", "script": script}
        self._arm_timer(act, TIMER_VERIFY_SCRIPT, VERIFY_SCRIPT_TIMEOUT_S, actions)
        verify_workspace = self.node_workspace(act.node_id)
        actions.append(
            StartProcess(
                cmd=script,
                cwd=verify_workspace or str(self._work_dir),
                context=f"node={act.node_id}/verify",
                env=activity.graph_env(self._work_dir, self._user_prompt_path, verify_workspace),
            )
        )

    def _json_verdict(self, act: NodeActivity) -> bool:
        """仅在显式启用结构化验收时切换判定协议。"""
        node = self._dag_node(act.node_id) or {}
        return (node.get("acceptance") or {}).get("verdict_format") == "json"

    def _verdict_binding(self, act: NodeActivity) -> dict[str, Any]:
        """绑定当前图、节点代次和具体尝试。"""
        return verdicts.binding(
            self._graph_id, self._state.gen(act.node_id), act.node_id, act.attempt
        )

    def _judge_receipt(self, act: NodeActivity, text: str, actions: list[RunAction]) -> None:
        """校验本次裁决，在相同验收会话内请求补正。"""
        expected = self._verdict_binding(act)
        receipt, errors = verdicts.parse(text, expected)
        protocol = self._state.verdict_protocol(act.node_id)
        if protocol.get("binding") != expected:
            protocol = {"binding": expected, "corrections": 0}
        act.verify = {**(act.verify or {}), "verify_type": "agent"}
        if errors:
            corrections = int(protocol.get("corrections", 0))
            sid = act.verify_sid or act.session_id
            retry = bool(sid) and corrections < verdicts.MAX_CORRECTIONS
            self._state.set_verdict_protocol(
                act.node_id,
                {
                    **protocol,
                    "errors": errors,
                    "corrections": corrections + int(retry),
                },
            )
            actions.append(
                EmitEvent(
                    event_type="verifier_verdict_rejected",
                    data={
                        **expected,
                        "verify_session_id": sid,
                        "errors": errors,
                        "correction": corrections + int(retry),
                        "will_continue": retry,
                    },
                )
            )
            if retry:
                self.cancel_timer(act, actions)
                act.phase = PHASE_VERIFY_CONTINUE
                act.session_id = sid
                act.verify_sid = sid
                actions.append(
                    RestartSession(
                        session_id=sid,
                        policy=RestartPolicy.CONTINUE,
                        spec_override=SessionSpec(
                            name=f"graph:verify:{act.node_id}",
                            prompt=verdicts.correction_prompt(expected, errors),
                            cwd=self.node_workspace(act.node_id) or str(self._work_dir),
                        ),
                        context_override=f"node={act.node_id}/verify",
                    )
                )
                return
            self._conclude_verify(
                act, False, "结构化验收裁决无效，格式补正次数已耗尽：" + "; ".join(errors), actions
            )
            return
        self._state.set_verdict_protocol(
            act.node_id,
            {
                **protocol,
                "receipt": receipt,
                "errors": [],
                "verify_session_id": act.verify_sid,
            },
        )
        act.verify["verify_receipt"] = receipt
        self._conclude_verify(
            act,
            receipt["verdict"] == "pass",
            receipt["reason"] if receipt["verdict"] == "fail" else "",
            actions,
        )

    def _judge_verify(self, act: NodeActivity, text: str, actions: list[RunAction]) -> None:
        """三级判定前两级在此；无结论起二次判定 agent 分析全文（undetermined 按失败）。"""
        act.verify_text = text
        if self._json_verdict(act):
            self._judge_receipt(act, text, actions)
            return
        verdict = gates.judge_verify_output(text)
        if verdict is None:
            act.phase = PHASE_VERDICT_SPAWN
            actions.append(
                activity.build_verdict_fallback_action(
                    graph_id=self._graph_id,
                    options=self._options,
                    work_dir=self._work_dir,
                    user_prompt_path=self._user_prompt_path,
                    workspace=self.node_workspace(act.node_id),
                    node_id=act.node_id,
                    text=text,
                )
            )
            return
        self._conclude_verify(
            act,
            verdict,
            "" if verdict else text[:MAX_FAILURE_REASON_CHARS] or "验收 agent 未输出 PASS",
            actions,
        )

    def _conclude_verify_from_verdict(
        self,
        act: NodeActivity,
        passed: bool,
        actions: list[RunAction],
    ) -> None:
        """兜底判定的收口：结论 False 时以验收输出尾部为失败原因。"""
        reason = (
            "" if passed else act.verify_text[:MAX_FAILURE_REASON_CHARS] or "验收 agent 未输出 PASS"
        )
        self._conclude_verify(act, passed, reason, actions)

    def _conclude_verify(
        self,
        act: NodeActivity,
        passed: bool,
        reason: str,
        actions: list[RunAction],
    ) -> None:
        """验收结论落账：通过合并子图并走集成定序，失败按 retry/continue/rollback/fail 去向。"""
        node = self._dag_node(act.node_id) or {}
        acc = node.get("acceptance") or {}
        verify_extra = self._verify_extra_fields(act, reason)
        self._state.clear_verify_session_id(act.node_id)
        if passed:
            self._merge_subgraph(act)
            self._last_verify_reason.pop(act.node_id, None)
            self._pass_node(act, actions, verify=verify_extra)
            return
        # 验收失败：failure_reason 只记执行阶段的错误，验收失败原因归 verify_reason
        self._apply_verify_failure(act, acc, verify_extra, reason, actions)

    def _pass_node(
        self,
        act: NodeActivity,
        actions: list[RunAction],
        verify: dict[str, Any] | None = None,
    ) -> None:
        """验收通过收尾：隔离时先进待集成相位发集成动作，回执到达才落 passed。"""
        if self._workspace_config is not None and act.workspace_scope_id is not None:
            act.phase = PHASE_INTEGRATION
            act.pass_verify = verify
            actions.append(
                IntegrateScope(
                    scope_id=act.workspace_scope_id,
                    client_op_id=f"integrate-{self.next_workspace_seq()}",
                    receipt=f"{act.node_id}/attempt-{act.attempt}/verify-passed",
                    context=f"node={act.node_id}",
                )
            )
            return
        self._finish_node(act, "passed", actions, verify=verify)

    def _apply_verify_failure(
        self,
        act: NodeActivity,
        acc: Mapping[str, Any],
        verify_extra: dict[str, Any],
        reason: str,
        actions: list[RunAction],
    ) -> None:
        """验收失败去向：retry 全新重跑 / continue 跳过 / rollback 回退 / fail 终局。"""
        self.emit_node_history(
            actions,
            act.node_id,
            "failed",
            failure_reason=act.executor_error,
            verify=verify_extra,
        )
        self._last_verify_reason[act.node_id] = reason or "acceptance failed"
        rollback_to = acc.get("rollback_to", "") or ""
        verdict = gates.retry_or_exhaust(
            self._state.retries(act.node_id) + 1,
            int(acc.get("max_retries", 0) or 0),
            acc.get("on_exhaust", "stop"),
            rollback_to,
            self._state.rollback_left(
                act.node_id,
                rollback_to,
                self._program.rollback_budget,
            ),
        )
        self._apply_failure_verdict(act, verdict, rollback_to, verify_extra, reason, actions)

    def _apply_failure_verdict(
        self,
        act: NodeActivity,
        verdict: str,
        rollback_to: str,
        verify_extra: dict[str, Any],
        reason: str,
        actions: list[RunAction],
    ) -> None:
        """按判定迁移节点：retry 重跑 / continue 跳过 / rollback 回退 / fail 终局。"""
        if verdict == "retry":
            # 重试：清 session id，下一轮全新执行；本轮终态成员一并回收
            self._state.increment_retries(act.node_id)
            self._discard_finished_members(act, actions)
            self._state.clear_session_id(act.node_id)
            self._state.clear_failure_reason(act.node_id)
            self.set_node_status(actions, act.node_id, "pending")
            self.drop_activity(act)
            return
        if verdict == "continue":
            self._state.set_failure_reason(act.node_id, reason)
            self.set_node_status(actions, act.node_id, "skipped")
            self.sync_graph_status(actions)
            self._discard_finished_members(act, actions)
            self.drop_activity(act)
            return
        if verdict == "rollback":
            self._state.set_node_status(act.node_id, "failed")
            self._state.set_failure_reason(act.node_id, reason)
            self._rollback.apply_acceptance_rollback(
                rollback_to,
                act.node_id,
                self._state.gen(act.node_id),
                actions,
            )
            self.drop_activity(act)
            return
        self._finish_node(act, "failed", actions, verify=verify_extra, reason=reason)

    def _finish_node(
        self,
        act: NodeActivity,
        status: str,
        actions: list[RunAction],
        verify: dict[str, Any] | None = None,
        reason: str | None = None,
    ) -> None:
        """节点终态收口：状态、档案事件与 graph 同步。"""
        self.cancel_timer(act, actions)
        self._state.set_node_status(act.node_id, status)
        if reason:
            self._state.set_failure_reason(act.node_id, reason)
        self.emit_node_history(actions, act.node_id, status, verify=verify)
        self.set_node_status(actions, act.node_id, status)
        self.sync_graph_status(actions)
        if status in ("passed", "failed"):
            self._discard_finished_members(act, actions)
        self.drop_activity(act)

    # ── 当前定义换装 ────────────────────────────────────────────

    def _apply_reload_definition(self, args: Mapping[str, Any]) -> dict[str, Any]:
        """暂停时换装定义，按已完成的回滚回执移除被替换的主图节点。"""
        if not self.maintenance_paused:
            if self._resume_pending:
                raise ValueError("暂停中的 run 正在恢复，暂不能重载定义（请等恢复完成后再暂停）")
            raise ValueError("运行中的 run 不允许重载定义（仅暂停态受理，请先暂停）")
        program = args.get("program")
        if not isinstance(program, translator.GraphProgram):
            raise ValueError("reload_definition payload 缺少程序翻译产物")

        operation_id = args.get("rollback_operation_id")
        receipt = None
        if operation_id is not None:
            if not isinstance(operation_id, str) or not operation_id.strip():
                raise ValueError("rollback_operation_id 需为非空字符串")
            receipt = self._rollback.reload_receipt(operation_id)
        live = self._state.snapshot()["nodes"]
        untouched = {
            node_id
            for node_id, info in live.items()
            if info["status"] == "pending"
            and not info["attempts"]
            and not info.get("workspace_scope_id")
            and node_id not in self._nodes
        }
        # 零状态可丢的主图节点（pending/零尝试/无作用域）无需回执即可删除：
        # 它们从未执行、无副作用；已执行过的节点仍需先回滚（回滚后才变 untouched）。
        generation = self._state.max_gen()
        removable = frozenset(
            node_id for node_id in untouched if not live[node_id].get("subgraph_node_ids")
        )

        new_ids, new_workspace_config = activity.validate_reload_definition(
            program,
            self._main_node_ids,
            self._work_dir,
            self._workspace_seq,
            self._workspace_config,
            removable=removable,
        )
        removed = sorted(self._main_node_ids - new_ids)
        added = sorted(new_ids - self._main_node_ids)
        if collisions := sorted(set(added) & live.keys()):
            raise ValueError("新主图节点与既有子图节点同名：" + "、".join(collisions))

        # 先在候选 DAG 上恢复保留的子图。校验失败时，原定义与状态都还未改动。
        subgraphs = {}
        for generator_id, prefixed in args.get("subgraph_plans") or ():
            program.dag.add_nodes(prefixed, parent_node_id=generator_id)
            subgraphs[generator_id] = subgraph_topology(prefixed)
        if receipt:
            # 已消费过旧输入的保留节点，需先回滚才能接上不同的依赖。
            old_edges, new_edges = set(self._dag.edges), set(program.dag.edges)
            blocked = sorted(
                {target for _, target in old_edges ^ new_edges} & (live.keys() - untouched)
            )
            if blocked:
                raise ValueError("候选定义改变了尚未重置的节点依赖：" + "、".join(blocked))

        agents_dir_before = self._program.agents_dir
        yaml_path = args.get("yaml_path")
        if yaml_path:
            self._yaml_path = Path(str(yaml_path))
        agents_base = args.get("agents_dir_base")
        self._agents_dir_base = Path(str(agents_base)) if agents_base else None
        self._program = program
        self._dag = program.dag
        self._main_node_ids = frozenset(new_ids)
        self._workspace_config = new_workspace_config
        self._dag_needs_members = any(activity.node_needs_member(n) for n in self._dag.nodes)
        if program.agents_dir != agents_dir_before:
            # agents 资源目录变化：软链预备作废重备（同目录时已备软链继续可用）
            self._agents_ready = program.agents_dir is None
            self._agents_prep_inflight = False
        self._state.apply_reloaded_definition(removed, added, generation, subgraphs)
        logger.info(
            "graph %s definition reloaded: %d main nodes (+%d, -%d)",
            self._graph_id,
            len(new_ids),
            len(added),
            len(removed),
        )
        return {
            "reloaded": True,
            "workflow": program.workflow,
            "added_nodes": added,
            "removed_nodes": removed,
            "rollback_operation_id": operation_id,
            "node_count": len(new_ids),
        }

    def _merge_subgraph(self, act: NodeActivity) -> None:
        """验收通过后把子图节点合并进父图 DAG/state（继承父 generator 当前 gen）。"""
        if not act.pending_subgraph:
            return
        prefixed = act.pending_subgraph
        act.pending_subgraph = None
        activity.merge_subgraph_into_state(self._state, self._dag, act.node_id, prefixed)

    def _node_context(self, node_id: str, attempt: int) -> dict[str, Any]:
        """节点本次尝试的渲染上下文：工作流变量 + 节点 id + attempt。"""
        return {**self._program.variables, "node_id": node_id, "attempt": str(attempt)}

    def _member_spec(
        self,
        *,
        name: str,
        prompt: str,
        agent_name: str,
        loop_max_iter: int,
        loop_evaluator: str,
        node_id: str,
        verify: bool,
    ) -> SessionSpec:
        """成员出生规格组装（提示词/agent 绑定/loop 配置/溯源与 reviewer）。"""
        return activity.build_member_spec(
            graph_id=self._graph_id,
            options=self._options,
            work_dir=self._work_dir,
            user_prompt_path=self._user_prompt_path,
            workspace=self.node_workspace(node_id),
            name=name,
            prompt=prompt,
            agent_name=agent_name,
            loop_max_iter=loop_max_iter,
            loop_evaluator=loop_evaluator,
            node_id=node_id,
            verify=verify,
        )

    def _dag_node(self, node_id: str) -> dict | None:
        """DAG 节点安全查找（子图废弃等竞态下可能缺席）。"""
        try:
            return self._dag.get_node(node_id)
        except KeyError:
            return None

    def _activity_by_context(self, context: str | None) -> NodeActivity | None:
        """按 context 标签定位活动（node={id} 及其派生相位）。"""
        if not context or not context.startswith("node="):
            return None
        node_id = context.removeprefix("node=").split("/", 1)[0]
        return self._nodes.get(node_id)

    # ── 状态与事件 ──────────────────────────────────────────────

    def _activity_by_session(self, session_id: str) -> NodeActivity | None:
        """按成员 session 定位活动。"""
        for act in self._nodes.values():
            if act.session_id == session_id:
                return act
        return None

    def _arm_timer(
        self,
        act: NodeActivity,
        kind: str,
        delay_s: float,
        actions: list[RunAction],
    ) -> None:
        """挂定时器并记录用途与时长（超时反馈文案用；id 带序号一次一换）。"""
        self._timer_seq += 1
        act.timer_id = f"t:{act.node_id}:{self._timer_seq}"
        act.timer_kind = kind
        act.timer_delay_s = delay_s
        actions.append(ArmTimer(timer_id=act.timer_id, delay_s=delay_s))

    # ── 只读面（plugin 消费）────────────────────────────────────

    def _close_reset_activity(self, act: NodeActivity, actions: list[RunAction]) -> None:
        """回滚重置节点的旧活动收尾：撤定时器、作废未回执建区、非暂停态结束在跑 bash 进程。"""
        self.cancel_timer(act, actions)
        if act.pending_scope is not None:
            self._retired_prepare_scopes.add(act.pending_scope)
        context = PROCESS_CONTEXTS.get(act.phase)
        if context is not None and not self._group_paused:
            actions.append(KillProcesses(context=context.format(node_id=act.node_id)))

    def _discard_finished_members(
        self,
        act: NodeActivity,
        actions: list[RunAction],
    ) -> None:
        """释放节点结束成员的内存副本（只清内存池，持久行与 Run 归属保留）。"""
        actions.extend(activity.discard_session_actions(self._state.snapshot(), act))

    def _failed_node_ids(self) -> list[str]:
        """当前处于 failed 的拓扑节点。"""
        return [nid for nid in self._dag.all_ids() if self._state.status(nid) == "failed"]

    def _emit_verify_running_history(
        self,
        actions: list[RunAction],
        act: NodeActivity,
    ) -> None:
        """验收进行中的执行记录：前端节点历史立即出现验收会话入口。"""
        self.emit_node_history(
            actions,
            act.node_id,
            "running",
            attempt=act.attempt,
            verify={
                "verify_type": "agent",
                "verify_session_id": act.session_id,
                "verify_reason": "验收中…",
            },
        )
