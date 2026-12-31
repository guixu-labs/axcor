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

"""节点活动模型与阶段常量：驱动无副作用的配置解析、成员与进程动作规格组装。

只做纯计算（读配置、读 world、组装规格与命令），不发动作、不改状态；
阶段常量与活动记录供引擎、回滚链与恢复协调器共用。
"""

from __future__ import annotations

import json
import logging
import shlex
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from workflow_controller.config.bootstrap import DEFAULT_TASK_GOAL
from workflow_controller.config.settings import LoopConfig
from workflow_controller.plugin.run_driver import (
    DiscardSession,
    SessionSpec,
    StartSession,
)
from workflow_controller.plugin.workspace import RebuildScriptDecl, WorkspaceTreeConfig
from workflow_controller.plugins.graph import translator
from workflow_controller.plugins.graph.driver import gates, prompts
from workflow_controller.plugins.graph.driver.dag import (
    prefix_subgraph_nodes,
    subgraph_topology,
)
from workflow_controller.plugins.graph.driver.scheduler import validate_subgraph_config

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from workflow_controller.plugin.run_driver import (
        ArtifactRead,
        RunAction,
        RunWorld,
    )
    from workflow_controller.plugins.graph.driver.dag import DAG
    from workflow_controller.plugins.graph.driver.state import GraphState
    from workflow_controller.plugins.graph.translator import GraphProgram

logger = logging.getLogger(__name__)
# ── 活动模型、阶段常量与运行配置键 ────────────────────────────

# 验收脚本与判定回退 agent 的执行超时上界
VERIFY_SCRIPT_TIMEOUT_S = 300.0
VERDICT_FALLBACK_TIMEOUT_S = 180.0

# 运行配置项键集：构造入参与驱动快照 options 共用，防两处键漂移
RUNNER_OPTION_KEYS = (
    "runtime",
    "cli_wrapper",
    "model",
    "reviewer_enabled",
    "reviewer_model",
    "reviewer_provider_index",
    "evaluator",
    "max_iterations",
    "reviewer_thinking_enabled",
    "reviewer_thinking_budget_tokens",
    "reviewer_max_tokens",
    "system_prompt",
    "reviewer_task_goal",
    "provider_index",
    "model_pinned",
)

# 节点活动阶段：建区等待 → 执行（bash 进程 / agent 成员）→ 终态提交等待 →
# 子图读取 → 报告落盘 → 验收 → 集成等待
PHASE_WORKSPACE = "workspace"
PHASE_EXEC_PROC = "exec_proc"
PHASE_SPAWN = "spawn"
PHASE_RUNNING = "running"
PHASE_CONTINUE = "continue"
PHASE_STOPPING = "stopping"
PHASE_PAUSED_WAIT = "paused_wait"
PHASE_TERMINAL = "terminal"
PHASE_SUB_READ = "sub_read"
PHASE_REPORT = "report"
PHASE_VERIFY_PROC = "verify_proc"
PHASE_VERIFY_SPAWN = "verify_spawn"
PHASE_VERIFY_RUNNING = "verify_running"
PHASE_VERIFY_CONTINUE = "verify_continue"
PHASE_VERIFY_STOPPING = "verify_stopping"
PHASE_VERIFY_PAUSED_WAIT = "verify_paused_wait"
PHASE_VERDICT_SPAWN = "verdict_spawn"
PHASE_VERDICT_RUNNING = "verdict_running"
PHASE_INTEGRATION = "integration"

VERIFY_PHASES = frozenset(
    {
        PHASE_VERIFY_PROC,
        PHASE_VERIFY_SPAWN,
        PHASE_VERIFY_RUNNING,
        PHASE_VERIFY_CONTINUE,
        PHASE_VERIFY_STOPPING,
        PHASE_VERIFY_PAUSED_WAIT,
        PHASE_VERDICT_SPAWN,
        PHASE_VERDICT_RUNNING,
    }
)

# 定时器用途（同节点同时至多一个定时器，按阶段区分语义）
TIMER_MEMBER = "member"
TIMER_VERIFY_SCRIPT = "verify_script"
TIMER_VERDICT = "verdict"

# bash 进程相位 → 进程上下文：回滚重置节点活动时据此结束在跑进程
PROCESS_CONTEXTS = {
    PHASE_EXEC_PROC: "node={node_id}",
    PHASE_REPORT: "node={node_id}/report",
    PHASE_VERIFY_PROC: "node={node_id}/verify",
}


@dataclass
class NodeActivity:
    """单节点一次编排的活动记录：等待中的成员/进程/产物与阶段事实。"""

    node_id: str
    phase: str
    attempt: int
    session_id: str | None = None
    verify_sid: str | None = None
    proc_id: str | None = None
    timer_id: str | None = None
    timer_kind: str = ""
    timer_delay_s: float = 0.0
    max_continues: int = 2
    continues: int = 0
    executor_error: str | None = None
    result_digest: str | None = None
    result_iteration: int | None = None
    pending_subgraph: list[dict] | None = None
    verify: dict[str, Any] | None = None
    verify_text: str = ""
    verify_tail: list[str] = field(default_factory=list)
    verify_kill_pending: bool = False
    restoring_missing: bool = False
    # 节点作用域工作区映射：建区回执回填，executor/verifier 共用
    workspace_path: str | None = None
    workspace_scope_id: str | None = None
    workspace_scope_epoch: int = 0
    # 已发出但回执未到的建区键：节点被重置时据此作废迟到的建区回执
    pending_scope: str | None = None
    # 验收通过但集成未回执期间暂存的通过档案字段
    pass_verify: dict[str, Any] | None = None


def pick_runner_options(src: Mapping[str, Any]) -> dict[str, Any]:
    """按键集提取非 None 运行配置项。"""
    return {k: src[k] for k in RUNNER_OPTION_KEYS if src.get(k) is not None}


def init_runner_options(options: Mapping[str, Any]) -> dict[str, Any]:
    """构造期运行配置入账：键集内未给出的项记 None，model_pinned 记 bool。"""
    opts = {k: options.get(k) for k in RUNNER_OPTION_KEYS}
    opts["model_pinned"] = bool(options.get("model_pinned", False))
    return opts


def resolve_timeout(raw: Any, default: float = 7200.0) -> float | None:
    """解析节点或验收超时配置；非正值返回 None 表示关闭超时。"""
    if raw is None:
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return default
    return value if value > 0 else None


def workspace_tree_config(
    config: Mapping[str, Any],
    work_dir: Path,
) -> WorkspaceTreeConfig | None:
    """从工作流配置解析工作区隔离配置；未开启或兼容模式返回 None。"""
    traceback_cfg = config.get("traceback")
    if not isinstance(traceback_cfg, dict) or not traceback_cfg.get("enabled"):
        return None
    if traceback_cfg.get("mode", "workspace") != "workspace":
        return None
    workspace_cfg = traceback_cfg.get("workspace") or {}
    claims_cfg = traceback_cfg.get("claims") or {}
    manifest_cfg = workspace_cfg.get("manifest") or {}
    rebuild_decls: dict[str, RebuildScriptDecl] = {}
    for pathspec, decl in (manifest_cfg.get("rebuild_scripts") or {}).items():
        if isinstance(decl, dict):
            rebuild_decls[str(pathspec)] = RebuildScriptDecl(
                cmd=str(decl.get("cmd", "")),
                verify=str(decl.get("verify", "")),
            )
    return WorkspaceTreeConfig(
        root_dir=str(work_dir),
        conflict_policy=str(workspace_cfg.get("conflict_policy", "git_merge")),
        retain_after_merge=bool(workspace_cfg.get("retain_after_merge", False)),
        claims_enforce=bool(claims_cfg.get("enforce", False)),
        merge=tuple(str(p) for p in manifest_cfg.get("merge") or ()),
        writer_local=tuple(str(p) for p in manifest_cfg.get("writer_local") or ()),
        shared_readonly=tuple(str(p) for p in manifest_cfg.get("shared_readonly") or ()),
        shared_exclusive=tuple(str(p) for p in manifest_cfg.get("shared_exclusive") or ()),
        external=tuple(str(p) for p in manifest_cfg.get("external") or ()),
        rebuild_scripts=rebuild_decls,
    )


def node_writes(node: Mapping[str, Any]) -> tuple[str, ...]:
    """节点声明的写路径 glob（claims 软预检登记面）。"""
    writes = node.get("writes")
    if not isinstance(writes, list):
        return ()
    return tuple(str(item) for item in writes if str(item))


def node_needs_member(node: dict) -> bool:
    """节点执行或验收是否要出生 agent 成员（决定 agents 软链是否先备）。"""
    acc = node.get("acceptance") or {}
    if node.get("task_type") == "agent":
        return True
    if node.get("task_type") == "generator":
        return node.get("generator_type", "agent") != "bash"
    return bool(acc.get("enabled")) and acc.get("type", "script") == "agent"


def naturally_finished(member: Any) -> bool:
    """成员是否以正常终结原因结束循环。"""
    return member.stop_reason in ("evaluator_complete", "reviewer_complete", "max_iterations")


def _user_paused(member: Any) -> bool:
    """成员是否停在可续跑的用户暂停断点。"""
    return member is not None and member.state == "idle" and member.stop_reason == "user_pause"


def resumable_member(member: Any) -> bool:
    """成员可续跑：仍在运行，或停在可续跑的用户暂停断点。"""
    return (member is not None and member.state == "running") or _user_paused(member)


def world_session(world: RunWorld, session_id: str | None) -> Any:
    """world 里查成员事实（无则 None）。"""
    if not session_id:
        return None
    for info in world.sessions:
        if info.session_id == session_id:
            # 归属行仍在但池中已无此成员时，RunWorld 只有空 state；
            # 这不是可续跑的 session 事实。
            return info if info.state else None
    return None


def reusable_session(existing_sid: str | None, world: RunWorld) -> str | None:
    """可复用成员判定：在池且运行中或暂停待续（resume_if_paused 的适用面）。"""
    if not existing_sid:
        return None
    info = world_session(world, existing_sid)
    return existing_sid if resumable_member(info) else None


def resume_reconcile_target(
    act: NodeActivity | None,
    info: Mapping[str, Any],
) -> tuple[bool, Any]:
    """组恢复核对的目标成员：验收侧用活动记录成员，执行侧用档案绑定。"""
    verify_sid = info.get("verify_session_id")
    verify_side = (act is not None and act.phase in VERIFY_PHASES) or (
        act is None and bool(verify_sid)
    )
    if act is not None and verify_side and act.session_id:
        return verify_side, act.session_id
    if verify_side:
        return verify_side, verify_sid
    return verify_side, info.get("workflow_controller_session_id")


def duplicate_phase_sessions(
    snapshot: Mapping[str, Any],
    world: RunWorld,
) -> dict[tuple[str, str], set[str]]:
    """按 (节点, 执行/验收相位) 归集在跑成员（retired 归档代不计）。"""
    node_ids = snapshot["nodes"]
    retired_ids: dict[str, set[str]] = {}
    for old in snapshot.get("retired_instances", {}).values():
        node_id = old.get("id")
        if node_id not in node_ids or old.get("gen", 0) == node_ids[node_id].get("gen", 0):
            continue
        bucket = retired_ids.setdefault(node_id, set())
        for sid in (old.get("workflow_controller_session_id"), old.get("verify_session_id")):
            if sid:
                bucket.add(sid)
    by_phase: dict[tuple[str, str], set[str]] = {}
    for member in world.sessions:
        context = member.context or ""
        if member.state != "running" or not context.startswith("node="):
            continue
        node_id, _, phase = context.removeprefix("node=").partition("/")
        if node_id not in node_ids or member.session_id in retired_ids.get(node_id, ()):
            continue
        kind = "verify" if phase in ("verify", "verdict") else "execute"
        by_phase.setdefault((node_id, kind), set()).add(member.session_id)
    return by_phase


def graph_env(
    work_dir: Path, user_prompt_path: Path | None, workspace: str | None = None
) -> dict[str, str]:
    """进程/成员的环境注入：写者工作区就位时工作目录变量指向其自身。"""
    env: dict[str, str] = {}
    if user_prompt_path is not None:
        env["WORK_DIR"] = str(work_dir)
        env["USER_PROMPT"] = str(user_prompt_path)
    if workspace is not None:
        env["WORKSPACE_DIR"] = workspace
        env["WORK_DIR"] = workspace
    return env


def reviewer_profile_json(options: Mapping[str, Any]) -> str | None:
    """graph 级 reviewer 配置（未显式配置时不挂 reviewer）。"""
    enabled = options.get("reviewer_enabled")
    if enabled is None:
        return None
    payload: dict[str, Any] = {
        "enabled": bool(enabled),
        "task_goal": options.get("reviewer_task_goal") or DEFAULT_TASK_GOAL,
    }
    optional_keys = (
        ("reviewer_model", "model", True),
        ("reviewer_provider_index", "provider_index", False),
        ("reviewer_thinking_enabled", "thinking_enabled", False),
        ("reviewer_thinking_budget_tokens", "thinking_budget_tokens", False),
        ("reviewer_max_tokens", "max_tokens", False),
    )
    for src_key, dst_key, truthy_only in optional_keys:
        val = options.get(src_key)
        if val if truthy_only else val is not None:
            payload[dst_key] = val
    return json.dumps(payload)


def build_member_spec(
    *,
    graph_id: str,
    options: Mapping[str, Any],
    work_dir: Path,
    user_prompt_path: Path | None,
    workspace: str | None,
    name: str,
    prompt: str,
    agent_name: str,
    loop_max_iter: int,
    loop_evaluator: str,
    node_id: str,
    verify: bool,
) -> SessionSpec:
    """成员出生规格组装（提示词/agent 绑定/loop 配置/溯源与 reviewer）。"""
    metadata: dict[str, dict[str, Any]] = {
        "graph": {"graph_id": graph_id, "node_id": node_id},
    }
    if verify:
        metadata["graph"]["verify"] = True
    config_overrides: dict[str, Any] = {"system_prompt": options.get("system_prompt") or ""}
    if options.get("runtime"):
        config_overrides["runtime"] = options["runtime"]
    if options.get("cli_wrapper") is not None:
        config_overrides["cli_wrapper"] = options["cli_wrapper"] or ""
    config_overrides["model_pinned"] = bool(options.get("model_pinned", False))
    return SessionSpec(
        name=name,
        prompt=prompt,
        cwd=workspace or str(work_dir),
        agent_name=agent_name,
        model=options.get("model"),
        provider_index=options.get("provider_index"),
        env_overrides=graph_env(work_dir, user_prompt_path, workspace),
        loop=LoopConfig(max_iterations=int(loop_max_iter), evaluator=loop_evaluator),
        config_overrides=config_overrides,
        reviewer_profile=reviewer_profile_json(options),
        plugin_metadata=metadata,
    )


def build_resume_model_spec(
    node_id: str,
    cwd: str,
    options: Mapping[str, Any],
) -> SessionSpec:
    """续跑成员时保留的模型配置规格。"""
    model = options.get("model")
    return SessionSpec(
        name=f"graph:{node_id}",
        prompt="",
        cwd=cwd,
        model=model,
        provider_index=options.get("provider_index"),
        config_overrides={"model_pinned": bool(options.get("model_pinned", False))}
        if model
        else {},
    )


def build_verdict_fallback_action(
    *,
    graph_id: str,
    options: Mapping[str, Any],
    work_dir: Path,
    user_prompt_path: Path | None,
    workspace: str | None,
    node_id: str,
    text: str,
) -> StartSession:
    """组装二次判定 agent 的出生动作（用于前两级文本判定无结论时）。"""
    snippet = text[-4000:] if len(text) > 4000 else text
    prompt = (
        "下面是一个验证 agent 的完整输出（可能截断）。\n"
        "请判断最终验收结论是 PASS 还是 FAIL。\n"
        "只回复一个词：PASS 或 FAIL。\n\n"
        f"---\n{snippet}\n---"
    )
    spec = build_member_spec(
        graph_id=graph_id,
        options=options,
        work_dir=work_dir,
        user_prompt_path=user_prompt_path,
        workspace=workspace,
        name="graph:verdict-fallback",
        prompt=prompt,
        agent_name="",
        loop_max_iter=1,
        loop_evaluator="always_complete",
        node_id=node_id,
        verify=False,
    )
    return StartSession(spec=spec, role="verifier", context=f"node={node_id}/verdict")


def build_report_command(
    act: NodeActivity,
    node: dict,
    ctx: dict,
    snapshot: Mapping[str, Any],
) -> str:
    """报告落盘命令（heredoc 写文件——run 键进程是驱动的唯一写文件通道）。"""
    rel = prompts.report_save_path(node, ctx)
    sid: str | None = act.session_id if node.get("task_type") != "bash" else None
    num_turns: int | None = None
    if node.get("task_type") == "agent":
        executor_output = act.result_digest or ""
        num_turns = act.result_iteration
    else:
        executor_output = snapshot["nodes"].get(act.node_id, {}).get("output") or ""
    content = prompts.render_report(
        act.node_id,
        ctx.get("attempt", "0"),
        act.executor_error,
        executor_output,
        sid,
        num_turns,
    )
    # 哨兵行带节点名：内容撞上哨兵的概率可忽略
    safe_id = "".join(ch if ch.isalnum() else "_" for ch in act.node_id)
    sentinel = f"WORKFLOW_CONTROLLER_GRAPH_REPORT_{safe_id}"
    parent = rel.rsplit("/", 1)[0] if "/" in rel else ""
    return (
        f"mkdir -p {shlex.quote(parent or '.')} && "
        f"cat > {shlex.quote(rel)} <<'{sentinel}'\n{content}\n{sentinel}\n"
    )


def agents_link_command(agents_dir: Path | None) -> str:
    """cwd 下建 .opencode/agents 软链指向 yaml 的 agents_dir（幂等）。"""
    target = shlex.quote(str(agents_dir))
    return (
        "mkdir -p .opencode && "
        "if [ -e .opencode/agents ] || [ -L .opencode/agents ]; then "
        'if [ -L .opencode/agents ] && [ "$(readlink .opencode/agents)" != '
        f"{target} ]; then rm .opencode/agents; ln -s {target} .opencode/agents; fi; "
        f"else ln -s {target} .opencode/agents; fi"
    )


def build_node_history_payload(
    graph_id: str,
    state: GraphState,
    node_id: str,
    status: str,
    *,
    attempt: int | None = None,
    failure_reason: str | None = None,
    verify: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """节点尝试档案事件数据（运行中事件附本代 scope_start 检查点引用）。"""
    info = state.snapshot()["nodes"].get(node_id, {})
    # 验收会在选择重试分支前写历史。此刻活动节点还没进入终态，不能改动它的结束时间。
    finished = info.get("finished_at")
    if status == "failed" and finished is None and info.get("started_at"):
        finished = datetime.now(tz=UTC).isoformat()
    payload: dict[str, Any] = {
        "graph_id": graph_id,
        "node_id": node_id,
        "attempt": attempt if attempt is not None else info.get("attempts", 0),
        "status": status,
        "workflow_controller_session_id": info.get("workflow_controller_session_id"),
        "failure_reason": failure_reason,
        "output": info.get("output"),
        "started_at": info.get("started_at"),
        "finished_at": finished,
        "verify_type": (verify or {}).get("verify_type"),
        "verify_session_id": (verify or {}).get("verify_session_id"),
        "verify_reason": (verify or {}).get("verify_reason"),
        "gen": info.get("gen", 0),
    }
    if status == "running" and (checkpoint := state.node_scope_start_checkpoint(node_id)):
        payload["checkpoint"] = checkpoint
    return payload


def classify_exec_proc_error(returncode: int, mark: str | None) -> str | None:
    """按 bash 执行进程退出码与标记分类执行错误；正常退出返回 None。"""
    outcome = gates.classify_process_exit(returncode, False, mark)
    if outcome == "spawn_failed":
        return f"bash 起动失败 (exit {returncode})"
    if outcome == "signaled":
        return f"bash 被外部信号终止 (exit {returncode})"
    if outcome == "failed":
        return f"bash exit {returncode}"
    return None


def parse_subgraph_artifact(
    note: ArtifactRead, workflow: str, node_id: str
) -> tuple[list[dict] | None, str | None]:
    """解析并校验子图 yaml 产物：成功返回 (带前缀节点列表, None)，失败返回 (None, 错误原因)。"""
    if not note.exists or note.value is None:
        if note.error:
            return None, f"subgraph 未就绪: {note.error}: {note.path}"
        return None, f"subgraph 未就绪: subgraph yaml 不存在: {note.path}"
    try:
        config = translator.normalize_config(translator.parse_yaml_text(note.value) or {})
    except Exception as e:
        return None, f"subgraph 未就绪: subgraph yaml 解析失败: {e}"
    ready, why = validate_subgraph_config(config, workflow)
    if not ready:
        return None, f"subgraph 未就绪: {why}"
    return prefix_subgraph_nodes(config, node_id), None


def merge_subgraph_into_state(
    state: GraphState,
    dag: DAG,
    node_id: str,
    prefixed: list[dict],
) -> None:
    """验收通过后把子图节点合并进父图 DAG/state（继承父 generator 当前 gen）。"""
    parent_gen = state.gen(node_id)
    topology = subgraph_topology(prefixed)
    dag.add_nodes(prefixed, parent_node_id=node_id)
    for pn in prefixed:
        state.add_node(pn["id"], gen=parent_gen)
    state.set_subgraph_node_ids(node_id, [pn["id"] for pn in prefixed])
    state.set_subgraph_nodes(node_id, topology)


def validate_reload_definition(
    program: GraphProgram,
    main_node_ids: frozenset[str],
    work_dir: Path,
    workspace_seq: int,
    current_workspace_config: WorkspaceTreeConfig | None,
    *,
    removable: frozenset[str] = frozenset(),
) -> tuple[set[str], WorkspaceTreeConfig | None]:
    """换装兼容性核验：不兼容即拒绝，返回新主图节点集与新工作区配置。

    只允许删除换装前已确认回滚的主图节点；已建立工作区树的 run
    继续沿用建树时的配置。
    """
    new_ids = set(program.dag.all_ids())
    removed = sorted(main_node_ids - new_ids - removable)
    if removed:
        raise ValueError(
            "新定义缺少既有节点，既有状态无法保留（需先回滚这些节点）：" + "、".join(removed)
        )
    new_workspace_config = workspace_tree_config(program.config, work_dir)
    # 建区、废弃、回退、终态提交与集成都会推进建区序号：序号已动即工作区树
    # 按建树时的配置建立（或建树已尝试），此后配置随树固定
    if workspace_seq > 0 and new_workspace_config != current_workspace_config:
        raise ValueError(
            "新定义改动了工作区配置，而本 run 的工作区树已按建树时的配置建立，拒绝重载"
            "（traceback 总开关、conflict_policy、retain_after_merge、claims.enforce 与 "
            "manifest 随 run 固定；要换配置请新建 run）"
        )
    return new_ids, new_workspace_config


def discard_session_actions(snapshot: Mapping[str, Any], act: NodeActivity) -> list[RunAction]:
    """释放节点结束成员的内存副本：执行/验收/二次判定 session 去重一并回收。"""
    info = snapshot["nodes"].get(act.node_id) or {}
    sids: list[str] = []
    for sid in (info.get("workflow_controller_session_id"), act.verify_sid, act.session_id):
        if sid and sid not in sids:
            sids.append(sid)
    return [DiscardSession(session_id=sid) for sid in sids]


def restart_context(act: NodeActivity) -> str:
    """成员重启回执的核对标签：与出生 context 同径，验收侧带 /verify。"""
    suffix = "/verify" if act.phase in VERIFY_PHASES else ""
    return f"node={act.node_id}{suffix}"
