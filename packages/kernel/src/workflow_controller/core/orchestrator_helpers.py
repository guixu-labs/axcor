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

from __future__ import annotations

import asyncio
import fcntl
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import uuid4

from workflow_controller.config.settings import SessionReviewerConfig
from workflow_controller.core.evaluator import (
    AlwaysCompleteEvaluator,
    Evaluator,
    LockedEvaluator,
    PassThroughEvaluator,
)
from workflow_controller.core.feedback_evaluator import FeedbackEvaluator
from workflow_controller.core.file_changes import path_hints
from workflow_controller.core.reviewer_service import ReviewerRuntimeConfig
from workflow_controller.plugin.base import IterationGateResult
from workflow_controller.plugin.file_changes import (
    FileChangeContext,
    FileChangeOutcome,
    tool_execution_outcome_event,
)
from workflow_controller.plugin.stages import artifacts_display, declared_stages
from workflow_controller.session.events import (
    Event,
    EventType,
    SessionOutcome,
    outcome_kind_for_reason,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable

    from workflow_controller.config.settings import (
        AppConfig,
        ReviewerConfig,
        SessionConfig,
    )
    from workflow_controller.core.auth_rotator import AuthRotator
    from workflow_controller.core.loop import SingleLoopEngine
    from workflow_controller.core.reviewer import HookDecisionEmitter
    from workflow_controller.core.reviewer_service import ReviewerService
    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.protocol import Driver, SubscriptionBinding
    from workflow_controller.event.event_bus import EventBus
    from workflow_controller.session.manager import SessionPool
    from workflow_controller.session.session import Session

logger = logging.getLogger(__name__)


class SessionFacts(NamedTuple):
    """session 运行事实的只读投影（run 平面消费，字段语义归 session 平面）。"""

    state: str
    stop_reason: str | None
    loop_status: str


class _StagedActivation(NamedTuple):
    """激活准备段定格的输入：准备前后的配置对照、选定的订阅绑定与快照是否变化。"""

    config: SessionConfig
    original_config: SessionConfig
    original_native_id: str | None
    original_driver_id: str | None
    binding: SubscriptionBinding | None
    driver: Driver
    hooks: DriverHooks
    snapshots_changed: bool


def _consume_task_exceptions(tasks: Iterable[asyncio.Task[None]]) -> None:
    """消费已完成 runtime task 的异常，避免事件循环关闭时重复告警。"""
    for task in tasks:
        if not task.cancelled():
            task.exception()


async def _drain_runtime_tasks(
    tasks: Iterable[asyncio.Task[None]],
    timeout: float,
) -> set[asyncio.Task[None]]:
    """有界等待 runtime task 并消费异常，返回仍未结束的 task。"""
    task_set = set(tasks)
    if not task_set:
        return set()
    done, pending = await asyncio.wait(task_set, timeout=timeout)
    _consume_task_exceptions(done)
    return pending


async def _reclaim_stranded_runtime_tasks(
    pending: set[asyncio.Task[None]],
    *,
    drain_timeout_s: float,
    cancel_drain_s: float,
) -> None:
    """强制停驱动后的有界回收：仍有 task 卡住则取消并短回收，无法终结时告警放行。"""
    if not pending:
        return
    pending = await _drain_runtime_tasks(pending, drain_timeout_s)
    if not pending:
        return
    logger.warning(
        "%d runtime task(s) remained after %ss drain; cancelling",
        len(pending),
        drain_timeout_s,
    )
    for task in pending:
        task.cancel()
    pending = await _drain_runtime_tasks(pending, cancel_drain_s)
    if pending:
        logger.warning(
            "%d runtime task(s) remained after cancellation and %ss drain; continuing shutdown",
            len(pending),
            cancel_drain_s,
        )


def _release_instance_lock(instance_lock_fd: int | None) -> None:
    """释放同目录 controller 实例锁。"""
    if instance_lock_fd is None:
        return
    try:
        fcntl.flock(instance_lock_fd, fcntl.LOCK_UN)
    finally:
        os.close(instance_lock_fd)


def _hook_server_startup_error(host: str, port: int, exc: BaseException) -> str:
    """Hook Server 启动或 hooks 刷新失败时对外报出的错误文本。"""
    return (
        f"Hook Server 启动或 Claude hooks 刷新失败（{host}:{port}），"
        f"Workflow Controller 启动失败。{exc}"
    )


def _codex_worker_binding(
    rotator: AuthRotator,
    config: SessionConfig,
    *,
    native_session_id: str | None,
    fresh: bool,
) -> SubscriptionBinding | None:
    """codex worker 的订阅绑定：下标合法、记录的家目录未变、不挂 CLI 包装。"""
    provider_index = config.provider_index
    if provider_index is None or not 0 <= provider_index < rotator.get_provider_count():
        raise ValueError(f"invalid Codex provider index: {provider_index}")
    binding = rotator.resolve_provider_binding(
        provider_index,
        recorded_home=None if fresh else config.codex_subscription_home,
    )
    subscription_home = str(binding.home) if binding is not None else None
    existing_codex_session = not fresh and bool(native_session_id or config.codex_subscription_home)
    if existing_codex_session and config.codex_subscription_home != subscription_home:
        raise ValueError("Codex session belongs to a different authentication configuration")
    if subscription_home and config.cli_wrapper:
        raise ValueError("Codex ChatGPT subscription does not support CLI wrappers")
    return binding


def _subscription_limit_error(event: Event, scope: str) -> str:
    """订阅会话的限额失败原因：优先驱动带回的原始错误文本。"""
    raw_error = event.data.get("raw")
    if isinstance(raw_error, str) and raw_error:
        return raw_error
    if scope == "auth_error":
        return "Run codex login for the configured ChatGPT subscription"
    return "ChatGPT subscription usage limit reached"


def _reviewer_disabled_by_env() -> bool:
    """环境变量显式关闭全局 reviewer。"""
    return os.environ.get("WORKFLOW_CONTROLLER_REVIEWER_DISABLED", "").strip() not in (
        "",
        "0",
        "false",
        "False",
    )


def _default_session_reviewer(
    rc: ReviewerConfig,
    *,
    mode: str,
    provider_index: int | None,
    task_goal: str,
) -> SessionReviewerConfig:
    """会话未带 reviewer 快照时按全局配置生成默认快照。"""
    return SessionReviewerConfig(
        enabled=rc.enabled,
        mode=mode,
        model=rc.model,
        provider_index=provider_index,
        timeout_seconds=rc.timeout_seconds,
        thinking_mode=rc.thinking_mode,
        thinking_budget_tokens=rc.thinking_budget_tokens,
        max_tokens=rc.max_tokens,
        task_goal=task_goal,
    )


async def _apply_staged_session_config(
    session: Session,
    staged: _StagedActivation,
    *,
    pool: SessionPool,
    prepare: Callable[[], Awaitable[None]] | None,
    fresh: bool,
) -> None:
    """先保存准备好的身份，再更新会话并执行恢复或重新开始。"""
    driver_id = staged.config.runtime
    home = str(staged.binding.home) if staged.binding is not None else None
    if (
        fresh
        or staged.snapshots_changed
        or session.driver_id != driver_id
        or session.config.codex_subscription_home != home
    ):
        config = staged.config.model_copy(
            update={"runtime": session.config.runtime, "codex_subscription_home": home}
        )
        await pool.save_binding(
            session, driver_id, None if fresh else session.native_session_id, config=config
        )
    if staged.snapshots_changed:
        session.config.provider_index = staged.config.provider_index
        session.config.model = staged.config.model
        session.config.reviewer = staged.config.reviewer
    session.config.codex_subscription_home = home
    if fresh:
        session.reset()
        session.driver_id = driver_id
    if prepare is not None:
        await prepare()


async def _await_loop_task_registration(
    session: Session,
    session_id: str,
    deadline: float | None,
    timeout: float | None,
    task_for: Callable[[str], asyncio.Task[None] | None],
) -> asyncio.Task[None] | bool | None:
    """等 runtime task 注册（resume 窗口防护）。

    返回 task（含 None：有界轮询耗尽仍未注册）交调用方继续；返回
    bool 表示已有提前结论（真停止=已 drain，deadline 到点=未 drain）。
    """
    budget = 150 if timeout is not None else 600
    polled = 0
    while True:
        task = task_for(session_id)
        if task is not None:
            return task
        if session.loop_status != "yes":
            # 真停止（非 resume 窗口），无 runtime = 已 drain（含直接
            # stop 的 session：loop_status=no 且从未注册过 task）。
            return True
        if deadline is not None:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.1, remaining))
            continue
        if polled >= budget:
            return None
        await asyncio.sleep(0.1)
        polled += 1


async def _wait_with_active_budget(
    pool: SessionPool,
    session_id: str,
    task: asyncio.Task[None],
    timeout: float,
    interval: float,
) -> bool:
    """按实际运行时长核对预算的等待：每轮先查余额再等待（暂停不计时）。

    已用时长经 active_elapsed() 实时含进行中运行段（挂死的 query 没人
    settle，只看累计值会让预算永不耗尽）。暂停期间 active_seconds 冻结
    （loop 记账），余额不减、继续等。
    """
    while True:
        if task.done():
            return True
        s = pool.get(session_id)
        if s is None:
            return False
        if s.state.value == "idle" and s.stop_reason == "user_pause":
            wait = interval  # 暂停中：不计时，等恢复
        else:
            budget_left = timeout - s.active_elapsed()
            if budget_left <= 0:
                return False
            wait = min(interval, budget_left)
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=wait)
            return True
        except TimeoutError:
            if task.done():
                return True


def _stage_advance_prompt(done: dict[str, Any], nxt: dict[str, Any], verdict: str) -> str:
    """阶段推进指令：verdict 说明放行依据，后半句统一要求只做下一阶段并停下汇报。"""
    return (
        f"✓「{done['name']}」阶段{verdict}。现在做「{nxt['name']}」阶段"
        f"（产出 {artifacts_display(nxt)}），做完停下汇报，不要连做后面的阶段。"
    )


async def _emit_skip_re_review_gate(
    emitter: HookDecisionEmitter,
    session_id: str,
    done: dict[str, Any],
    nxt: dict[str, Any],
    done_index: int,
    last_idx: int,
) -> IterationGateResult:
    """已审过的阶段免重审：发 skip 检查点并返回继续推进的 block 结果。"""
    skipped = (
        f"✓「{done['name']}」阶段已审，继续等待产出「{nxt['name']}」阶段"
        f"（产出 {artifacts_display(nxt)}），做完停下汇报，不要连做后面的阶段。"
    )
    logger.info(
        "reviewer: skip re-review for %s (done_index=%d <= last_reviewed=%d)",
        done["name"],
        done_index,
        last_idx,
    )
    # 审查 block 同步 await（非 fire-and-forget），确保它在 gate 返回、
    # loop 进入下一轮发 User Message 之前 emit——否则审查事件会晚于
    # User Message 出现（与下面 advance 路径的 reviewer verdict 对称）。
    await emitter.emit(
        session_id,
        "stop_hook_plugin",
        {
            "action": "block",
            "feedback": skipped,
            "rationale": f"stage:{done['name']}->skip",
        },
    )
    return IterationGateResult(
        action="block", feedback=skipped, reason=f"stage:{done['name']}->skip"
    )


async def _decide_stage_feedback(
    done: dict[str, Any],
    nxt: dict[str, Any],
    *,
    last_worker_text: str | None,
    reviewer: ReviewerService | None,
    reviewer_mode: str,
) -> tuple[str, str, bool]:
    """per-stage 语义判定（manual 模式或无 reviewer 时直通）。

    返回 (feedback, rationale, 是否经 LLM 审查)；事件命名按判定前的读数，
    不受判定期间换挡影响。
    """
    if reviewer_mode == "manual" or reviewer is None:
        return (
            _stage_advance_prompt(done, nxt, "通过门禁"),
            f"stage:{done['name']}->advance(manual)",
            False,
        )
    decision = await reviewer.review_stage(
        last_worker_text,
        done,
        nxt,
    )
    if not decision.feedback:
        return (
            _stage_advance_prompt(done, nxt, "通过审查"),
            decision.rationale or f"stage:{done['name']}->advance",
            True,
        )
    return decision.feedback, decision.rationale or f"stage:{done['name']}->redo", True


async def _emit_stage_gate_checkpoints(
    emitter: HookDecisionEmitter,
    session_id: str,
    done: dict[str, Any],
    nxt: dict[str, Any],
    feedback: str,
    rationale: str,
    llm_reviewed: bool,
) -> None:
    """per-stage 检查点对：门禁结构通过 + 语义判定（llm_reviewed 决定事件名）。"""
    await emitter.emit(
        session_id,
        "stop_hook_plugin",
        {
            "action": "gate_pass",
            "feedback": "交 reviewer 审语义",
            "rationale": f"门禁 ✓「{done['name']}」结构通过",
        },
    )
    logger.info(
        "reviewer: per-stage %s for %s (next=%s)",
        done["name"],
        session_id[:12],
        nxt["name"],
    )
    # 审查 block 同步 await（非 create_task fire-and-forget），确保它在 gate 返回、
    # loop 进入下一轮发 User Message 之前 emit——否则审查事件会晚于 User Message 出现。
    await emitter.emit(
        session_id,
        "stop_hook_llm" if llm_reviewed else "stop_hook_plugin",
        {"action": "block", "feedback": feedback, "rationale": rationale},
    )


def _get_session_facts(session: Session | None) -> SessionFacts | None:
    if session is None:
        return None
    return SessionFacts(
        state=session.state.value,
        stop_reason=session.stop_reason,
        loop_status=session.loop_status,
    )


def _is_terminal_session(facts: SessionFacts | None) -> bool:
    if facts is None:
        return True
    if facts.loop_status == "no":
        return not (facts.state == "idle" and facts.stop_reason == "user_pause")
    return False


def _session_reviewer_mode(session: Session | None, default: str) -> str:
    if session is not None:
        if session.waiting_for_auto_reply_fallback is True:
            return "manual"
        snapshot = getattr(session.config, "reviewer", None)
        mode = getattr(snapshot, "mode", None)
        if isinstance(mode, str) and mode in ("auto", "manual"):
            return mode
    return default


def _unattached_run_id(session: Session, affiliation: Any) -> str | None:
    if (
        session.config.run_id is None
        or affiliation is None
        or affiliation.resolve(session.id) is not None
    ):
        return None
    return session.config.run_id


def _get_session_config(
    name: str,
    sessions: list[SessionConfig],
    config_getter: Callable[[str], SessionConfig | None],
) -> SessionConfig:
    for session_config in sessions:
        if session_config.name == name:
            return session_config

    config = config_getter(name)
    if config is not None:
        return config
    raise ValueError(f"No session config found for '{name}'")


def _running_loop_sessions(loops: list[SingleLoopEngine]) -> list[dict[str, str]]:
    briefs = []
    for loop in loops:
        brief = loop.current_session_brief()
        if brief is not None:
            briefs.append(brief)
    return briefs


def _session_has_stages(session_obj: Any) -> bool:
    """session 是否声明了至少一个有效阶段（name + artifacts 必填）。"""
    try:
        raw = list(getattr(session_obj.config, "stages", None) or [])
    except AttributeError:
        return False
    return bool(declared_stages(raw))


def _list_project_agent_types(project_dir: str) -> list[str]:
    """Subagent types with an on-disk def in <project_dir>/.opencode/agents."""
    agents_dir = Path(project_dir) / ".opencode" / "agents"
    if not agents_dir.is_dir():
        return []
    return sorted(p.stem for p in agents_dir.glob("*.md"))


def _limit_rotation_args(event: Event) -> tuple[str, datetime | None, str]:
    """limit_signal 事件的轮换参数：(scope, reset_at, error 溯源串)。"""
    signal = event.data.get("limit_signal") or {}
    kind = str(signal.get("kind") or "")
    scope = "auth_error" if kind == "auth_error" else str(signal.get("scope") or "5h")
    reset_raw = signal.get("reset_at")
    try:
        reset_at = datetime.fromisoformat(reset_raw) if reset_raw else None
    except (TypeError, ValueError):
        reset_at = None
    if reset_at is not None and reset_at.tzinfo is None:
        # 历史事件携带 naive 本地时间串，按本地时区补全；全量 aware 写入一个版本后可删除
        reset_at = reset_at.astimezone()
    return scope, reset_at, str(signal.get("source") or "")


def _preset_resume_session(
    session: Session,
    resume_native_session_id: str | None,
    initial_current_iteration: int | None,
) -> None:
    """激活前预设 resume 位与迭代计数（首轮 query 恢复种子会话）。"""
    if resume_native_session_id:
        session.native_session_id = resume_native_session_id
        session.mark_resume_next()
    if initial_current_iteration is not None:
        # Transparent replay: align iteration counter with origin's checkpoint
        # so Jinja {{ iteration }} matches the LLM's self-perceived progress.
        session.current_iteration = int(initial_current_iteration)


def _resolve_evaluator(
    session_config: SessionConfig,
    evaluators: dict[str, Evaluator],
    evaluator_locks: dict[str, asyncio.Lock],
    auth_rotator: AuthRotator | None,
) -> Evaluator:
    if session_config.loop is None:
        return PassThroughEvaluator()

    evaluator_name = session_config.loop.evaluator

    if evaluator_name and evaluator_name in evaluators:
        lock = evaluator_locks.setdefault(evaluator_name, asyncio.Lock())
        return LockedEvaluator(evaluators[evaluator_name], lock)

    if evaluator_name == "always_complete":
        return AlwaysCompleteEvaluator()

    if evaluator_name == "feedback":
        reviewer = session_config.reviewer
        fb_eval = FeedbackEvaluator(
            model=reviewer.model if reviewer else None,
            provider_index=reviewer.provider_index if reviewer else None,
        )
        if auth_rotator is not None:
            fb_eval.set_auth_rotator(auth_rotator)
        return fb_eval

    if session_config.loop.max_iterations > 0 and evaluator_name is None:
        reviewer = session_config.reviewer
        fb_eval = FeedbackEvaluator(
            model=reviewer.model if reviewer else None,
            provider_index=reviewer.provider_index if reviewer else None,
        )
        if auth_rotator is not None:
            fb_eval.set_auth_rotator(auth_rotator)
        return fb_eval

    return PassThroughEvaluator()


def _build_reviewer_runtime_config(
    sandbox_root: Path,
    config: ReviewerConfig | SessionReviewerConfig,
) -> ReviewerRuntimeConfig:
    return ReviewerRuntimeConfig(
        sandbox_root=sandbox_root,
        model=config.model,
        timeout_seconds=config.timeout_seconds,
        thinking_mode=config.thinking_mode,
        thinking_budget_tokens=config.thinking_budget_tokens,
        max_tokens=config.max_tokens,
        task_goal=config.task_goal,
    )


def _build_reviewer_task_goal_updated_event(
    session_id: str,
    previous_reviewer_goal: str,
    previous_criteria_goal: str | None,
    task_goal: str,
) -> Event:
    """reviewer 任务目标更新的审计事件：只记发生变化的那一处，键不出现表示没变，null 表示此前没有配置。"""
    data: dict[str, Any] = {"action": "reviewer_task_goal_updated", "task_goal": task_goal}
    if previous_reviewer_goal != task_goal:
        data["previous_task_goal"] = previous_reviewer_goal
    if previous_criteria_goal != task_goal:
        data["previous_criteria_task_goal"] = previous_criteria_goal
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data=data,
    )


def _summarize_background_tasks(background_tasks: list[Any]) -> list[dict[str, str]]:
    """提取后台任务列表的简要字段（id/type/status）。"""
    task_summaries: list[dict[str, str]] = []
    for task in background_tasks:
        if isinstance(task, dict):
            task_summaries.append(
                {key: str(task[key]) for key in ("id", "type", "status") if key in task}
            )
    return task_summaries


def _build_stop_requested_event(
    mig_session_id: str,
    final_text: str,
    block_key: str,
    role: str,
    *,
    background_tasks: object = None,
) -> Event:
    """stop_requested 控制事件（角色随池内 session，缺省按 worker）。"""
    data: dict[str, Any] = {
        "final_text": final_text,
        "block_key": block_key,
        "role": role,
    }
    if isinstance(background_tasks, list):
        data["background_tasks"] = _summarize_background_tasks(background_tasks)
    return Event.create(
        session_id=mig_session_id,
        iteration=0,
        event_type="stop_requested",
        data=data,
    )


def _build_session_started_event(session_id: str, config: SessionConfig) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data={"action": "session_started", "name": config.name, "role": config.role},
    )


def _build_manual_prompt_event(session_id: str, prompt: str) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_MANUAL,
        data={"prompt": prompt, "session_id": session_id},
    )


def _build_session_state_changed_event(session_id: str, old: str, new: str) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.SESSION_STATE_CHANGED,
        data={"from": old, "to": new},
    )


def _build_session_outcome_event(
    session_id: str,
    kind: str,
    stop_reason: str | None,
    last_error: str | None,
    result_digest: str | None,
    iteration: int,
    context: str | None,
) -> Event:
    outcome = SessionOutcome(
        session_id=session_id,
        kind=kind,
        stop_reason=stop_reason,
        last_error=last_error,
        result_digest=result_digest,
        iteration=iteration,
        context=context,
    )
    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.SESSION_OUTCOME,
        data=outcome.to_payload(),
    )


def _build_activation_receipt_event(session_id: str, error: str | None) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.SESSION_ACTIVATED,
        data={"ok": error is None, "error": error},
    )


def _build_run_attached_event(session_id: str, run_id: str) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data={"action": "run_attached", "run_id": run_id},
    )


def _build_session_end_event(session_id: str, end_state: str) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data={"action": "session_ended", "state": end_state},
    )


def _build_session_failed_event(
    session_id: str,
    reason: str,
    traceback_text: str,
) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data={
            "action": "session_failed",
            "reason": reason[:400],
            "traceback": traceback_text[:2000] if traceback_text else "",
        },
    )


def _build_session_complete_event(session_id: str) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type="session_complete",
        data={"session_id": session_id},
    )


def _build_iteration_boundary_event(session_id: str, iteration: int) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type="iteration_boundary",
        data={"iteration": iteration},
    )


def _build_pre_tool_use_event(session_id: str, data: dict[str, Any]) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type="pre_tool_use",
        data=data,
    )


def _build_pre_tool_use_denial(feedback: str) -> dict[str, Any]:
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": feedback,
        },
    }


def _build_gate_question_event(session_id: str, tool_input: dict[str, Any]) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type="gate_question",
        data={"tool_input": tool_input},
    )


def _build_session_auto_event(
    session_id: str,
    action: str,
    config: SessionConfig,
    resume_native_session_id: str,
) -> Event:
    return Event.create(
        session_id=session_id,
        iteration=0,
        event_type=EventType.LOG_AUTO,
        data={
            "action": action,
            "name": config.name,
            "role": config.role,
            "resume_native_session_id": resume_native_session_id,
        },
    )


def _build_file_change_context(
    config: AppConfig,
    session: Session,
    session_id: str,
    data: dict[str, Any],
    tool_use_id: str,
    tool_input: dict[str, Any],
    affiliation: Any,
) -> FileChangeContext:
    """PreToolUse 捕获上下文（run 维度经归属缓存打戳，随执行面并发判定）。"""
    return FileChangeContext(
        capture_id=uuid4().hex,
        actor_kind="agent",
        workflow_controller_session_id=session_id,
        native_session_id=str(data.get("native_session_id") or "") or session.native_session_id,
        parent_native_session_id=str(data.get("parent_session_id") or "") or None,
        runtime=getattr(session, "driver_id", None) or session.config.runtime or config.runtime,
        model=session.config.model,
        agent_name=str(data.get("agent_type") or "") or session.config.agent_name or None,
        tool_name=str(data.get("tool_name", "")),
        tool_use_id=tool_use_id,
        cwd=Path(session.config.cwd or config.project_dir).expanduser().resolve(),
        tool_input=tool_input,
        started_at=datetime.now(tz=UTC),
        attributes={
            "initial_prompt": session.config.initial_prompt,
            "prompt": session.current_prompt,
            "system_prompt": session.config.system_prompt,
            "parent_tool_use_id": str(data.get("parent_tool_use_id") or ""),
        },
        native_agent_id=str(data.get("agent_id") or "") or None,
        run_id=affiliation.run_id if affiliation is not None else None,
        run_context=affiliation.context if affiliation is not None else None,
    )


def _build_file_change_outcome(
    data: dict[str, Any],
    context: FileChangeContext,
) -> FileChangeOutcome:
    tool_response = data.get("tool_response")
    is_error = bool(data.get("is_error", False))
    if isinstance(tool_response, dict):
        is_error = is_error or bool(tool_response.get("is_error", False))
    return FileChangeOutcome(
        succeeded=not is_error,
        is_error=is_error,
        tool_output=data.get("tool_response", data.get("tool_output")),
        path_hints=path_hints(context.tool_input, context.cwd),
        finished_at=datetime.now(tz=UTC),
    )


def _build_incomplete_file_change_outcome(context: FileChangeContext) -> FileChangeOutcome:
    return FileChangeOutcome(
        succeeded=False,
        is_error=True,
        tool_output={"reason": "session ended before post-tool-use"},
        path_hints=path_hints(context.tool_input, context.cwd),
        finished_at=datetime.now(tz=UTC),
        incomplete=True,
    )


def _last_assistant_digest(events: list[Event]) -> str | None:
    for evt in reversed(events[-10:]):
        if evt.event_type == EventType.ASSISTANT_MESSAGE:
            text = "".join(
                block.get("text", "")
                for block in evt.data.get("content", [])
                if isinstance(block, dict) and block.get("type") == "text"
            ).strip()
            return text or None
    return None


def _fill_worker_snapshot(
    config: SessionConfig,
    *,
    runtime: str,
    auth_rotator: AuthRotator | None,
) -> bool:
    """为尚未绑定 provider 的非 codex 会话填入默认 worker provider 与模型。"""
    if config.provider_index is not None or auth_rotator is None or runtime == "codex_cli":
        return False
    config.provider_index = auth_rotator.get_default_provider_index(runtime)
    if config.provider_index is not None and not config.model:
        provider = auth_rotator.get_provider(config.provider_index)
        config.model = provider.model
    return True


def _fill_reviewer_snapshot(
    config: SessionConfig,
    *,
    default_reviewer: ReviewerConfig,
    reviewer_mode: str,
    auth_rotator: AuthRotator | None,
) -> bool:
    """为会话补全 reviewer 配置快照及默认 provider，返回是否发生变化。"""
    if config.reviewer is None:
        reviewer_provider = (
            auth_rotator.get_default_provider_index(capability="reviewer")
            if auth_rotator is not None
            else None
        )
        config.reviewer = _default_session_reviewer(
            default_reviewer,
            mode=reviewer_mode,
            provider_index=reviewer_provider,
            task_goal=str((config.criteria or {}).get("task_goal") or default_reviewer.task_goal),
        )
        return True
    if config.reviewer.provider_index is not None or auth_rotator is None:
        return False
    config.reviewer.provider_index = auth_rotator.get_default_provider_index(capability="reviewer")
    if config.reviewer.provider_index is not None and not config.reviewer.model:
        provider = auth_rotator.get_provider(config.reviewer.provider_index)
        config.reviewer.model = provider.model or ""
    return True


async def _persist_reviewer_provider(
    pool: SessionPool,
    session: Session,
    runtime: ReviewerRuntimeConfig,
    provider_index: int,
    model: str,
) -> None:
    """将 reviewer 轮换后的 provider 与模型写回会话快照并落盘。"""
    current = session.config.reviewer
    if current is None:
        return
    current.provider_index = provider_index
    current.model = model
    runtime.model = model
    await pool.persist(session)


async def _mark_reviewer_provider_exhausted(
    pool: SessionPool,
    session: Session,
    request_loop_stop: Callable[[str], None],
) -> None:
    """reviewer 无可用 provider 时写入错误终态、发射结局并请求停 loop。"""
    session.last_error = "Reviewer has no available provider"
    session.loop_status = "no"
    session.stop_reason = "error"
    await pool.persist(session)
    # 直写终态先于引擎翻牌，loop 侧 was_terminal 守卫会抑制其重发——结局由本点独占发射
    await session.emit_outcome(outcome_kind_for_reason(session.stop_reason))
    request_loop_stop(session.id)


async def _emit_plugin_verdict(
    emitter: HookDecisionEmitter,
    session_id: str,
    event_name: str,
    action: str,
    feedback: str,
    rationale: str,
) -> None:
    """发送插件判定的审计事件。"""
    await emitter.emit(
        session_id,
        event_name,
        {
            "action": action,
            "feedback": feedback,
            "rationale": rationale,
        },
    )


def _pop_file_change_context(
    contexts: dict[tuple[str, str], FileChangeContext],
    session_id: str,
    tool_use_id: str,
    tool_name: object,
) -> FileChangeContext | None:
    """按 (session_id, tool_use_id) 取出捕获上下文；未命中时仅在同类工具唯一挂起项下回退匹配。"""
    context = contexts.pop((session_id, tool_use_id), None)
    if context is not None:
        return context
    candidates = [
        key
        for key, value in contexts.items()
        if key[0] == session_id and value.tool_name == tool_name
    ]
    if len(candidates) == 1:
        return contexts.pop(candidates[0])
    return None


async def _emit_capture_outcome(
    bus: EventBus,
    context: FileChangeContext,
    data: dict[str, Any] | None,
    *,
    failure_log: str,
) -> None:
    """构造并发送文件变更执行结果事件（失败仅记日志不阻断）。"""
    outcome = (
        _build_file_change_outcome(data, context)
        if data is not None
        else _build_incomplete_file_change_outcome(context)
    )
    try:
        await bus.emit(tool_execution_outcome_event(context, outcome))
    except Exception:
        logger.exception(failure_log)


async def _notify_subagent_progress(
    pool: SessionPool,
    session_id: str,
    child_thread_id: str,
    *,
    started: bool,
) -> None:
    """经会话桥把 Subagent 生命周期同步给当前进度监视器。"""
    session = pool.get(session_id)
    hooks = session.driver_hooks if session is not None else None
    bridge = hooks.subagent_progress_bridge if hooks is not None else None
    if bridge is None:
        return
    if started:
        await bridge.notify_started(child_thread_id)
    else:
        await bridge.notify_stopped(child_thread_id)
