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
import logging
import os
import time
import traceback
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from workflow_controller.config.settings import SessionConfig
from workflow_controller.driver.factory import canonical_driver_id, resolve_driver_id
from workflow_controller.session.events import Event, EventType, outcome_kind_for_reason
from workflow_controller.support.tasks import finish_before_cancel, spawn

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Coroutine

    from workflow_controller.core.auth_rotator import AuthRotator
    from workflow_controller.core.loop import LoopStatus
    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.protocol import Driver, SubscriptionBinding

logger = logging.getLogger(__name__)

_DRIVER_CLOSE_TIMEOUT_S = 2.0


async def _close_driver_stream(stream: AsyncIterator[Event]) -> None:
    """普通异步迭代器可以不提供 aclose。"""
    close = getattr(stream, "aclose", None)
    if close is not None:
        await close()


class SessionState(Enum):
    CREATING = "creating"
    IDLE = "idle"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    STOPPED = "stopped"
    FAILED = "failed"
    WAITING_RETRY = "waiting_retry"  # set during the 10-minute wait window
    # between reviewer dead-loop detection
    # and worker --resume. See design.md §11.


# New design: simplified states (will replace SessionState in future)
# For now, keep both for backward compatibility
class SessionStateNew(Enum):
    IDLE = "idle"
    RUNNING = "running"


class Session:
    def __init__(
        self,
        session_id: str | None = None,
        name: str = "unnamed",
        role: str = "worker",
        config: SessionConfig | None = None,
    ) -> None:
        self.id: str = session_id or uuid4().hex[:12]
        self.name: str = name
        self.role: str = role
        self._state: SessionState = SessionState.IDLE
        # 状态迁移钩子：任意 SessionState 变化时同步回调（发射方负责进总线）
        self._state_change_hook: Callable[[str, SessionState, SessionState], None] | None = None
        # 终态结局发射器：SO 在激活时安装；未安装（未激活/测试替身）时 no-op
        self._outcome_emitter: Callable[[Session, str], Awaitable[None]] | None = None
        self.config: SessionConfig = config or SessionConfig(name=name, role=role)
        self.driver_id: str | None = None
        self.native_session_id: str | None = None
        self.binding_lock = asyncio.Lock()
        # 重新开始后到首个新 ID 到达前，旧 ID 仍可能随迟到的启动事件返回。
        self.retired_native_session_id: str | None = None
        self.created_at: datetime = datetime.now(tz=UTC)
        self.last_activity: datetime = datetime.now(tz=UTC)

        self.pause_requested: bool = False
        self.pause_event: asyncio.Event = asyncio.Event()
        self.pause_event.set()

        # 实际运行时长记账（超时预算按此计，暂停/等待不消耗）：
        # active_seconds = 历史累计；_active_since = 当前运行段起点（None=未在跑）。
        # 由 loop 在 query 前后与 pause/stop 时结算；持久化进 sessions 表，
        # 后端重启 resume 后余额不丢。
        self.active_seconds: float = 0.0
        self._active_since: float | None = None

        self._manual_prompt_queue: asyncio.Queue[str] = asyncio.Queue()
        self._manual_prompt_lock = asyncio.Lock()
        self._feedback_prompt_queue: asyncio.Queue[str] = asyncio.Queue()
        self.waiting_for_auto_reply_fallback = False
        self._stop_requested: bool = False
        # 标记下次 query 是暂停后的恢复轮。
        self._resume_next: bool = False
        # 首轮被中途取消且零事件（prompt 未进 sdk 会话）——恢复轮须重发
        # 初始 prompt 而非无上下文的「请继续你之前的工作。」
        self._resume_reprompt: bool = False
        self._driver: Driver | None = None
        # P2 fix: record real LoopStatus so callers can distinguish
        # COMPLETED vs MANUAL_STOP vs MAX_ITERATIONS (all of which map to
        # SessionState.COMPLETED via Orchestrator._run_session).
        # loop 当前 iteration（每轮由 LoopEngine 更新，供 UI 显示 iter X/Y）
        self.current_iteration: int = 0
        self.final_loop_status: LoopStatus | None = None

        # When reviewer returns action="wait_and_retry" (design.md §11),
        # orchestrator schedules a 600s asyncio task to respawn this session
        # via --resume. These two fields drive the UI countdown display and
        # track how many wait_and_retry cycles this session has gone through.
        # retry_scheduled_at is monotonic() + wait_seconds at scheduling time,
        # cleared back to None when the wait task fires or is cancelled.
        self.retry_scheduled_at: float | None = None
        self.retry_count: int = 0

        # Set by Orchestrator at construction. None → spawn inherits os.environ unchanged
        # (legacy behavior). When set, build_env strips/adds ANTHROPIC_API_KEY by mode.
        self._auth_rotator: AuthRotator | None = None

        # In-process driver hooks (PreToolUse/Stop → reviewer). Used by SDK/
        # opencode drivers; CLI driver ignores it (uses the HTTP hook server).
        self._driver_hooks: DriverHooks | None = None
        self._provider_change_callback: Callable[[int, str], Awaitable[None]] | None = None

        # Set by orchestrator when a wait_and_retry spawn fails. Surfaces
        # the underlying exception text so the UI / log show what went wrong.
        # None on healthy sessions.
        self.last_error: str | None = None

        # Set by stop() to distinguish user-initiated stop from auth-switch
        # restart (LoopEngine treats them differently). Defaults to "user_stop".
        self.last_stop_reason: str | None = "user_stop"

        # ── New design fields (redesign.md §1.4) ──
        self.loop_status: str = "yes"
        self.stop_reason: str | None = None
        self.loop_hold: str | None = None
        self.birth_handoff_doc: str | None = None
        self.result: str | None = "fail"

        # Per-plugin metadata (e.g. agent_traceback's birth_traceback: origin
        # session/checkpoint for fork tracking). Generic dict — plugins own
        # their sub-keys; the session model is agnostic.
        self.plugin_metadata: dict[str, dict[str, Any]] = {}

        # staged_pipeline per-stage review channel
        self.pending_stage_review: dict[str, Any] | None = None

        # worker 本轮最后一条 assistant 文本。_decide_stop 在 staged session 上捕获（stop-hook
        # 退化为「让 turn 结束」时顺手存），iteration-boundary 的 per-stage reviewer 读它当 context
        # （判 worker 的汇报与磁盘产物是否一致）。每轮 stop 时覆盖。
        self.last_worker_text: str = ""
        # 当前发给 worker 的完整 iteration prompt；file_provenance 在同步
        # PreToolUse 边界读取，随本地 capture 保存，Session 删除时由插件脱敏。
        self.current_prompt: str = ""

        # staged session 完成信号：on_iteration_boundary 在所有阶段过门禁（k==总）时
        # 置 True。iteration-boundary 闭包读到后，auto 模式 mark_reviewer_let_exit → COMPLETED
        # （staged 不跑整体 reviewer，k==总 + 逐阶段 reviewer 即完成）；manual 模式不 mark，落到
        # manual-prompt 等用户最终拍板。确定性完成，不依赖 evaluator 配置（避免 PassThroughEvaluator
        # 下 k==总 死循环到 max_iterations）。
        self.stages_complete: bool = False

        # 最近一次 per-stage review 审完的阶段索引（done_index）。boundary 用它在下次
        # 门禁触发时跳过已审阶段的重审——worker 被推进后本轮的产物可能还在进行中、
        # disk 上 k 未变，但结构门禁和语义 review 结果仍然有效。 -1 = 未审过。
        self._last_reviewed_stage_index: int = -1

        # iteration gate 反馈（如 per-stage review_stage 的 approve/reject）——gate 返回
        # block 时 loop engine 把 feedback 存到这里，下一轮 prompt 渲染时直接用它当 prompt
        # feedback（不加 "User intervention:" 前缀，它是程序化的，不是人的手工输入）。一轮一清。
        self._pending_gate_feedback: str | None = None

    @property
    def run_id(self) -> str | None:
        """归属的 run（ARCHITECTURE.md「Run 身份」），创建时从 SessionConfig 继承。

        None = 不归属任何 run（普通 session 用法，行为与没有 run 层时完全一致）。
        """
        return self.config.run_id

    @property
    def state(self) -> SessionState:
        return self._state

    @state.setter
    def state(self, new_state: SessionState) -> None:
        old = self._state
        if new_state == old:
            return
        self._state = new_state
        hook = self._state_change_hook
        if hook is not None:
            try:
                hook(self.id, old, new_state)
            except Exception:
                logger.exception("state 迁移钩子失败（session=%s）", self.id)

    @property
    def stop_requested(self) -> bool:
        """用户停止请求是否在途（stop() 置位；play/resume/reset 清除）。"""
        return self._stop_requested

    @property
    def driver(self) -> Driver | None:
        """当前已安装的 driver（未安装为 None）：供插件读取的只读访问面。"""
        return self._driver

    @property
    def bound_driver_id(self) -> str | None:
        """已绑定的驱动。旧会话和预置的原生 ID 沿用来源运行时。"""
        if self.driver_id is not None:
            return self.driver_id
        if self.native_session_id and self.config.runtime:
            return canonical_driver_id(self.config.runtime)
        return None

    @property
    def resume_next(self) -> bool:
        """下次 query 是否续用既有 sdk 会话（--session 恢复上下文）。"""
        return self._resume_next

    @property
    def last_reviewed_stage_index(self) -> int:
        """最近一次 per-stage review 审完的阶段索引（-1 = 未审过）。"""
        return self._last_reviewed_stage_index

    @property
    def driver_hooks(self) -> DriverHooks | None:
        """当前会话的 driver hook 组装。"""
        return self._driver_hooks

    @property
    def is_query_active(self) -> bool:
        return self._active_since is not None

    def set_state_change_hook(
        self,
        hook: Callable[[str, SessionState, SessionState], None] | None,
    ) -> None:
        """状态迁移钩子（同步，每 session 一个，重复安装覆盖）。"""
        self._state_change_hook = hook

    def set_outcome_emitter(
        self,
        emitter: Callable[[Session, str], Awaitable[None]] | None,
    ) -> None:
        """终态结局发射器（async (session, kind) -> None）。"""
        self._outcome_emitter = emitter

    async def emit_outcome(self, kind: str) -> None:
        """终态路径发射结构化结局；未装发射器时 no-op。"""
        emitter = self._outcome_emitter
        if emitter is not None:
            await emitter(self, kind)

    def set_auth_rotator(self, rotator: AuthRotator) -> None:
        self._auth_rotator = rotator

    def set_driver_hooks(self, hooks: DriverHooks) -> None:
        self._driver_hooks = hooks

    def set_provider_change_callback(
        self,
        callback: Callable[[int, str], Awaitable[None]],
    ) -> None:
        self._provider_change_callback = callback

    async def prepare_execution(
        self,
        driver: Driver,
        binding: SubscriptionBinding | None,
        config: SessionConfig,
        *,
        hooks: DriverHooks | None = None,
    ) -> None:
        """Prepare the same project and effective provider environment used by queries."""
        _, env = self.prepare_model_and_env(driver, config=config)
        await driver.prepare_execution(
            Path(config.cwd) if config.cwd else None,
            provider_binding=binding,
            env=env,
            hooks=hooks if hooks is not None else self._driver_hooks,
        )

    async def query(self, prompt: str, iteration: int = 1) -> AsyncGenerator[Event, None]:
        if self.pause_requested:
            return
        self.state = SessionState.RUNNING
        self.last_activity = datetime.now(tz=UTC)
        self.current_prompt = prompt
        stream = None

        try:
            driver_id = resolve_driver_id(self.config.runtime, driver_id=self.bound_driver_id)
            await self._apply_resolved_provider(driver_id)
            binding = self.resolve_query_binding()
            driver = self._create_driver_for_query(iteration, driver_id)
            self.driver_id = driver_id
            model, driver_env = self.prepare_model_and_env(driver)
            self._resume_next = False
            self._driver = driver
            driver_error = ""
            stream = driver.query(
                prompt,
                iteration=iteration,
                session_id=self.id,
                model=model,
                cwd=self.config.cwd if self.config.cwd else None,
                max_turns=self.config.max_turns if self.config.max_turns else None,
                allowed_tools=list(self.config.allowed_tools) if self.config.allowed_tools else [],
                env=driver_env,
                hooks=self._driver_hooks,
                system_prompt=self.config.system_prompt,
                agent_name=getattr(self.config, "agent_name", "") or "",
                **({"provider_binding": binding} if binding is not None else {}),
            )
            async for event in stream:
                driver_error = await self._process_query_event(event, driver_error)
                yield event
        except GeneratorExit:
            # 外层在 yield 处关闭查询。由 spawn 记录清理异常，避免覆盖原错误或取消。
            if stream is not None:
                cleanup = spawn(_close_driver_stream(stream), name=f"close-driver-{self.id}")
                try:
                    await finish_before_cancel(
                        asyncio.wait({cleanup}, timeout=_DRIVER_CLOSE_TIMEOUT_S)
                    )
                finally:
                    if not cleanup.done():
                        cleanup.cancel()
                        logger.warning("Driver stream cleanup timed out for session %s", self.id)
            raise
        except Exception as e:
            async for error_event in self._emit_query_error(e, iteration):
                yield error_event
        finally:
            self._driver = None

    async def stop(self, reason: str = "user_stop") -> None:
        self.last_stop_reason = reason
        self._stop_requested = True
        self.settle_active()  # 停止结算：已运行时长定格（超时续跑判断用）
        self.state = SessionState.STOPPED
        self.loop_status = "no"
        self.stop_reason = "user_pause" if reason == "user_stop" else reason
        self.loop_hold = None
        driver = self._driver
        if driver is not None:
            await driver.stop()
            await driver.kill()
        # 显式停止始终发结局（STOPPED 是独立事实）；kind 按停止意图消歧
        await self.emit_outcome(outcome_kind_for_reason(reason))

    def interrupt_for_auth_switch(self) -> Coroutine[Any, Any, None]:
        """Stop only the active driver so the session runtime can continue.

        Provider rotation is not a Session lifecycle transition: it must not
        set STOPPED, ``loop_status=no`` or the user-stop flag.
        """
        self.last_stop_reason = "auth_switch"
        # Capture now: the coroutine may run after the next iteration has
        # already installed a new driver, which must never be interrupted.
        driver = self._driver

        async def interrupt_driver() -> None:
            if driver is not None:
                try:
                    await driver.stop()
                finally:
                    await driver.kill()

        return interrupt_driver()

    # ── 运行时长记账（超时预算按实际运行计，暂停不消耗）─────────────
    def start_active(self) -> None:
        """进入运行段（loop 每轮 query 前、gate_question 拿到人工答复后调用；幂等）。"""
        if self._active_since is None:
            self._active_since = time.monotonic()

    def settle_active(self) -> None:
        """结算当前运行段到累计值（query 结束/暂停/停止、gate_question 等人工答复前调用；幂等）。"""
        if self._active_since is not None:
            self.active_seconds += time.monotonic() - self._active_since
            self._active_since = None

    def active_elapsed(self) -> float:
        """已用运行时长 = 历史累计 + 进行中运行段（只读，不冻结也不结算）。

        挂死的 query 不会有人 settle，对账方必须经此取实时值，否则预算永不耗尽。
        """
        if self._active_since is None:
            return self.active_seconds
        return self.active_seconds + (time.monotonic() - self._active_since)

    async def pause(self) -> None:
        was_terminal = self.loop_status == "no"
        self.pause_requested = True
        self.pause_event.clear()
        self.settle_active()  # 暂停即冻结：等待期不计入超时预算
        self.state = SessionState.IDLE
        self.loop_status = "no"
        self.stop_reason = "user_pause"
        self.loop_hold = None
        driver = self._driver
        if driver is not None:
            await driver.stop()
            await driver.kill()
        # 已终态再暂停不重复发（loop 侧已发过同类结局）
        if not was_terminal:
            await self.emit_outcome("paused")

    async def play(self) -> None:
        self._reset_execution_segment()

    async def resume(self) -> None:
        """接续已记录的运行时会话，缺少 ID 时启动新的运行时会话。"""
        self._resume_next = True
        self._reset_execution_segment()

    async def inject_prompt(self, prompt: str) -> None:
        while not self._feedback_prompt_queue.empty():
            self._feedback_prompt_queue.get_nowait()
        await self._manual_prompt_queue.put(prompt)

    async def inject_feedback(self, feedback: str) -> None:
        """程序化反馈入队（FIFO，不释放问句停等）。"""
        await self._feedback_prompt_queue.put(feedback)

    @asynccontextmanager
    async def manual_prompt_guard(self):
        async with self._manual_prompt_lock:
            yield

    async def poll_manual_prompt(self) -> str | None:
        try:
            return self._manual_prompt_queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def poll_feedback_prompt(self) -> str | None:
        """非阻塞读取框架反馈（仅供下一轮 prompt 消费）。"""
        try:
            return self._feedback_prompt_queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def await_manual_prompt(self) -> str:
        return await self._manual_prompt_queue.get()

    async def wait_if_paused(self) -> None:
        if self.pause_requested:
            self.state = SessionState.PAUSED
            await self.pause_event.wait()
            self.state = SessionState.RUNNING

    def reset(self, *, driver_id: str | None = None) -> None:
        """重新开始时清除旧执行的进度和结局，保留会话本身的身份。"""
        self.driver_id = driver_id
        self.native_session_id = None
        self._resume_next = False
        self._resume_reprompt = False
        self.current_iteration = 0
        self.final_loop_status = None
        self.last_error = None
        self.retry_scheduled_at = None
        self.retry_count = 0
        self.loop_hold = None
        self.pending_stage_review = None
        self.last_worker_text = ""
        self.stages_complete = False
        self._reset_execution_segment(state=SessionState.IDLE)

    # ── loop / orchestrator 的公有访问口（受保护运行态经方法读写）──

    def clear_stop_request(self) -> None:
        """清除用户停止请求标记（auth-switch 恢复等继续运行路径用）。"""
        self._stop_requested = False

    def mark_resume_next(self) -> None:
        """置位「下次 query 续用既有 sdk 会话」（编排预设 / 暂停恢复）。"""
        self._resume_next = True

    def clear_resume_next(self) -> None:
        """清除续会话标记（恢复分支消费后调用）。"""
        self._resume_next = False

    def consume_resume_reprompt(self) -> bool:
        """取走「恢复轮须重发初始 prompt」标记（读并复位）。"""
        flag = self._resume_reprompt
        self._resume_reprompt = False
        return flag

    def set_resume_reprompt(self, flag: bool) -> None:
        """设置「恢复轮须重发初始 prompt」标记（query 收尾路径结算）。"""
        self._resume_reprompt = flag

    def take_gate_feedback(self) -> str | None:
        """取走 iteration gate 反馈（读并清空；None = 无待注入反馈）。"""
        feedback = self._pending_gate_feedback
        self._pending_gate_feedback = None
        return feedback

    def set_gate_feedback(self, feedback: str) -> None:
        """存 iteration gate 反馈（下一轮 prompt 渲染直接用作 feedback）。"""
        self._pending_gate_feedback = feedback

    def mark_stage_reviewed(self, index: int) -> None:
        """记录最近一次 per-stage review 审完的阶段索引。"""
        self._last_reviewed_stage_index = index

    def prepare_model_and_env(
        self, driver: Driver, *, config: SessionConfig | None = None
    ) -> tuple[str, dict[str, str]]:
        """Prepare the model and environment for a session query or context probe."""
        config = config or self.config
        rotator = self._auth_rotator
        settings = rotator.provider_settings(config.provider_index) if rotator is not None else None
        return driver.prepare_model_and_env(
            config.model or "",
            settings=settings,
            host_env=dict(os.environ),
            env_overrides=config.env_overrides,
        )

    def resolve_query_binding(self) -> SubscriptionBinding | None:
        """Resolve and verify the typed provider binding for this session."""
        binding = (
            self._auth_rotator.resolve_provider_binding(
                self.config.provider_index, recorded_home=self.config.codex_subscription_home
            )
            if self._auth_rotator is not None and self.config.provider_index is not None
            else None
        )
        home = str(binding.home) if binding is not None else None
        if home != self.config.codex_subscription_home:
            raise ValueError("Codex session belongs to a different authentication configuration")
        return binding

    def _reset_execution_segment(self, *, state: SessionState = SessionState.RUNNING) -> None:
        """按新执行段重置控制标志与状态：超时预算从零计，不沿用上一段耗时。"""
        self.pause_requested = False
        self.pause_event.set()
        self._stop_requested = False
        self.last_stop_reason = None
        self.loop_status = "yes"
        self.stop_reason = None
        self.result = None
        self.active_seconds = 0.0
        self._active_since = None
        self.state = state

    def _create_driver_for_query(self, iteration: int, driver_id: str) -> Driver:
        from workflow_controller.driver.factory import create_driver

        # iteration 2+ 默认续同一原生会话（保留上下文，让 loop 多轮无缝 +
        # handoff 有累积前提）；iteration 1 冷启动；_resume_next（用户点 Resume）强制续。
        should_resume = self._resume_next or (iteration > 1 and self.native_session_id is not None)
        resume_id = self.native_session_id if should_resume else None
        return create_driver(
            driver_id,
            driver_id=driver_id,
            cli_wrapper=getattr(self.config, "cli_wrapper", ""),
            permission_mode=getattr(self.config, "permission_mode", "bypassPermissions"),
            resume=resume_id,
        )

    async def _process_query_event(self, event: Event, driver_error: str) -> str:
        self.last_activity = datetime.now(tz=UTC)
        if event.event_type == EventType.ERROR:
            driver_error = str(event.data.get("error", ""))
        elif (
            self.config.codex_subscription_home
            and event.event_type == EventType.STEP_FINISH
            and not event.data.get("is_error")
        ):
            driver_error = ""
        reason = event.data.get("reason")
        # 用户主动暂停/停止已拥有结局：被它杀掉的 driver 尾部残留的
        # proc_exit 不得再改写成 failed（否则暂停会话无法按 paused 恢复）。
        codex_proc_failed = (
            reason == "proc_exit" and driver_error and bool(self.config.codex_subscription_home)
        )
        if codex_proc_failed and not self.pause_requested and not self.stop_requested:
            reason = "error"
        if event.event_type == EventType.ITERATION_END and reason in ("gate_failed", "error"):
            self.state = SessionState.IDLE if reason == "gate_failed" else SessionState.FAILED
            self.loop_status = "no"
            self.stop_reason = reason
            self.last_error = driver_error or reason.replace("_", " ")
            await self.emit_outcome("failed")
        return driver_error

    async def _apply_resolved_provider(self, runtime: str) -> None:
        """auth_rotator 解析可用 provider 并同步 config（必要时通知回调）。"""
        if self._auth_rotator is None or self.config.provider_index is None:
            return
        provider_index = self._auth_rotator.resolve_available_provider(
            self.config.provider_index,
            runtime=runtime,
            recorded_home=self.config.codex_subscription_home,
        )
        if provider_index is None:
            raise RuntimeError("No available provider for session")
        provider = self._auth_rotator.get_provider(provider_index)
        model_stale = not self.config.model_pinned and (
            (bool(provider.model) and provider.model != self.config.model)
            or (runtime == "codex_cli" and not provider.model and bool(self.config.model))
        )
        if provider_index != self.config.provider_index or model_stale:
            self.config.provider_index = provider_index
            if provider.model:
                self.config.model = provider.model
                self.config.model_pinned = False
            elif runtime == "codex_cli" and not self.config.model_pinned:
                self.config.model = ""
                self.config.model_pinned = False
            if self._provider_change_callback is not None:
                await self._provider_change_callback(provider_index, self.config.model or "")

    async def _emit_query_error(self, e: Exception, iteration: int) -> AsyncIterator[Event]:
        """driver 异常收尾：置 IDLE、发 failed 结局、补 ERROR + ITERATION_END。"""
        error_msg = f"{type(e).__name__}: {e!s}"
        logger.exception("Driver query error session=%s type=%s", self.id, type(e).__name__)
        self.state = SessionState.IDLE  # Changed from FAILED to IDLE
        self.loop_status = "no"
        self.stop_reason = "error"
        self.last_error = error_msg
        await self.emit_outcome("failed")
        yield Event.create(
            session_id=self.id,
            iteration=iteration,
            event_type=EventType.ERROR,
            data={
                "error": str(e),
                "error_type": type(e).__name__,
                "traceback": traceback.format_exc()[-500:],
            },
        )
        # driver 异常（如 CLI 非零退出）在 session 层收尾：ERROR 后补
        # ITERATION_END，事件流消费者依赖它判定 query 边界。
        yield Event.create(
            session_id=self.id,
            iteration=iteration,
            event_type=EventType.ITERATION_END,
            data={"reason": "internal_error"},
        )
