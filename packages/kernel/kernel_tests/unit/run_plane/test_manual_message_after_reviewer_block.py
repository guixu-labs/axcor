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

"""Stop 反馈的送达方式由驱动声明。

reviewer 判 ``block_with_feedback`` 时，反馈作为 block 原因交还驱动。驱动声明 worker 会在当前这一轮内继续时
（``Driver.continues_turn_on_stop_block`` 为真），反馈已经送达，不再写入反馈队列；否则经 ``inject_feedback()``
写入反馈队列，由下一轮 prompt 送达。没有运行中的查询时（例如会话停止后审查才完成），反馈不写入反馈队列。
"""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    LoopConfig,
    ReviewerConfig,
    SessionConfig,
    SessionReviewerConfig,
)
from workflow_controller.core.evaluator import PassThroughEvaluator
from workflow_controller.core.hook_decision import HookDecision
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.reviewer_service import ReviewerService
from workflow_controller.driver.protocol import Driver
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    import pytest

    from workflow_controller.driver.hooks import DriverHooks

_INITIAL_PROMPT = "完成示例任务"
_MANUAL_MESSAGE = "请改为输出一份总结"
_WORKER_REPORT = "示例任务的本轮工作已完成"
_REVIEWER_FEEDBACK = "请补充验收记录"
_RUNTIME_TIMEOUT_SECONDS = 30.0
_BLOCK = HookDecision("block_with_feedback", _REVIEWER_FEEDBACK, "scripted")
_LET_EXIT = HookDecision("let_exit", "", "scripted")


def _assistant_message(session_id: str, text: str) -> Event:
    """组装一条 worker 文本消息事件。"""
    return Event.create(
        session_id=session_id,
        iteration=1,
        event_type=EventType.ASSISTANT_MESSAGE,
        data={"content": [{"type": "text", "text": text}]},
    )


class _ScriptedWorker(Driver):
    """记录 prompt 的 worker 替身：每轮汇报后触发 Stop hook，被 block 后按驱动声明决定是否继续。"""

    is_running = False

    def __init__(
        self, *, continues_turn_on_stop_block: bool, run_until_stopped: bool = False
    ) -> None:
        super().__init__()
        self.continues_turn_on_stop_block = continues_turn_on_stop_block
        self.run_until_stopped = run_until_stopped
        self.prompts: list[str] = []
        self._end = asyncio.Event()

    async def stop(self) -> None:
        """结束持续运行中的查询。"""
        self._end.set()

    async def query(
        self,
        prompt: str,
        *,
        session_id: str,
        hooks: DriverHooks | None = None,
        **_kwargs: Any,
    ) -> AsyncIterator[Event]:
        self.prompts.append(prompt)
        # 真实驱动在 ITERATION_START 上报运行时会话 ID，恢复轮据此沿用已有上下文
        yield Event.create(
            session_id=session_id,
            iteration=1,
            event_type=EventType.ITERATION_START,
            data={"session_id": "native-session"},
        )
        yield _assistant_message(session_id, _WORKER_REPORT)
        if self.run_until_stopped:
            await self._end.wait()
        while hooks is not None and hooks.on_stop is not None and not self.run_until_stopped:
            decision = await hooks.on_stop(
                hooks.session_id,
                {"last_assistant_message": _WORKER_REPORT, "background_tasks": []},
            )
            if not (decision and decision.get("decision") == "block"):
                break
            if not self.continues_turn_on_stop_block:
                break  # 这类运行时收不到 block 结果，本轮到此结束
            yield _assistant_message(session_id, "已按审查意见继续处理")
        yield Event.create(
            session_id=session_id,
            iteration=1,
            event_type=EventType.ITERATION_END,
            data={"reason": "scripted"},
        )


@asynccontextmanager
async def _started_orchestrator(tmp_path: Path) -> AsyncIterator[Orchestrator]:
    """启动关闭 Hook Server、开启 reviewer 的 Orchestrator，退出时关停。"""
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=True),
    )
    orchestrator = Orchestrator(config, default_project_dir=tmp_path)
    await orchestrator.start()
    try:
        yield orchestrator
    finally:
        await orchestrator.shutdown()


def _script_reviewer(monkeypatch: pytest.MonkeyPatch, decisions: list[HookDecision]) -> None:
    """把 reviewer 的 Stop 判定替换为脚本，脚本用尽后一律放行。"""

    async def decide_stop(self: ReviewerService, context: str) -> HookDecision:
        """按脚本给出 Stop 判定。"""
        return decisions.pop(0) if decisions else HookDecision("let_exit", "", "script exhausted")

    monkeypatch.setattr(ReviewerService, "decide_stop", decide_stop)


async def _start_worker_session(
    orchestrator: Orchestrator, tmp_path: Path, loop: LoopConfig
) -> Session:
    """启动一个由脚本 worker 驱动的自动模式会话。"""
    return await orchestrator.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt=_INITIAL_PROMPT,
            loop=loop,
            reviewer=SessionReviewerConfig(enabled=True, mode="auto"),
        )
    )


async def _wait_for_runtime_exit(orchestrator: Orchestrator, session_id: str) -> None:
    """等待会话运行时任务退出：循环结束后任务会从登记表移除。"""
    deadline = time.monotonic() + _RUNTIME_TIMEOUT_SECONDS
    while session_id in getattr(orchestrator, "_loop_tasks"):
        if time.monotonic() >= deadline:
            raise TimeoutError(f"session {session_id} runtime did not exit")
        await asyncio.sleep(0.01)


async def test_manual_message_reaches_worker_before_stale_reviewer_feedback(
    tmp_path,
    monkeypatch,
) -> None:
    """长跑结束后发送的人工消息，应先于任何 reviewer 反馈送达会在当前轮内继续的 worker。"""
    worker = _ScriptedWorker(continues_turn_on_stop_block=True)
    monkeypatch.setattr(
        Session, "_create_driver_for_query", lambda self, iteration, driver_id: worker
    )
    _script_reviewer(monkeypatch, [_BLOCK, _BLOCK, _LET_EXIT])
    async with _started_orchestrator(tmp_path) as orchestrator:
        session = await _start_worker_session(orchestrator, tmp_path, LoopConfig())
        # 长跑：reviewer 两次 block 后放行，循环随即结束
        await _wait_for_runtime_exit(orchestrator, session.id)
        assert session.stop_reason == "reviewer_complete", session.stop_reason
        assert await session.poll_feedback_prompt() is None

        resumed = await SessionAPI(orchestrator).send_message(session.id, _MANUAL_MESSAGE)
        assert resumed, "manual message did not resume the idle session"
        await _wait_for_runtime_exit(orchestrator, session.id)

        assert worker.prompts == [_INITIAL_PROMPT, f"User intervention: {_MANUAL_MESSAGE}"]


async def test_reviewer_feedback_reaches_next_turn_when_worker_does_not_continue(
    tmp_path,
    monkeypatch,
) -> None:
    """worker 不在当前轮内继续时，reviewer 反馈应作为下一轮 prompt 送达，且用后不残留。"""
    worker = _ScriptedWorker(continues_turn_on_stop_block=False)
    monkeypatch.setattr(
        Session, "_create_driver_for_query", lambda self, iteration, driver_id: worker
    )
    _script_reviewer(monkeypatch, [_BLOCK, _LET_EXIT])
    async with _started_orchestrator(tmp_path) as orchestrator:
        # 评估器从不判定完成，循环才能进入读取反馈的下一轮
        orchestrator.register_evaluator("passthrough", PassThroughEvaluator())
        session = await _start_worker_session(
            orchestrator, tmp_path, LoopConfig(evaluator="passthrough")
        )
        await _wait_for_runtime_exit(orchestrator, session.id)

        assert worker.prompts == [_INITIAL_PROMPT, _REVIEWER_FEEDBACK]
        assert await session.poll_manual_prompt() is None


async def test_stop_review_finishing_after_session_stop_leaves_no_feedback(
    tmp_path,
    monkeypatch,
) -> None:
    """会话停止后才完成的 Stop 审查，不应再往反馈队列里写入反馈。"""
    worker = _ScriptedWorker(continues_turn_on_stop_block=True, run_until_stopped=True)
    monkeypatch.setattr(
        Session, "_create_driver_for_query", lambda self, iteration, driver_id: worker
    )
    entered = asyncio.Event()
    release = asyncio.Event()

    async def decide_stop(self: ReviewerService, context: str) -> HookDecision:
        """等测试放行后才给出判定，模拟耗时较长的审查。"""
        entered.set()
        await release.wait()
        return _BLOCK

    monkeypatch.setattr(ReviewerService, "decide_stop", decide_stop)
    async with _started_orchestrator(tmp_path) as orchestrator:
        session = await _start_worker_session(orchestrator, tmp_path, LoopConfig())
        deadline = time.monotonic() + _RUNTIME_TIMEOUT_SECONDS
        while session.driver is None:
            if time.monotonic() >= deadline:
                raise TimeoutError("worker query did not start")
            await asyncio.sleep(0.01)
        # Hook Server 的请求处理任务独立于循环任务，这里照此在单独的任务里发起 Stop 审查
        review = asyncio.create_task(
            getattr(orchestrator, "_decide_stop")(
                session.id, _WORKER_REPORT, block_key="cli-uuid-1"
            )
        )
        await asyncio.wait_for(entered.wait(), _RUNTIME_TIMEOUT_SECONDS)

        await orchestrator.stop_session(session.id)
        assert session.driver is None
        release.set()
        await asyncio.wait_for(review, _RUNTIME_TIMEOUT_SECONDS)

        assert await session.poll_feedback_prompt() is None
