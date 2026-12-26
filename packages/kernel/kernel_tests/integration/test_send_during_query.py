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

"""Verify user input interrupts an active query but leaves a runtime waiting for input."""

from __future__ import annotations

import asyncio

import pytest
from claude_agent_sdk.types import SystemMessage

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    LoopConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.driver.claude import ClaudeSDKDriver
from workflow_controller.session.events import Event, EventType


@pytest.mark.parametrize("native_id", [None, "native"])
async def test_send_during_query_drains_before_inject_and_keeps_iteration(
    tmp_path, monkeypatch, native_id
) -> None:
    """发送新消息时，前一轮 SDK 查询应在清理完成后才被续接。"""
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    orch = Orchestrator(config, default_project_dir=tmp_path)
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    events = []
    api = SessionAPI(orch)

    async def query(*, prompt, options, transport):
        """只模拟 SDK 消息源，保留驱动的查询、中断和回收流程。"""
        started = second_started if first_started.is_set() else first_started
        events.append(("start", options.resume or None, prompt))
        if native_id:
            yield SystemMessage(subtype="init", data={"session_id": native_id})
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            events.append("exit")

    interrupt = ClaudeSDKDriver.interrupt
    kill = ClaudeSDKDriver.kill

    async def record_interrupt(driver, reason):
        """记录上层传入的中断意图。"""
        events.append(("interrupt", reason))
        await interrupt(driver, reason)

    async def record_kill(driver):
        """记录真实驱动完成回收的时机。"""
        await kill(driver)
        events.append("kill")

    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "claude_sdk")
    monkeypatch.setattr("claude_agent_sdk.query", query)
    monkeypatch.setattr(ClaudeSDKDriver, "interrupt", record_interrupt)
    monkeypatch.setattr(ClaudeSDKDriver, "kill", record_kill)
    await orch.start()
    try:
        started = await api.start(str(tmp_path), prompt="initial")
        session = orch.pool.get(str(started["session_id"]))
        assert session is not None
        await asyncio.wait_for(first_started.wait(), timeout=5)
        assert session.is_query_active

        resumed = await asyncio.wait_for(
            api.send_message(session.id, "check old process"), timeout=10
        )
        await asyncio.wait_for(second_started.wait(), timeout=5)

        assert resumed is True
        expected = "User intervention: check old process"
        assert events == [
            ("start", None, "initial"),
            ("interrupt", "pause"),
            "exit",
            "kill",
            ("start", native_id, expected if native_id else f"initial\n\n{expected}"),
        ]
        assert session.current_iteration == 2
        assert session.is_query_active
        await api.stop(session.id)
        assert events[-3:] == [("interrupt", "stop"), "exit", "kill"]
    finally:
        await orch.shutdown()


async def test_send_during_question_wait_releases_wait_without_restarting_runtime(tmp_path) -> None:
    """问句停等时发送消息只入队：等待处照常把答案交给下一轮，运行时不重启。"""
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    orch = Orchestrator(config, default_project_dir=tmp_path)
    waiting = asyncio.Event()
    second_started = asyncio.Event()
    prompts: list[str] = []
    await orch.start()
    session = await orch.pool.create(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="initial",
            loop=LoopConfig(max_iterations=5),
        )
    )
    await_answer = session.await_manual_prompt

    async def await_manual_prompt() -> str:
        """循环开始等人工输入时置位事件。"""
        waiting.set()
        return await await_answer()

    async def query(prompt: str, iteration: int = 1):
        prompts.append(prompt)
        if iteration == 1:
            yield Event.create(
                session_id=session.id,
                iteration=1,
                event_type=EventType.ASSISTANT_MESSAGE,
                data={"content": [{"type": "text", "text": "两种方案，是否继续执行方案 A？"}]},
            )
            return
        second_started.set()
        await asyncio.Event().wait()

    session.query = query
    session.await_manual_prompt = await_manual_prompt
    try:
        await orch.play_session(session.id)
        await asyncio.wait_for(waiting.wait(), timeout=5)

        await asyncio.wait_for(SessionAPI(orch).send_message(session.id, "继续方案 A"), timeout=10)
        await asyncio.wait_for(second_started.wait(), timeout=5)

        assert prompts[1] == "User answer: 继续方案 A"
    finally:
        await orch.stop_session(session.id)
        await orch.shutdown()
