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

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    LoopConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.session.events import Event, EventType


async def test_send_during_query_drains_before_inject_and_keeps_iteration(tmp_path) -> None:
    """The resumed runtime consumes the new input without rewinding its counter."""
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    orch = Orchestrator(config, default_project_dir=tmp_path)
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    events: list[tuple[str, int, bool]] = []
    await orch.start()
    session = await orch.pool.create(
        SessionConfig(name="worker", role="worker", cwd=str(tmp_path), initial_prompt="initial")
    )

    async def query(prompt: str, iteration: int = 1):
        events.append(("start", iteration, "User intervention: check old process" in prompt))
        (first_started if not first_started.is_set() else second_started).set()
        try:
            await asyncio.Event().wait()
        finally:
            events.append(("exit", iteration, False))
        if False:
            yield

    session.query = query
    try:
        await orch.play_session(session.id)
        await asyncio.wait_for(first_started.wait(), timeout=5)
        assert session.is_query_active

        resumed = await asyncio.wait_for(
            SessionAPI(orch).send_message(session.id, "check old process"), timeout=10
        )
        await asyncio.wait_for(second_started.wait(), timeout=5)

        assert resumed is True
        assert events[:3] == [("start", 1, False), ("exit", 1, False), ("start", 2, True)]
        assert session.current_iteration == 2
        assert session.is_query_active
    finally:
        await orch.stop_session(session.id)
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
