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

"""原生会话在控制器重启、显式重新开始和启动通知迟到时的驱动选择。"""

import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from workflow_controller.config.settings import AppConfig, LoopConfig, SessionConfig
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.driver.claude import ClaudeSDKDriver
from workflow_controller.driver.opencode import OpenCodeDriver
from workflow_controller.session.events import Event, EventType


@asynccontextmanager
async def _controller(tmp_path):
    """每次创建独立的控制器，通过临时目录里的 SQLite 恢复会话。"""
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server={"enabled": False},
        reviewer={"enabled": False},
    )
    orch = Orchestrator(config, default_project_dir=tmp_path)
    await orch.start()
    try:
        yield orch
    finally:
        await orch.shutdown()


@pytest.fixture
def driver_calls(tmp_path, monkeypatch):
    """只替换模型调用，记录实际执行的驱动类及其收到的原生 ID。"""
    calls = []

    async def query(self, prompt, *, session_id, iteration, **kwargs):
        """模拟各驱动首次返回的原生 ID 和正常完成事件。"""
        calls.append((type(self), self._resume))
        native_id = "ses-old" if isinstance(self, OpenCodeDriver) else "claude-new"
        yield Event.create(
            session_id, iteration, EventType.ITERATION_START, {"session_id": native_id}
        )
        yield Event.create(session_id, iteration, EventType.STEP_FINISH, {"is_error": False})

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(OpenCodeDriver, "query", query)
    monkeypatch.setattr(ClaudeSDKDriver, "query", query)
    return calls


async def _start_worker(orch, monkeypatch):
    """请求 Claude，首次执行受环境设置影响，实际使用 OpenCode。"""
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "opencode")
    session = await orch.start_session_with_config(
        SessionConfig(
            name="worker",
            cwd=orch.config.project_dir,
            runtime="claude_code",
            initial_prompt="offline",
            loop=LoopConfig(max_iterations=1, evaluator="always_complete", question_detect=False),
        )
    )
    assert await orch.wait_session_done(session.id, wait_timeout=5)
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER")
    return session


def _assert_binding(orch, session, driver_id, native_id):
    """核对内存和数据库中的实际驱动，用户请求的 runtime 应保持原值。"""
    row = orch.event_router.get_session_sync(session.id)
    assert row is not None
    config = json.loads(row["config_json"])
    assert session.config.runtime == config["runtime"] == "claude_code"
    assert session.native_session_id == row["native_session_id"] == native_id
    assert session.driver_id == config["driver_id"] == driver_id


async def test_resume_after_controller_restart(tmp_path, monkeypatch, driver_calls):
    """重建控制器后把原生 ID 交还 OpenCode，不能发给 Claude。"""
    async with _controller(tmp_path) as first:
        session = await _start_worker(first, monkeypatch)

    async with _controller(tmp_path) as second:
        restored = second.pool.get(session.id)
        assert restored is not None
        prepare = AsyncMock()
        monkeypatch.setattr(OpenCodeDriver, "prepare_execution", prepare)
        await second.resume_session(restored.id)
        assert await second.wait_session_done(restored.id, wait_timeout=5)
        assert driver_calls == [(OpenCodeDriver, None), (OpenCodeDriver, "ses-old")]
        prepare.assert_awaited_once()
        _assert_binding(second, restored, "opencode", "ses-old")


@pytest.mark.parametrize(
    ("step", "error"),
    [
        ("prepare", ValueError),
        ("prepare", asyncio.CancelledError),
        ("persist", RuntimeError),
        ("cancel_after_write", asyncio.CancelledError),
        ("release_route", OSError),
    ],
)
async def test_failed_restart_preserves_binding_until_retry(
    tmp_path, monkeypatch, driver_calls, step, error
):
    """准备失败、取消或保存失败后，重试前仍保留旧驱动和原生 ID。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        hooks = session.driver_hooks
        store = orch.event_router.store_session

        async def interrupt_new_binding(sid, **fields):
            """新身份保存失败，或 SQLite 已写完但尚未返回时取消重启。"""
            if json.loads(fields["config_json"]).get("driver_id") != "claude_sdk":
                return await store(sid, **fields)
            if step == "persist":
                raise OSError("write failed")
            await store(sid, **fields)
            restart.cancel()
            await asyncio.sleep(0)

        with monkeypatch.context() as patch:
            if step == "prepare":
                patch.setattr(ClaudeSDKDriver, "prepare_execution", AsyncMock(side_effect=error))
            elif step == "release_route":
                patch.setattr(
                    orch.affiliation, "set_native_session_id", AsyncMock(side_effect=error)
                )
            else:
                patch.setattr(orch.event_router, "store_session", interrupt_new_binding)
            restart = asyncio.create_task(orch.restart_session(session.id))
            with pytest.raises(error):
                await asyncio.wait_for(restart, timeout=5)

        assert driver_calls == [(OpenCodeDriver, None)]
        assert not orch.has_running_runtime(session.id)
        assert session.driver_hooks is hooks
        _assert_binding(orch, session, "opencode", "ses-old")
        assert orch.resolve_cli_session_id("ses-old") == session.id

        await orch.restart_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        assert driver_calls == [(OpenCodeDriver, None), (ClaudeSDKDriver, None)]
        _assert_binding(orch, session, "claude_sdk", "claude-new")
        assert await orch._resolve_hook_session("ses-old") is None


async def test_delayed_start_does_not_replace_new_binding(tmp_path, monkeypatch, driver_calls):
    """重新开始后才投递上一轮的启动通知，仍应保留新绑定。"""
    async with _controller(tmp_path) as orch:
        starts = asyncio.Queue()
        orch.bus.observe(EventType.ITERATION_START, starts.put)
        await orch.bus.stop()
        session = await _start_worker(orch, monkeypatch)
        await orch.restart_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        orch.bus.start()

        for native_id in ("ses-old", "claude-new"):
            event = await asyncio.wait_for(starts.get(), 5)
            assert event.data["session_id"] == native_id
        _assert_binding(orch, session, "claude_sdk", "claude-new")
        assert await orch._resolve_hook_session("ses-old") is None
        assert orch.resolve_cli_session_id("claude-new") == session.id
