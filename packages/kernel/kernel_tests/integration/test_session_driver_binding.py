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
import threading
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest

from workflow_controller.config.settings import AppConfig, LoopConfig, SessionConfig
from workflow_controller.core.loop import LoopStatus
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
        iteration, result = session.current_iteration, session.result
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
                    orch.affiliation, "release_native_session_id", AsyncMock(side_effect=error)
                )
            else:
                patch.setattr(orch.event_router, "store_session", interrupt_new_binding)
            restart = asyncio.create_task(orch.restart_session(session.id))
            with pytest.raises(error):
                await asyncio.wait_for(restart, timeout=5)

        assert driver_calls == [(OpenCodeDriver, None)]
        assert not orch.has_running_runtime(session.id)
        assert session.driver_hooks is hooks
        row = orch.event_router.get_session_sync(session.id)
        assert row is not None
        assert row["state"] == session.state.value == "stopped"
        assert row["current_iteration"] == session.current_iteration == iteration
        assert row["result"] == session.result == result
        _assert_binding(orch, session, "opencode", "ses-old")
        assert orch.resolve_cli_session_id("ses-old") == session.id
        assert await orch.run_store.find_session_by_native_id("ses-old") == session.id

        await orch.restart_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        assert driver_calls == [(OpenCodeDriver, None), (ClaudeSDKDriver, None)]
        _assert_binding(orch, session, "claude_sdk", "claude-new")
        assert await orch._resolve_hook_session("ses-old") is None


async def test_cancel_during_route_write_restores_both_tables(tmp_path, monkeypatch, driver_calls):
    """阻塞清空路由的 SQLite 写线程，在它提交前取消重新开始。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        loop = asyncio.get_running_loop()
        writing = asyncio.Event()
        release = threading.Event()

        def hold_route_write():
            """让事件循环在 UPDATE 开始后、写线程返回前取消任务。"""
            loop.call_soon_threadsafe(writing.set)
            assert release.wait(5)

        conn = orch.run_store._connect()
        conn.create_function("hold_route_write", 0, hold_route_write)
        conn.execute("""
            CREATE TEMP TRIGGER pause_route_write AFTER UPDATE OF native_session_id ON run_sessions
            WHEN OLD.native_session_id = 'ses-old' AND NEW.native_session_id IS NULL
            BEGIN SELECT hold_route_write(); END
        """)
        restart = asyncio.create_task(orch.restart_session(session.id))
        try:
            await asyncio.wait_for(writing.wait(), 5)
            restart.cancel()
            await asyncio.sleep(0)
            restart.cancel()  # 回滚等待写线程时的再次取消也不能中断补偿。
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(restart, 5)

        _assert_binding(orch, session, "opencode", "ses-old")
        assert orch.resolve_cli_session_id("ses-old") == session.id
        assert await orch.run_store.find_session_by_native_id("ses-old") == session.id
        await orch.restart_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        _assert_binding(orch, session, "claude_sdk", "claude-new")
        assert await orch._resolve_hook_session("ses-old") is None


async def test_restart_saves_reset_state_before_reviewer(tmp_path, monkeypatch, driver_calls):
    """在新一轮查询前中断，首份新绑定和内存都应已清除旧终态。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        session.result = "success"
        session.current_iteration = 7
        session.active_seconds = 30.0
        session.retry_count = 2
        session.last_error = "old error"
        session.final_loop_status = LoopStatus.COMPLETED
        monkeypatch.setattr(
            orch, "_ensure_session_reviewer", AsyncMock(side_effect=RuntimeError("reviewer failed"))
        )
        with pytest.raises(RuntimeError, match="reviewer failed"):
            await orch.restart_session(session.id)

        assert driver_calls == [(OpenCodeDriver, None)]
        _assert_binding(orch, session, "claude_sdk", None)
        assert await orch._resolve_hook_session("ses-old") is None
        row = orch.event_router.get_session_sync(session.id)
        assert row is not None
        assert row["state"] == session.state.value == "idle"
        assert row["loop_status"] == session.loop_status == "yes"
        assert row["current_iteration"] == session.current_iteration == 0
        assert row["retry_count"] == session.retry_count == 0
        assert json.loads(row["config_json"])["active_seconds"] == session.active_seconds == 0
        for field in ("stop_reason", "result", "last_error", "final_loop_status"):
            assert row[field] is None and getattr(session, field) is None


async def test_delayed_start_does_not_replace_new_binding(tmp_path, monkeypatch, driver_calls):
    """重新开始后才投递上一轮的启动通知，仍应保留新绑定。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        await orch.restart_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)

        await orch.bus.emit(
            Event.create(session.id, 1, EventType.ITERATION_START, {"session_id": "ses-old"})
        )
        _assert_binding(orch, session, "claude_sdk", "claude-new")
        assert await orch._resolve_hook_session("ses-old") is None
        assert orch.resolve_cli_session_id("claude-new") == session.id
        assert await orch.run_store.find_session_by_native_id("ses-old") is None
        assert await orch.run_store.find_session_by_native_id("claude-new") == session.id


async def test_start_during_route_release_cannot_reclaim_old_id(
    tmp_path, monkeypatch, driver_calls
):
    """清理已写库、内存还未重置时投递旧事件，不能把刚释放的 ID 写回去。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        release = orch.affiliation.release_native_session_id
        released, proceed = asyncio.Event(), asyncio.Event()

        async def hold_after_release(sid, native_id):
            """在旧路由已清除时暂停，模拟登记和重置交错。"""
            await release(sid, native_id)
            released.set()
            await proceed.wait()

        monkeypatch.setattr(orch.affiliation, "release_native_session_id", hold_after_release)
        reset = asyncio.create_task(orch.pool.save_binding(session, "claude_sdk", None, fresh=True))
        try:
            await asyncio.wait_for(released.wait(), 5)
            stale = Event.create(
                session.id, 1, EventType.ITERATION_START, {"session_id": "ses-old"}
            )
            register = asyncio.create_task(orch._register_session(stale))
            await asyncio.sleep(0)
        finally:
            proceed.set()
        await asyncio.wait_for(asyncio.gather(reset, register), 5)
        _assert_binding(orch, session, "claude_sdk", None)
        assert await orch._resolve_hook_session("ses-old") is None
        assert await orch.run_store.find_session_by_native_id("ses-old") is None


async def test_cancelled_registration_finishes_before_reset(tmp_path, monkeypatch):
    """停止执行时取消正在登记的任务，重置必须等它完成路由写入。"""
    async with _controller(tmp_path) as orch:
        session = await orch.pool.create(SessionConfig(name="worker", cwd=str(tmp_path)))
        started, proceed = asyncio.Event(), asyncio.Event()
        write = orch.run_store.set_session_native_id

        async def hold_write(sid, native_id):
            """暂停已经开始的登记，直到取消请求到达。"""
            started.set()
            await proceed.wait()
            await write(sid, native_id)

        monkeypatch.setattr(orch.run_store, "set_session_native_id", hold_write)
        event = Event.create(session.id, 1, EventType.ITERATION_START, {"session_id": "old"})
        register = asyncio.create_task(orch._register_session(event))
        await asyncio.wait_for(started.wait(), 5)
        register.cancel()
        await asyncio.sleep(0)
        register.cancel()
        proceed.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(register, 5)
        assert orch.resolve_cli_session_id("old") == session.id
        assert await orch.run_store.find_session_by_native_id("old") == session.id
        await orch.pool.save_binding(session, "claude_sdk", None, fresh=True)
        assert await orch._resolve_hook_session("old") is None


async def test_rollback_failure_surfaces_after_cancellation(tmp_path, monkeypatch, driver_calls):
    """取消后未能恢复旧记录时，调用方必须知道持久化状态已不可靠。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        monkeypatch.setattr(orch.pool, "persist", AsyncMock(side_effect=[True, False]))
        monkeypatch.setattr(
            orch.affiliation,
            "release_native_session_id",
            AsyncMock(side_effect=asyncio.CancelledError),
        )
        with pytest.raises(RuntimeError, match="Failed to restore driver binding"):
            await orch.pool.save_binding(session, "claude_sdk", None, fresh=True)
        assert session.native_session_id == "ses-old"
