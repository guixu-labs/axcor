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
import sqlite3
import threading
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from workflow_controller.api.core_api import boot
from workflow_controller.api.http.app import create_app
from workflow_controller.config.settings import AppConfig, LoopConfig, SessionConfig
from workflow_controller.core.loop import LoopStatus
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.driver.claude import ClaudeSDKDriver
from workflow_controller.driver.opencode import OpenCodeDriver
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session, SessionState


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


async def test_direct_query_pins_the_validated_driver(monkeypatch, driver_calls):
    """无编排器时构造失败不留绑定，选择供应商后环境改变也不会串驱动。"""
    session = Session(config=SessionConfig(name="worker", runtime="claude_code"))
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "unknown")
    events = [event async for event in session.query("offline")]
    assert events[0].event_type == EventType.ERROR
    assert session.driver_id is None

    async def switch_env(index, model):
        """模拟供应商变更回调期间环境发生变化。"""
        monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER")

    rotator = Mock()
    rotator.resolve_available_provider.return_value = 1
    rotator.get_provider.return_value.model = "model"
    rotator.resolve_provider_binding.return_value = rotator.provider_settings.return_value = None
    session.config.provider_index = 0
    session.set_auth_rotator(rotator)
    session.set_provider_change_callback(switch_env)
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "opencode")
    async for _ in session.query("offline"):
        pass
    assert rotator.resolve_available_provider.call_args.kwargs["runtime"] == "opencode"
    assert session.driver_id == "opencode"
    session.native_session_id = "ses-old"
    async for _ in session.query("offline", iteration=2):
        pass
    assert driver_calls == [(OpenCodeDriver, None), (OpenCodeDriver, "ses-old")]


async def test_resume_after_controller_restart(tmp_path, monkeypatch, driver_calls):
    """重建控制器后把原生 ID 交还 OpenCode，不能发给 Claude。"""
    async with _controller(tmp_path) as first:
        prepare_session = Session.prepare_execution

        async def check_request(session, driver, binding, config, **kwargs):
            """校验准备副本保留用户别名，环境再变也不会改变本次选择。"""
            assert config.runtime == session.config.runtime == "claude_code"
            assert isinstance(driver, OpenCodeDriver)
            monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "claude_sdk")
            await prepare_session(session, driver, binding, config, **kwargs)

        monkeypatch.setattr(Session, "prepare_execution", check_request)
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


@pytest.mark.parametrize("invalid", [7, None])
async def test_damaged_binding_is_read_only_after_restart(
    tmp_path, monkeypatch, driver_calls, caplog, invalid
):
    """混合库中的坏绑定保留会话记录、路由和事件，不能将 OpenCode ID 回交 Claude。"""
    async with _controller(tmp_path) as first:
        bad = await _start_worker(first, monkeypatch)
        legacy = await first.pool.create(SessionConfig(name="legacy", runtime="opencode"))

    db = tmp_path / ".workflow-controller" / "events.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            "UPDATE sessions SET config_json=json_set(config_json, '$.driver_id', ?) WHERE id=?",
            (invalid, bad.id),
        )
        conn.execute(
            "UPDATE sessions SET config_json=json_remove(config_json, '$.driver_id'), "
            "native_session_id='ses-legacy' WHERE id=?",
            (legacy.id,),
        )

    def snapshot():
        """用独立连接核实关机后仍保存原记录。"""
        with sqlite3.connect(db) as conn:
            return (
                conn.execute("SELECT * FROM sessions WHERE id=?", (bad.id,)).fetchone(),
                conn.execute("SELECT * FROM events WHERE session_id=?", (bad.id,)).fetchall(),
                # boot 会正常重算隐式 Run 的运行状态，只比较持久身份。
                conn.execute(
                    "SELECT run_id,kind,labels,created_at FROM runs WHERE run_id=?", (bad.run_id,)
                ).fetchone(),
                conn.execute(
                    "SELECT run_id,native_session_id FROM run_sessions WHERE session_id=?",
                    (bad.id,),
                ).fetchone(),
            )

    before = snapshot()
    assert all(before) and before[-1] == (bad.run_id, "ses-old")
    orch, api = await boot(first.config, tmp_path / "config.yaml", settings_dir=tmp_path)
    try:
        assert snapshot() == before
        assert orch.affiliation.resolve(bad.id).run_id == bad.run_id
        assert orch.pool.get(bad.id) is None
        assert orch.pool.get(legacy.id).bound_driver_id == "opencode"
        assert api.session.locate_transcript_source(bad.id)["ok"] is False
        for action in (
            orch.resume_session,
            orch.continue_session,
            orch.play_session,
            orch.restart_session,
        ):
            with pytest.raises(ValueError, match="driver_id"):
                await action(bad.id)

        app = create_app()
        app.state.api = api
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            rows = {r["id"]: r for r in (await client.get("/api/v1/sessions")).json()}
            assert rows[legacy.id]["error"] is None
            path = f"/api/v1/sessions/{bad.id}"
            info = (await client.get(path)).json()
            assert info == rows[bad.id] and "driver_id" in info["error"]
            assert info["native_session_id"] == "ses-old" and info["run_id"] == bad.run_id
            notify = Mock()
            monkeypatch.setattr(api.run._coord, "_notify_session_control_applied", notify)
            for prefix, status, field in (
                ("/api/v1", 400, "text"),
                (f"/api/v1/runs/{bad.run_id}", 409, "prompt"),
            ):
                url = f"{prefix}/sessions/{bad.id}"
                for action in ("resume", "send", "inject"):
                    body = {} if action == "resume" else {field: "hi"}
                    response = await client.post(f"{url}/{action}", json=body)
                    assert response.status_code == status
                    assert "driver_id" in response.json()["detail"]
            notify.assert_not_called()
            assert snapshot() == before
        with pytest.raises(ValueError, match="driver_id"):
            await orch.inject_feedback(bad.id, "feedback")
        await api.session.inject_prompt(legacy.id, "manual")
        assert await orch.pool.get(legacy.id).poll_manual_prompt() == "manual"
        assert sum(bad.id in r.message and "driver_id" in r.message for r in caplog.records) == 1
        assert not any(r.exc_info and bad.id in r.message for r in caplog.records)
        assert driver_calls == [(OpenCodeDriver, None)]
    finally:
        await orch.shutdown()
    assert snapshot() == before


@pytest.mark.parametrize("failure", ["roster", "route", "route_cancel"])
async def test_native_registration_failure_stops_loop(tmp_path, monkeypatch, driver_calls, failure):
    """第一轮登记失败时停止，不让第二轮冷启动或产生完成结局。"""
    async with _controller(tmp_path) as orch:
        store = orch.event_router.store_session
        failed = False

        async def fail_first_id(sid, **fields):
            """只拦截首次携带原生 ID 的写入，允许后续失败终态落库。"""
            nonlocal failed
            if fields["native_session_id"] and not failed:
                failed = True
                raise OSError("roster unavailable")
            await store(sid, **fields)

        async def cancel_during_cleanup():
            """登记失败后，在调用方等待驱动清理期间连续取消两次。"""
            worker = orch.pool.get_by_name("worker")
            task = orch._loop_tasks[worker.id]
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()

        with monkeypatch.context() as patch:
            kill = AsyncMock(
                side_effect=cancel_during_cleanup if failure == "route_cancel" else None
            )
            patch.setattr(OpenCodeDriver, "kill", kill)
            if failure == "roster":
                patch.setattr(orch.event_router, "store_session", fail_first_id)
            else:
                patch.setattr(
                    orch.run_store,
                    "set_session_native_id",
                    AsyncMock(side_effect=OSError("route unavailable")),
                )
            session = await orch.start_session_with_config(
                SessionConfig(
                    name="worker",
                    runtime="opencode",
                    cwd=str(tmp_path),
                    initial_prompt="offline",
                    loop=LoopConfig(
                        max_iterations=2, evaluator="pass_through", question_detect=False
                    ),
                )
            )
            assert await orch.wait_session_done(session.id, wait_timeout=5)
        assert driver_calls == [(OpenCodeDriver, None)]
        kill.assert_awaited_once()
        assert session.driver is None
        row = orch.event_router.get_session_sync(session.id)
        assert row is not None
        assert row["state"] == session.state.value == SessionState.FAILED.value
        assert row["loop_status"] == session.loop_status == "no"
        assert row["stop_reason"] == session.stop_reason == "error"
        assert row["result"] == session.result == "fail"
        assert session.last_error and row["last_error"] == session.last_error
        events = await orch.event_router.get_events(session.id)
        outcomes = [e.data for e in events if e.event_type == EventType.SESSION_OUTCOME]
        assert [(e["kind"], e["last_error"]) for e in outcomes] == [("failed", session.last_error)]
        assert orch.resolve_cli_session_id("ses-old") is None
        assert await orch.run_store.find_session_by_native_id("ses-old") is None
        native_id = None if failure == "roster" else "ses-old"
        assert row["native_session_id"] == session.native_session_id == native_id

        await orch.resume_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        assert driver_calls == [(OpenCodeDriver, None), (OpenCodeDriver, native_id)]
        assert await orch.run_store.find_session_by_native_id("ses-old") == session.id


async def test_registration_failure_waits_for_driver_cleanup(tmp_path, monkeypatch):
    """等待驱动流异步收尾，清理报错也不能覆盖登记错误或再发结局。"""
    async with _controller(tmp_path) as orch:
        session = await orch.pool.create(
            SessionConfig(name="worker", runtime="opencode", cwd=str(tmp_path))
        )
        closed = asyncio.Event()

        async def stream():
            """在首个事件被拒绝后模拟异步清理失败。"""
            try:
                yield Event.create(
                    session.id, 1, EventType.ITERATION_START, {"session_id": "native"}
                )
            finally:
                await asyncio.sleep(0)
                closed.set()
                raise OSError("cleanup failed")

        monkeypatch.setattr(OpenCodeDriver, "query", Mock(return_value=stream()))
        monkeypatch.setattr(
            orch.run_store, "set_session_native_id", AsyncMock(side_effect=OSError("route failed"))
        )
        await orch.play_session(session.id)
        assert await orch.wait_session_done(session.id, wait_timeout=5)
        assert closed.is_set() and session.driver is None
        assert session.last_error and "route failed" in session.last_error
        events = await orch.event_router.get_events(session.id)
        assert [e.data["kind"] for e in events if e.event_type == EventType.SESSION_OUTCOME] == [
            "failed"
        ]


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


async def test_reviewer_update_waits_for_restart_commit(tmp_path, monkeypatch, driver_calls):
    """清空路由后并发修改 Reviewer，重载时保留新绑定和用户更新。"""
    async with _controller(tmp_path) as orch:
        session = await _start_worker(orch, monkeypatch)
        release = orch.affiliation.release_native_session_id
        cleared, proceed = asyncio.Event(), asyncio.Event()

        async def hold_after_clear(sid, native_id):
            """在 SQLite 清空路由和内存切换之间暂停。"""
            await release(sid, native_id)
            cleared.set()
            await proceed.wait()

        monkeypatch.setattr(orch.affiliation, "release_native_session_id", hold_after_clear)
        monkeypatch.setattr(
            orch, "_ensure_session_reviewer", AsyncMock(side_effect=RuntimeError("reviewer failed"))
        )
        restart = asyncio.create_task(orch.restart_session(session.id))
        try:
            await asyncio.wait_for(cleared.wait(), 5)
            update = asyncio.create_task(orch.set_session_reviewer_mode(session.id, "manual"))
            await asyncio.sleep(0)
            assert session.config.reviewer.mode == "manual"
        finally:
            proceed.set()
        with pytest.raises(RuntimeError, match="reviewer failed"):
            await asyncio.wait_for(restart, 5)
        await asyncio.wait_for(update, 5)

        _assert_binding(orch, session, "claude_sdk", None)
        assert session.config.reviewer.mode == "manual"
        assert orch.resolve_cli_session_id("ses-old") is None
        assert await orch.run_store.find_session_by_native_id("ses-old") is None
        assert orch.pool.discard(session.id)
        restored = orch.pool.restore_from_store(session.id)
        assert restored is not None and restored.config.reviewer.mode == "manual"
        _assert_binding(orch, restored, "claude_sdk", None)
        assert await orch._resolve_hook_session("ses-old") is None
