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

"""同目录单实例文件锁守卫回归测试。"""

from __future__ import annotations

import asyncio
import sqlite3
from typing import TYPE_CHECKING

import pytest

from workflow_controller.config.settings import AppConfig, ReviewerConfig, SessionConfig
from workflow_controller.core import orchestrator as orchestrator_module
from workflow_controller.core.orchestrator import InstanceAlreadyRunningError, Orchestrator

if TYPE_CHECKING:
    from pathlib import Path


class _BlockingLoop:
    """loop 启动后阻塞在 run() 里（模拟 query 进行中）。"""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._current_session = None
        self._running = False
        self.evaluator = None

    async def take_over(self, session) -> None:
        self._current_session = session
        session.loop_status = "yes"
        # 模拟 session.query() 设的 RUNNING 态（_BlockingLoop 跳过了 query）
        from workflow_controller.session.session import SessionState

        session.state = SessionState.RUNNING

    def configure_for_session(self, session, evaluator) -> None:
        self.evaluator = evaluator

    async def run(self) -> None:
        self._running = True
        await self._stop_event.wait()
        self._running = False

    def is_current(self, session) -> bool:
        return self._current_session is session

    def current_session_brief(self):
        session = self._current_session
        if session is None:
            return None
        return {"id": session.id, "name": session.name}

    async def pause_current(self) -> None:
        self._current_session.loop_status = "no"

    def request_stop(self) -> None:
        self._stop_event.set()


class _FailingLoop:
    """request_stop 后抛出异常或阻塞，模拟驱动断流与不可中断形态。"""

    def __init__(self, release_delay_s: float | None) -> None:
        self._stop_event = asyncio.Event()
        self._current_session = None
        self._running = False
        self.evaluator = None
        self._release_delay_s = release_delay_s

    async def take_over(self, session) -> None:
        self._current_session = session
        session.loop_status = "yes"

    def configure_for_session(self, session, evaluator) -> None:
        self.evaluator = evaluator

    async def run(self) -> None:
        self._running = True
        await self._stop_event.wait()
        if self._release_delay_s is None:
            await asyncio.Event().wait()
        raise RuntimeError("driver stream disconnected")

    def is_current(self, session) -> bool:
        return self._current_session is session

    def current_session_brief(self):
        session = self._current_session
        if session is None:
            return None
        return {"id": session.id, "name": session.name}

    async def pause_current(self) -> None:
        self._current_session.loop_status = "no"

    def request_stop(self) -> None:
        """立即或延迟释放等待，覆盖两个 shutdown 等待分支。"""
        if self._release_delay_s == 0:
            self._stop_event.set()
        elif self._release_delay_s is not None:
            asyncio.get_running_loop().call_later(self._release_delay_s, self._stop_event.set)


@pytest.fixture
def _sync_to_thread(monkeypatch):
    """Patch asyncio.to_thread to run synchronously (sandbox workaround)."""

    async def _fake_to_thread(func, /, *args, **kwargs):
        return func(*args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _fake_to_thread)


def _make_config(project_dir: str | Path) -> AppConfig:
    return AppConfig(
        project_dir=str(project_dir),
        reviewer=ReviewerConfig(enabled=False),
        hook_server={"enabled": False},
    )


@pytest.mark.asyncio
async def test_second_instance_rejected_while_first_has_active_session(
    tmp_path: Path,
    monkeypatch,
    _sync_to_thread,
) -> None:
    """回归：旧进程有 session 在跑（sessions 表 state=running）时，
    新进程启动被文件锁拒绝，不会 load_sessions + 激活 + 注入"请继续你之前的工作。"。

    真实 bug：旧进程的 loop 在跑 query，sessions 表 state=running。新进程
    load_sessions() 读到 running → 归一 IDLE → 激活 → 注入同一 SDK 会话 →
    双引擎并发写事件流 → 前端 iteration 2-3 跳转。文件锁从源头拒绝新进程启动。
    """
    config = _make_config(tmp_path)
    orch_a = Orchestrator(config, default_project_dir=tmp_path)

    # 旧进程启动并激活一个 session（loop 在后台跑）
    loops: list[_BlockingLoop] = []
    monkeypatch.setattr(
        orch_a, "_new_loop", lambda _sid: loops.append(_BlockingLoop()) or loops[-1]
    )
    await orch_a.start()
    session = await orch_a.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="test",
        )
    )
    await asyncio.sleep(0)  # 让 _run_session_runtime 开始
    # _BlockingLoop 跳过了 session.query()，手动 persist 使 sessions 表 state=running
    await orch_a.pool.persist(session)

    # 验证旧进程的 session 确实在跑
    assert len(loops) == 1
    assert loops[0]._running is True
    db_path = tmp_path / ".workflow-controller" / "events.db"
    with sqlite3.connect(str(db_path)) as conn:
        row = conn.execute("SELECT state FROM sessions WHERE id = ?", (session.id,)).fetchone()
    assert row is not None and row[0] == "running"

    # 新进程尝试启动 → 应被文件锁拒绝
    orch_b = Orchestrator(config, default_project_dir=tmp_path)
    with pytest.raises(InstanceAlreadyRunningError, match="已有 controller 实例运行"):
        await orch_b.start()

    # 新进程的 pool 不会 load_sessions，不会激活 session
    assert orch_b.pool.get(session.id) is None

    await orch_a.shutdown()


@pytest.mark.asyncio
async def test_different_dir_instances_coexist(tmp_path: Path, _sync_to_thread) -> None:
    """不同目录的实例互不影响。"""
    dir_a = tmp_path / "project-a"
    dir_b = tmp_path / "project-b"
    dir_a.mkdir()
    dir_b.mkdir()

    orch_a = Orchestrator(_make_config(dir_a), default_project_dir=dir_a)
    orch_b = Orchestrator(_make_config(dir_b), default_project_dir=dir_b)

    await orch_a.start()
    await orch_b.start()  # 不同目录，不应被拒绝

    await orch_a.shutdown()
    await orch_b.shutdown()


@pytest.mark.asyncio
async def test_lock_released_after_shutdown(tmp_path: Path, _sync_to_thread) -> None:
    """旧实例 shutdown 后，新实例可正常启动。"""
    config = _make_config(tmp_path)
    orch_a = Orchestrator(config, default_project_dir=tmp_path)
    await orch_a.start()
    await orch_a.shutdown()

    # 旧实例已 shutdown，锁已释放，新实例应可正常启动
    orch_b = Orchestrator(config, default_project_dir=tmp_path)
    await orch_b.start()
    await orch_b.shutdown()


@pytest.mark.asyncio
async def test_shutdown_consumes_exceptions_from_failing_runtime_tasks(
    tmp_path: Path,
    monkeypatch,
    caplog,
    _sync_to_thread,
) -> None:
    """回归：shutdown 消费已完成 task 异常，并取消最终仍存活的 task。"""
    orch = Orchestrator(_make_config(tmp_path), default_project_dir=tmp_path)
    loops = [_FailingLoop(0), _FailingLoop(None)]
    monkeypatch.setattr(
        orch,
        "_new_loop",
        lambda _session_id: loops.pop(0),
    )
    monkeypatch.setattr(orchestrator_module, "RUNTIME_GRACEFUL_DRAIN_S", 0.01)
    monkeypatch.setattr(orchestrator_module, "SESSION_DRAIN_TIMEOUT_S", 0.02)
    monkeypatch.setattr(orchestrator_module, "RUNTIME_CANCEL_DRAIN_S", 0.01)
    await orch.start()
    await orch.start_session_with_config(
        SessionConfig(
            name="immediate-worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="test",
        )
    )
    await orch.start_session_with_config(
        SessionConfig(
            name="stuck-worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="test",
        )
    )
    await asyncio.sleep(0)
    tasks = list(orch._loop_tasks.values())

    await orch.shutdown()

    assert str(tasks[0].exception()) == "driver stream disconnected"
    assert tasks[1].cancelled()
    assert "1 runtime task(s) remained after 0.02s drain; cancelling" in caplog.text


@pytest.mark.asyncio
async def test_lock_released_when_shutdown_step_raises(
    tmp_path: Path,
    monkeypatch,
    _sync_to_thread,
) -> None:
    """回归：shutdown 中途抛异常时仍释放单实例锁。"""
    orch = Orchestrator(_make_config(tmp_path), default_project_dir=tmp_path)
    await orch.start()

    async def raise_shutdown_error() -> None:
        raise RuntimeError("shutdown failed")

    monkeypatch.setattr(orch.bus, "stop", lambda: raise_shutdown_error())
    with pytest.raises(RuntimeError, match="shutdown failed"):
        await orch.shutdown()

    orch_b = Orchestrator(_make_config(tmp_path), default_project_dir=tmp_path)
    await orch_b.start()
    await orch_b.shutdown()


@pytest.mark.asyncio
async def test_lock_released_when_shutdown_cancelled(
    tmp_path: Path,
    monkeypatch,
    _sync_to_thread,
) -> None:
    """回归：shutdown 被取消时仍释放单实例锁。"""
    orch = Orchestrator(_make_config(tmp_path), default_project_dir=tmp_path)
    await orch.start()

    async def wait_for_cancel() -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(orch.bus, "stop", lambda: wait_for_cancel())
    task = asyncio.create_task(orch.shutdown())
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    orch_b = Orchestrator(_make_config(tmp_path), default_project_dir=tmp_path)
    await orch_b.start()
    await orch_b.shutdown()
