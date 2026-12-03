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

"""shutdown 超时后强制停止驱动子进程的回归测试。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from workflow_controller.config.settings import AppConfig, ReviewerConfig, SessionConfig
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.session.session import SessionState

if TYPE_CHECKING:
    from pathlib import Path


class _StuckLoop:
    """loop 卡在 run() 里，request_stop 不解锁（模拟长 query 阻塞）。"""

    def __init__(self) -> None:
        self._current_session = None
        self._current_task = None
        self._running = False
        self.evaluator = None
        self.stop_called = False

    async def take_over(self, session) -> None:
        self._current_session = session
        session.loop_status = "yes"

    def configure_for_session(self, session, evaluator) -> None:
        self.evaluator = evaluator

    async def run(self) -> None:
        self._running = True
        # 模拟卡在 query 里：request_stop 设了 stop_called 但 run 不退出
        # 真实场景是 async for event in session.query() 阻塞
        await asyncio.Event().wait()  # 永不 set 的 Event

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
        self.stop_called = True
        # 不解锁 run()——模拟 loop 卡在 query 里检查不到 _stop_event。
        # 与真实 SingleLoopEngine.request_stop 的差异：真实引擎还会 cancel
        # _current_task，但 cancel 只在 query 返回后才送达（底层阻塞在
        # executor/to_thread 读上）；此处故意不 cancel，否则 Event().wait()
        # 会立即响应 cancel，测不到超时 fallback 路径。


class _ResponsiveLoop:
    """loop 收到 request_stop 后即退出（模拟正常 query 结束后正常退出）。"""

    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self._current_session = None
        self._running = False
        self.evaluator = None

    async def take_over(self, session) -> None:
        self._current_session = session
        session.loop_status = "yes"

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


@pytest.fixture
def _sync_to_thread(monkeypatch):
    """Patch asyncio.to_thread to run synchronously (sandbox workaround)."""

    async def _fake_to_thread(func, /, *args, **kwargs):
        return func(*args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _fake_to_thread)


@pytest.mark.asyncio
async def test_shutdown_kills_driver_even_when_loop_blocked(
    tmp_path: Path,
    monkeypatch,
    _sync_to_thread,
) -> None:
    """回归：loop 卡住时 shutdown 仍执行 pool.stop_all()，session 落终态。

    旧代码用 asyncio.gather 无超时等 loop 退出，loop 卡在 query 里时
    pool.stop_all() 永远走不到 → sessions 表残留 state=running。
    新代码用 asyncio.wait + 超时，超时后继续执行 pool.stop_all()。
    """
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orch = Orchestrator(config, default_project_dir=tmp_path)

    loops: list[_StuckLoop] = []

    def factory(_session_id: str) -> _StuckLoop:
        loop = _StuckLoop()
        loops.append(loop)
        return loop

    monkeypatch.setattr(orch, "_new_loop", factory)

    # 启动一个 session
    session = await orch.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="test",
        )
    )
    await asyncio.sleep(0)  # 让 _run_session_runtime 开始

    assert len(loops) == 1
    assert loops[0]._running is True  # loop 正在阻塞运行

    # 用极短超时加速测试（模拟 loop 不退出）
    monkeypatch.setattr("workflow_controller.core.orchestrator.RUNTIME_GRACEFUL_DRAIN_S", 0.1)

    # shutdown 不应死等
    await asyncio.wait_for(orch.shutdown(), timeout=30.0)

    # 关键断言：session 已落终态（而非残留 state=running）
    assert session.state is SessionState.STOPPED
    assert session.loop_status == "no"

    # pool.stop_all 已执行（session 被 stop 过）
    assert loops[0].stop_called is True


@pytest.mark.asyncio
async def test_shutdown_completes_fast_on_graceful_exit(
    tmp_path: Path,
    monkeypatch,
    _sync_to_thread,
) -> None:
    """正常退出路径：loop 在超时内退出时 shutdown 快速完成。"""
    config = AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    orch = Orchestrator(config, default_project_dir=tmp_path)

    loops: list[_ResponsiveLoop] = []

    def factory(_session_id: str) -> _ResponsiveLoop:
        loop = _ResponsiveLoop()
        loops.append(loop)
        return loop

    monkeypatch.setattr(orch, "_new_loop", factory)

    session = await orch.start_session_with_config(
        SessionConfig(
            name="worker",
            role="worker",
            cwd=str(tmp_path),
            initial_prompt="test",
        )
    )
    await asyncio.sleep(0)

    # 手动让 loop 退出（模拟正常 query 结束后 loop 自行退出）
    loops[0].request_stop()
    await asyncio.sleep(0.1)  # 等 loop 退出

    # shutdown 应快速完成（loop 已退出，不触发超时）
    await asyncio.wait_for(orch.shutdown(), timeout=10.0)

    assert session.state is SessionState.STOPPED
