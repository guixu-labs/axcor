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

"""多会话与单实例守卫测试共用的阻塞循环替身。"""

from __future__ import annotations

import asyncio

from workflow_controller.session.session import SessionState


class BlockingLoop:
    """loop 启动后阻塞在 run() 里，模拟正在运行的查询循环。"""

    def __init__(self, *, mark_running: bool = False) -> None:
        self._stop_event = asyncio.Event()
        self._current_session = None
        self._current_task = None
        self._running = False
        self._mark_running = mark_running
        self.evaluator = None

    @property
    def is_running(self) -> bool:
        """返回阻塞循环当前是否处于运行态。"""
        return self._running

    async def take_over(self, session) -> None:
        """接管会话，按需置为 RUNNING 态。"""
        self._current_session = session
        session.loop_status = "yes"
        if self._mark_running:
            session.state = SessionState.RUNNING

    def configure_for_session(self, session, evaluator) -> None:
        """记录会话对应的评估器。"""
        self.evaluator = evaluator

    async def run(self) -> None:
        """持续阻塞直到收到停止信号。"""
        self._running = True
        await self._stop_event.wait()
        self._running = False

    def is_current(self, session) -> bool:
        """判断给定会话是否为当前接管会话。"""
        return self._current_session is session

    def current_session_brief(self):
        """返回当前接管会话的摘要字典。"""
        session = self._current_session
        if session is None:
            return None
        return {"id": session.id, "name": session.name}

    async def pause_current(self) -> None:
        """将当前接管会话的循环状态标记为停止。"""
        self._current_session.loop_status = "no"

    def request_stop(self) -> None:
        """唤醒并结束阻塞循环。"""
        self._stop_event.set()
