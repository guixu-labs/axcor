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

"""每条订阅一条无界 FIFO 队列和一个消费协程。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from .model import Event, EventName

logger = logging.getLogger(__name__)

type Handler = Callable[[Event], Awaitable[None]]


class Subscription:
    """对外只提供注销能力，投递入口由总线持有。"""

    def __init__(self, consumer: Consumer) -> None:
        """保留当前订阅的句柄。"""
        self._consumer = consumer

    async def close(self, *, timeout: float = 5) -> None:
        """停止接收并排空，回调自行注销时不等待自身。"""
        await close_consumers((self._consumer,), timeout)


class Consumer:
    """按入队顺序逐条调用订阅者的回调。"""

    def __init__(
        self, handlers: dict[EventName, Handler], detach: Callable[[Consumer], None]
    ) -> None:
        """接管已校验的回调快照，任务退出后从总线移除。"""
        self._handlers = handlers
        queue: asyncio.Queue[Event | None] = asyncio.Queue()
        self._queue: asyncio.Queue[Event | None] | None = queue
        self.task: asyncio.Task[None] | None = asyncio.get_running_loop().create_task(
            self._run(queue)
        )

        def on_done(_: asyncio.Task[None]) -> None:
            """断开订阅句柄到已取消任务的引用，避免异常栈保留积压队列。"""
            self.task = None
            self._queue = None
            self._handlers.clear()
            detach(self)

        self.task.add_done_callback(on_done)

    def offer(self, event: Event) -> None:
        """只给仍在接收的匹配订阅入队。"""
        if self._queue is not None and event.event_type in self._handlers:
            self._queue.put_nowait(event)

    def stop(self) -> None:
        """将结束标记排在已接收的通知之后。"""
        if self._queue is not None:
            self._queue.put_nowait(None)
            self._queue = None

    async def _run(self, queue: asyncio.Queue[Event | None]) -> None:
        """普通异常只影响当前通知，日志不包含 payload 或异常正文。"""
        while (event := await queue.get()) is not None:
            assert self.task is not None
            try:
                await self._handlers[event.event_type](event)
            except (Exception, asyncio.CancelledError) as exc:
                # 等待的操作被取消时只跳过当前通知，消费任务自身被取消则退出。
                if isinstance(exc, asyncio.CancelledError) and self.task.cancelling():
                    raise
                logger.error(
                    "Event handler failed for %s:%s (%s)",
                    event.namespace,
                    event.event_type.value,
                    type(exc).__name__,
                )
            # 回调可能捕获取消后正常返回，此时也不能再开始下一条。
            if self.task.cancelling():
                return
            del event


async def close_consumers(consumers: Iterable[Consumer], timeout: float) -> None:
    """先让全部订阅停止接收，再按照同一排空期限等待。"""
    tasks = set()
    for consumer in consumers:
        consumer.stop()
        task = consumer.task
        if task is not None and task is not asyncio.current_task() and not task.done():
            tasks.add(task)
    if not tasks:
        return
    _, pending = await asyncio.wait(tasks, timeout=timeout)
    if pending:
        for task in pending:
            task.cancel()
        # 允许取消送达，但不能在排空期限过后又无限等待。
        _, running = await asyncio.wait(pending, timeout=0)
        if running:
            raise TimeoutError(f"{len(running)} event subscriber(s) still running")
