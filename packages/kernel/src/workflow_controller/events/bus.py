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

"""宿主管理的进程内总线。"""

from __future__ import annotations

import asyncio
from functools import partial
from inspect import iscoroutinefunction
from typing import TYPE_CHECKING, Self

from .registry import Publisher, Registry
from .subscription import Consumer, Subscription, close_consumers

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from types import TracebackType

    from pydantic import BaseModel

    from .model import Event, EventName
    from .subscription import Handler


def _is_async_handler(handler: object) -> bool:
    """识别异步函数和异步可调用实例，订阅时不执行用户回调。"""
    while isinstance(handler, partial):
        handler = handler.func
    return callable(handler) and (
        iscoroutinefunction(handler) or iscoroutinefunction(type(handler).__call__)
    )


class EventBus:
    """在单个事件循环中按登记的协议成员广播。"""

    def __init__(self) -> None:
        """创建空总线，订阅时才启动消费任务。"""
        self._registry = Registry(self._dispatch)
        self._consumers: set[Consumer] = set()

    @classmethod
    def with_kernel_events(
        cls, names: type[EventName], *, schemas: Mapping[EventName, type[BaseModel]]
    ) -> tuple[Self, Publisher]:
        """宿主创建总线时登记内核协议，单独保管返回的内核发布权。"""
        bus = cls()
        return bus, bus._registry.register(names, schemas, kernel=True)

    def register_many(
        self,
        names: type[EventName] | Iterable[EventName],
        *,
        schemas: Mapping[EventName, type[BaseModel]],
    ) -> Publisher:
        """按枚举所属包登记事件，返回可直接发布的句柄。"""
        return self._registry.register(names, schemas)

    def subscribe(self, handlers: Mapping[EventName, Handler]) -> Subscription:
        """为选定的事件类型建立一条独立的无界消费队列。"""
        self._registry.require_open()
        callbacks = dict(handlers)
        if not callbacks or not all(self._registry.known(name) for name in callbacks):
            raise ValueError("expected registered event names")
        for name, handler in callbacks.items():
            if not _is_async_handler(handler):
                raise ValueError(f"expected async handler for {name.value}")
        consumer = Consumer(callbacks, self._consumers.discard)
        self._consumers.add(consumer)
        return Subscription(consumer)

    async def _dispatch(self, event: Event) -> None:
        """同步安排所有匹配的投递，连续发布时让已唤醒的消费者获得调度。"""
        for consumer in self._consumers:
            consumer.offer(event)
        if self._consumers:
            await asyncio.sleep(0)

    async def close(self, *, timeout: float = 5) -> None:
        """停止接收新事件，限时排空订阅。"""
        self._registry.closed = True
        await close_consumers(self._consumers, timeout)

    async def __aenter__(self) -> Self:
        """进入宿主生命周期。"""
        self._registry.require_open()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """退出时等待已接纳的通知。"""
        await self.close()
