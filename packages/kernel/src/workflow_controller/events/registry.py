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

"""按协议包登记事件定义和发布权。"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from weakref import WeakKeyDictionary

from pydantic import BaseModel, ConfigDict, JsonValue, TypeAdapter

from .model import Event, EventName

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Mapping

_KERNEL = "kernel"
_NAME = re.compile(r"[a-z][a-z0-9_-]*")
_JSON = TypeAdapter(dict[str, JsonValue], config=ConfigDict(strict=True, allow_inf_nan=False))


def _package(name: EventName) -> str:
    """按定义模块的所属包取名，兼容包自身的 __init__.py 和独立脚本。"""
    module_name = type(name).__module__
    module = sys.modules.get(module_name)
    if module is None:
        raise ValueError(f"unknown event module: {module_name}")
    spec = module.__spec__
    namespace = spec.parent if spec and spec.parent else module_name
    if namespace.split(".", 1)[0] == _KERNEL:
        raise ValueError("reserved kernel namespace")
    return namespace


@dataclass(frozen=True, slots=True)
class _Definition:
    """登记后固定命名空间和校验模型。"""

    namespace: str
    schema: type[BaseModel]


@dataclass(frozen=True, eq=False, slots=True, weakref_slot=True)
class Publisher:
    """只允许发布获授权的事件。"""

    _registry: Registry

    def revoke(self) -> None:
        """停止该句柄后续的发布。"""
        self._registry.revoke(self)

    async def publish(self, event_type: EventName, payload: dict[str, Any]) -> Event:
        """固定原始 JSON 内容，校验成功后投递到匹配的订阅。"""
        definition = self._registry.definition(self, event_type)
        encoded = _JSON.dump_json(_JSON.validate_python(payload))
        definition.schema.model_validate_json(encoded, strict=True)
        event = Event(event_type, definition.namespace, encoded)
        # 模型校验可以执行应用代码，投递前再次确认句柄仍然有效。
        self._registry.definition(self, event_type)
        await self._registry.dispatch(event)
        return event


class Registry:
    """维护一条总线的类型目录与授权记录。"""

    def __init__(self, dispatch: Callable[[Event], Awaitable[None]]) -> None:
        """用完整名称查重，用枚举成员身份鉴别协议。"""
        self.dispatch = dispatch
        self._members: set[EventName] = set()
        self._names: set[tuple[str, str]] = set()
        self._publishers: WeakKeyDictionary[Publisher, dict[EventName, _Definition]] = (
            WeakKeyDictionary()
        )
        self.closed = False

    def require_open(self) -> None:
        """关停后拒绝新操作。"""
        if self.closed:
            raise RuntimeError("event bus is closed")

    def register(
        self,
        names: type[EventName] | Iterable[EventName],
        schemas: Mapping[EventName, type[BaseModel]],
        *,
        kernel: bool = False,
    ) -> Publisher:
        """检查整批定义后再更新目录，保留枚举别名用于查重。"""
        self.require_open()
        members = names.__members__.values() if isinstance(names, type) else names
        models = dict(schemas)
        batch: dict[EventName, _Definition] = {}
        keys: set[tuple[str, str]] = set()
        for name in members:
            if (
                not isinstance(name, EventName)
                or not isinstance(name.value, str)
                or not _NAME.fullmatch(name.value)
            ):
                raise ValueError("expected an EventName with a local name")
            # 订阅者先构造回调字典，按字符串比较会在调用 subscribe 前合并不同包的同名事件。
            if type(name).__eq__ is not object.__eq__:
                raise ValueError("use plain EventName members with identity equality")
            namespace = _KERNEL if kernel else _package(name)
            key = (namespace, name.value)
            if key in keys:
                raise ValueError(f"duplicate event: {namespace}:{name.value}")
            model = models.get(name)
            if not isinstance(model, type) or not issubclass(model, BaseModel):
                raise ValueError("expected a Pydantic model for each event")
            keys.add(key)
            batch[name] = _Definition(namespace, model)
        if not batch or batch.keys() != models.keys():
            raise ValueError("every event must have exactly one schema")
        # 调用方的迭代器可能在遍历期间关闭总线或完成另一批注册。
        self.require_open()
        if not self._names.isdisjoint(keys) or not self._members.isdisjoint(batch):
            raise ValueError("duplicate event in registered definitions")
        self._members.update(batch)
        self._names.update(keys)
        publisher = Publisher(self)
        self._publishers[publisher] = batch
        return publisher

    def known(self, name: EventName) -> bool:
        """只接受登记时的原枚举成员。"""
        return isinstance(name, EventName) and name in self._members

    def definition(self, publisher: Publisher, name: EventName) -> _Definition:
        """检查句柄是否有权发布该成员。"""
        self.require_open()
        try:
            return self._publishers[publisher][name]
        except KeyError:
            raise PermissionError("unknown event or revoked publisher") from None

    def revoke(self, publisher: Publisher) -> None:
        """注销签发记录，重复撤销无影响。"""
        self._publishers.pop(publisher, None)
