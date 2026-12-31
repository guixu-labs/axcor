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

"""协议成员与只读事件快照。"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class EventName(Enum):
    """协议枚举只声明事件的本地名称。"""


@dataclass(frozen=True, slots=True)
class Event:
    """事件类型和命名空间由总线确定，业务数据保存在独立快照中。"""

    event_type: EventName
    namespace: str
    _payload_json: bytes = field(repr=False)

    @property
    def payload(self) -> dict[str, Any]:
        """每次读取返回独立的 JSON 对象。"""
        payload: dict[str, Any] = json.loads(self._payload_json)
        return payload
