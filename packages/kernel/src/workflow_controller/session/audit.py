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

"""离线文件审计所需的会话树、工具关联和事件记录。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.transcript import read_audit_source as read_audit_source

if TYPE_CHECKING:
    from workflow_controller.session.events import Event


@dataclass(slots=True)
class AuditSource:
    """供文件归因插件匹配捕获记录的会话证据。"""

    session: dict[str, Any]
    events: list[Event]
    session_ids: list[str]
    parent_by_session: dict[str, str | None]
    parent_tool_by_session: dict[str, str]
    warnings: list[str]
    producer: str = ""
    coverage: dict[str, Any] = field(default_factory=dict)
