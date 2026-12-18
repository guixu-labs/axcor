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

"""插件向宿主提交历史会话时使用的输入和写入回执。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from pathlib import Path


@dataclass(frozen=True, slots=True, kw_only=True)
class HistoryToolCall:
    """已完成的工具调用，子会话关联由归档来源提供。"""

    call_id: str
    name: str
    arguments: object
    output: str
    started_ms: int
    ended_ms: int
    is_error: bool = False
    child_id: str = ""


@dataclass(frozen=True, slots=True, kw_only=True)
class HistoryMessage:
    """按原始顺序排列的主会话消息。"""

    role: str
    text: str
    started_ms: int
    reasoning: tuple[str, ...] = ()
    tools: tuple[HistoryToolCall, ...] = ()
    finish_reason: str = ""


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionHistory:
    """用于创建可续接会话的完整消息序列。"""

    native_session_id: str
    title: str
    model: str
    origin_cwd: str
    messages: tuple[HistoryMessage, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionWriteResult:
    """目标存储、续接环境和各子会话在父会话中的派发位置。"""

    database_path: Path
    env_overrides: dict[str, str]
    task_part_ids: dict[str, str]
    message_count: int
    part_count: int


class ArchiveToolAdapter(Protocol):
    """重建时将归档中的原生工具约定转换为文件操作。"""

    @property
    def supported_frameworks(self) -> frozenset[str]:
        """可识别的归档来源。"""
        ...

    def normalize_tool_name(self, name: str) -> str:
        """获取工具的公共名称。"""
        ...

    def file_path(self, args: dict[str, Any]) -> str:
        """从工具输入提取文件路径。"""
        ...

    def apply_edits(self, content: str, tool: str, args: dict[str, Any]) -> tuple[str, list[int]]:
        """返回替换后的文本以及未匹配的编辑下标。"""
        ...


class HistoryWriter(Protocol):
    """归档恢复目标驱动的工作目录和写入能力。"""

    @property
    def driver_id(self) -> str:
        """可直接交给驱动工厂的绑定键。"""
        ...

    def project_config_exists(self, cwd: Path) -> bool:
        """查询目标项目是否已有原生配置。"""
        ...

    def remove_project_config(self, cwd: Path) -> list[str]:
        """清理此次重建生成的配置目录。"""
        ...

    def write_session(
        self, history: SessionHistory, *, target_cwd: Path, source_db: Path | None = None
    ) -> SessionWriteResult:
        """写入归一化的归档历史，返回恢复配置。"""
        ...
