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

"""转录读取轨的中性数据结构：源格式解析后的统一消息形状。

字段名按 Python 规范用 snake_case；与 opencode/claude 源库列名（camelCase）
的对应关系在各自 reader 的 SQL/取值字符串里对齐。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Iterator

type JSONValue = str | int | float | bool | None | list[JSONValue] | dict[str, JSONValue]


@dataclass
class TokenUsage:
    """单次调用的 token 用量与成本。"""

    total: int | None = None
    input: int | None = None
    output: int | None = None
    reasoning: int | None = None
    cache_read: int | None = None
    cache_write: int | None = None
    cost: float | None = None
    input_messages_tokens: int | None = None
    context_tokens: int | None = None


@dataclass
class ToolCallInfo:
    """工具调用记录：入参/结果 JSON 与执行状态。"""

    tool_call_id: str = ""
    tool_name: str = ""
    args_json: str | None = None
    result_json: str | None = None
    state: str = "ok"
    started_ms: int | None = None  # part state.time.created（epoch 毫秒）


@dataclass(frozen=True, slots=True, kw_only=True)
class Part:
    """有时间或稳定片段标识时保留原值，同一消息内以元组顺序为准。"""

    at_ms: int | None = None
    part_id: str | None = None


@dataclass(frozen=True, slots=True)
class Text(Part):
    """普通文本与思考内容分开。"""

    value: str
    kind: Literal["text", "reasoning"] = "text"


@dataclass(frozen=True, slots=True)
class ToolUse(Part):
    """参数使用已解码的 JSON 值，避免调用方再解析 JSON 字符串。"""

    call_id: str
    name: str
    arguments: JSONValue


@dataclass(frozen=True, slots=True)
class ToolResult(Part):
    """工具结果可以在另一条消息中到达，未知结果与成功分开。"""

    call_id: str
    output: JSONValue
    status: Literal["ok", "error", "cancelled", "unknown"]
    truncated: bool = False
    error: str | None = None


@dataclass(frozen=True, slots=True)
class Child(Part):
    """子会话与派发调用的关联。"""

    child_ref: str
    phase: Literal["start", "stop"]
    call_id: str | None = None
    agent_type: str | None = None
    summary: str | None = None
    tokens: int | None = None


@dataclass(frozen=True, slots=True)
class StepFinish(Part):
    """一次推理步骤的结束信息。"""

    usage: TokenUsage | None = None
    finish_reason: str | None = None
    is_error: bool | None = None


@dataclass
class RawInteraction:
    """读取轨输出的一条源消息。"""

    role: str = "unknown"
    content: str | None = None
    timestamp: str = ""
    time_info: dict[str, int] | None = None  # {created: ms, completed?: ms}
    id: str | None = None  # 源消息 id（message 表主键）
    reasoning: str | None = None  # 与正文分开，原始顺序由 parts 保留
    agent: str | None = None
    subagent_name: str | None = None
    subagent_session_id: str | None = None
    subagent_type: str | None = None
    tool_calls: list[ToolCallInfo] | None = None
    usage: TokenUsage | None = None
    model: str | None = None
    model_id: str | None = None
    provider_id: str | None = None
    latency: float | None = None
    finish_reason: str | None = None
    parts: tuple[Text | ToolUse | ToolResult | Child | StepFinish, ...] = ()
    state: str = "unknown"

    def text(self, *, include_reasoning: bool = False) -> str:
        """按片段顺序返回正文，默认跳过思考内容。"""
        if not self.parts:
            return self.content or ""
        return "".join(
            part.value
            for part in self.parts
            if isinstance(part, Text) and (part.kind == "text" or include_reasoning)
        )

    def iter_tools(self) -> Iterator[ToolUse | ToolResult]:
        """按原顺序遍历工具调用和返回。"""
        return (part for part in self.parts if isinstance(part, (ToolUse, ToolResult)))

    @property
    def duration_ms(self) -> int | None:
        """优先使用已报告的耗时，再按首尾时间估算。"""
        if self.latency is not None:
            return int(self.latency)
        times = self.time_info or {}
        if "completed" in times and "created" in times and times["completed"] >= times["created"]:
            return times["completed"] - times["created"]
        return None


@dataclass(frozen=True)
class TranscriptMeta:
    """历史会话的可移植摘要，不包含存储路径或凭据。"""

    native_id: str
    title: str = ""
    directory: str = ""
    model: str = ""
    agent: str = ""
    parent_id: str | None = None
    created_ms: int | None = None
    updated_ms: int | None = None
    cumulative_usage: TokenUsage | None = None
    agent_type: str | None = None


@dataclass(frozen=True)
class Transcript:
    """由驱动读取的会话摘要和有序历史。"""

    meta: TranscriptMeta
    interactions: list[RawInteraction]
