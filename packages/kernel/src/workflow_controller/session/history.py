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

"""将已归一化的历史消息投影为本地展示事件，不触发运行期拦截器。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from workflow_controller.driver.transcript import (
    Child,
    StepFinish,
    Text,
    ToolResult,
    ToolUse,
    timestamp_ms,
    utc_from_ms,
)
from workflow_controller.session.events import Event, EventType

if TYPE_CHECKING:
    from workflow_controller.driver.transcript import Transcript


def _step_data(session_id: str, step: StepFinish) -> dict[str, Any]:
    """保留缺失的用量分项，避免把未知计数写成已测得的零。"""
    usage = step.usage
    tokens = {}
    if usage:
        values = {
            "input_tokens": usage.input,
            "output_tokens": usage.output,
            "cache_creation_input_tokens": usage.cache_write,
            "cache_read_input_tokens": usage.cache_read,
            "reasoning_tokens": usage.reasoning,
            "total_tokens": usage.total,
        }
        tokens = {k: v for k, v in values.items() if v is not None}
    return {
        "session_id": session_id,
        "num_turns": 1,
        "duration_ms": 0,
        "total_cost_usd": (usage.cost or 0.0) if usage else 0.0,
        "is_error": step.is_error,
        "usage": tokens,
        "modelUsage": {},
    }


def _first_timestamp(history: Transcript) -> int | None:
    """首条记录时间缺失时，用后续首个有效时间初始化事件时钟。"""
    for msg in history.interactions:
        created = timestamp_ms((msg.time_info or {}).get("created"))
        if created is not None:
            return created
        for part in msg.parts:
            if (at := timestamp_ms(part.at_ms)) is not None:
                return at
    return timestamp_ms(history.meta.created_ms)


def import_events(history: Transcript, session_id: str, title: str) -> list[Event]:
    """按原生记录顺序生成供批量存储的历史，工具结果允许跨消息返回。"""
    events: list[Event] = []
    tools: dict[str, str] = {}
    fallback = _first_timestamp(history)
    now = datetime.now(UTC)

    def append(kind: EventType, data: dict[str, Any], ms: int | None, iteration: int = 1) -> None:
        """缺少时间的片段继承最近一次已知时间，不凭空制造时间间隔。"""
        nonlocal now
        if ms is not None:
            now = utc_from_ms(ms)
        events.append(Event(uuid4().hex, session_id, iteration, now, kind, data))

    append(
        EventType.LOG_AUTO,
        {"action": "session_started", "name": title, "role": "worker"},
        fallback,
        0,
    )
    append(
        EventType.ITERATION_START,
        {
            "subtype": "init",
            "session_id": history.meta.native_id,
            "model": history.meta.model,
            "cwd": history.meta.directory,
        },
        fallback,
    )
    last_usage = None
    has_step_usage = False
    for msg in history.interactions:
        if msg.role == "assistant" and msg.usage:
            last_usage = msg.usage
        ms = timestamp_ms((msg.time_info or {}).get("created"))
        for part in msg.parts:
            ms = timestamp_ms(part.at_ms, ms)
            if isinstance(part, Text):
                if msg.role == "user" and part.value.strip():
                    append(
                        EventType.LOG_MANUAL, {"prompt": part.value, "session_id": session_id}, ms
                    )
                elif msg.role == "assistant":
                    key = "thinking" if part.kind == "reasoning" else "text"
                    append(
                        EventType.ASSISTANT_MESSAGE,
                        {"content": [{"type": key, key: part.value}], "role": "assistant"},
                        ms,
                    )
            elif isinstance(part, ToolUse):
                tools[part.call_id] = part.name
                append(
                    EventType.TOOL_USE,
                    {"id": part.call_id, "name": part.name, "input": part.arguments},
                    ms,
                )
            elif isinstance(part, ToolResult):
                data: dict[str, Any] = {
                    "tool_use_id": part.call_id,
                    "tool_name": tools.get(part.call_id, ""),
                    "content": part.output,
                    "is_error": None if part.status == "unknown" else part.status != "ok",
                }
                if part.error:
                    data["error"] = part.error
                if part.truncated:
                    data["truncated"] = True
                append(EventType.TOOL_RESULT, data, ms)
            elif isinstance(part, Child):
                data = {"agent_id": part.child_ref, "agent_type": part.agent_type or "general"}
                if part.call_id:
                    data["tool_use_id"] = part.call_id
                if part.phase == "start":
                    append(EventType.SUBAGENT_START, data, ms)
                else:
                    data.update(content=(part.summary or "")[:2000], total_tokens=part.tokens or 0)
                    append(EventType.SUBAGENT_STOP, data, ms)
            elif isinstance(part, StepFinish):
                has_step_usage = has_step_usage or part.usage is not None
                append(EventType.STEP_FINISH, _step_data(session_id, part), ms)
    # 只有消息级用量时沿用末条读数。累计快照不能与逐步用量重复计费。
    if not has_step_usage and (usage := last_usage or history.meta.cumulative_usage):
        append(EventType.STEP_FINISH, _step_data(session_id, StepFinish(usage)), None)
    return events
