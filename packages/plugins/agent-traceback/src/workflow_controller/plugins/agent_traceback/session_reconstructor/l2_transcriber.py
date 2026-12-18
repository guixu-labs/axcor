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

"""将外部归档中的主会话时间线整理为宿主可写入的历史消息。"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any

from workflow_controller.plugin.session_history import (
    HistoryMessage,
    HistoryToolCall,
    SessionHistory,
)
from workflow_controller.plugins.agent_traceback.session_reconstructor.db_reader import (
    _build_bridge_map,
    _extract_subagent_sid_from_args,
    _iso_to_ms,
    _lookup_bridge_sub,
)

if TYPE_CHECKING:
    from workflow_controller.plugins.agent_traceback.session_reconstructor.db_reader import (
        SessionMeta,
        TimelineEntry,
    )

_THINKING_RE = re.compile(r"<thinking>(.*?)</thinking>", re.DOTALL | re.IGNORECASE)


def _tool(entry: TimelineEntry, bridge_map: dict[str, str]) -> HistoryToolCall:
    """归档的桥表可能引用工具行 ID 或原生调用 ID，缺失时回退到参数。"""
    tc = entry.tool_call
    if tc is None:
        raise RuntimeError("tool_call 条目缺少 tool_call 数据")
    name = str(tc.get("toolName") or "")
    raw = tc.get("argsJson") or "{}"
    try:
        arguments = json.loads(raw)
    except (TypeError, ValueError):
        arguments = {"_raw": raw}
    child = ""
    if name == "task":
        child = _lookup_bridge_sub(bridge_map, tc)
        if not child and isinstance(arguments, dict):
            child = _extract_subagent_sid_from_args(tc)
    return HistoryToolCall(
        call_id=str(tc.get("toolCallId") or ""),
        name=name,
        arguments=arguments,
        output=str(tc.get("resultJson") or ""),
        started_ms=_iso_to_ms(tc.get("startedAt")) or entry.ts,
        ended_ms=_iso_to_ms(tc.get("completedAt")) or entry.ts,
        is_error=tc.get("state") in ("error", "failed"),
        child_id=child,
    )


def build_history(
    timeline: list[TimelineEntry],
    session_meta: SessionMeta,
    origin_cwd: str,
    bridges: list[dict[str, Any]] | None = None,
) -> SessionHistory:
    """取主会话的消息和工具调用，保留派发关联。"""
    bridge_map = _build_bridge_map(bridges or [])
    tools_by_turn: dict[str, list[TimelineEntry]] = {}
    for entry in timeline:
        if entry.role == "main" and entry.kind == "tool_call" and entry.tool_call:
            key = str(entry.tool_call.get("turnId") or "")
            tools_by_turn.setdefault(key, []).append(entry)

    messages = []
    for entry in timeline:
        turn = entry.turn
        if entry.role != "main" or entry.kind != "turn" or turn is None:
            continue
        role = str(turn.get("role") or "assistant")
        text = str(turn.get("content") or "")

        # 某些归档把所有 turn 的创建时间记作导出时间，优先采用真实工具调用时间。
        calls = tools_by_turn.get(str(turn["id"]), [])
        times = (_iso_to_ms(e.tool_call.get("startedAt")) for e in calls if e.tool_call)
        started = next((ts for ts in times if ts), entry.ts)
        reasoning = ()
        if role != "user":
            reasoning = tuple(t.strip() for t in _THINKING_RE.findall(text) if t.strip())
            text = _THINKING_RE.sub("", text).strip()
        messages.append(
            HistoryMessage(
                role=role,
                text=text,
                started_ms=started,
                reasoning=reasoning,
                tools=tuple(_tool(e, bridge_map) for e in calls),
                finish_reason=str(turn.get("finishReason") or ""),
            )
        )

    return SessionHistory(
        native_session_id=session_meta.native_session_id,
        title=f"[reconstructed] {session_meta.initial_prompt[:60]}"
        if session_meta.initial_prompt
        else "[reconstructed]",
        model=session_meta.model,
        origin_cwd=origin_cwd,
        messages=tuple(messages),
    )
