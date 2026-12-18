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

"""Read an explicitly supplied DSH headless NDJSON capture, without starting DSH."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from workflow_controller.driver.dsh.cli import _HeadlessEventMapper
from workflow_controller.driver.transcript.jsonl import (
    fill_tool_summaries,
    interaction,
    iter_jsonl,
    timestamp_ms,
)
from workflow_controller.driver.transcript.types import (
    RawInteraction,
    StepFinish,
    Text,
    TokenUsage,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)
from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from pathlib import Path


_STATUS: dict[str, Literal["ok", "error", "cancelled", "unknown"]] = {
    "completed": "ok",
    "error": "error",
    "failed": "error",
    "cancelled": "cancelled",
}


def _usage(data: dict[str, Any]) -> TokenUsage | None:
    """Keep missing buckets separate from explicit zeroes."""
    if not data:
        return None
    return TokenUsage(
        input=data["input_tokens"],
        output=data["output_tokens"],
        context_tokens=data["input_tokens"],
        total=data.get("total_tokens"),
        cache_read=data.get("cache_read_input_tokens"),
        cache_write=data.get("cache_creation_input_tokens"),
    )


def load_transcript(path: Path, native_id: str) -> Transcript:
    """Read the same headless protocol as a live run, retaining source times and result JSON."""
    rows: list[RawInteraction] = []
    directory = model = ""
    identified = False
    first_ms = last_ms = None
    mapper = _HeadlessEventMapper(session_id=native_id, iteration=1, model="")
    for record in iter_jsonl(path):
        if not record.get("type"):
            raise ValueError("Missing DSH record type")
        if "sessionId" in record:
            if not native_id or record["sessionId"] != native_id:
                raise ValueError("DSH session ID mismatch")
            identified = True
        if record["type"] == "session":
            directory = record.get("cwd") or directory
            model = record.get("model") or model
            mapper = _HeadlessEventMapper(session_id=native_id, iteration=1, model=model)
        at = timestamp_ms(record.get("timestamp"))
        if at is not None:
            first_ms = at if first_ms is None else first_ms
            last_ms = at
        try:
            events = mapper.map_event(record)
        except (TypeError, ValueError) as exc:
            raise ValueError("Invalid DSH record") from exc
        for event in events:
            kind, data = event.event_type, event.data
            role = "assistant"
            part: Text | ToolUse | ToolResult | StepFinish
            if kind == EventType.ASSISTANT_MESSAGE:
                block = data["content"][0]
                if block["type"] == "thinking":
                    part = Text(block["thinking"], "reasoning", at_ms=at)
                else:
                    part = Text(block["text"], at_ms=at)
            elif kind == EventType.TOOL_USE:
                part = ToolUse(data["id"], data["name"], data["input"], at_ms=at)
            elif kind == EventType.TOOL_RESULT:
                role = "tool"
                status = str(record.get("status") or "")
                part = ToolResult(
                    data["tool_use_id"],
                    record.get("result", data["content"]),
                    _STATUS.get(status, "unknown"),
                    truncated=bool(record.get("truncated")),
                    error=data.get("error"),
                    at_ms=at,
                )
            elif kind == EventType.STEP_FINISH:
                part = StepFinish(_usage(data["usage"]), at_ms=at)
            elif kind == EventType.ERROR:
                role = "system"
                part = Text(data["error"], at_ms=at)
            elif kind == EventType.ITERATION_END:
                if rows:
                    rows[-1].finish_reason = data["reason"]
                    rows[-1].state = data["reason"]
                continue
            else:
                # TOOL_CALL is a display summary of TOOL_USE, not a second invocation.
                continue
            rows.append(interaction(role, (part,), model, at, record.get("id")))
    if not identified:
        raise ValueError("Missing DSH session ID")
    meta = TranscriptMeta(
        native_id=native_id,
        directory=directory,
        model=model,
        agent="dsh",
        created_ms=first_ms,
        updated_ms=last_ms,
    )
    fill_tool_summaries(rows)
    return Transcript(meta, rows)
