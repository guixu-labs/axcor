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

"""Read complete Codex rollout records without the live subagent display limits."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.codex.cli import _codex_subagent_fact
from workflow_controller.driver.codex.store import (
    _COMPLETED_STATES,
    _content_blocks_text,
    _function_output_status,
)
from workflow_controller.driver.transcript.jsonl import (
    fill_tool_summaries,
    interaction,
    iter_jsonl,
    timestamp_ms,
)
from workflow_controller.driver.transcript.types import (
    Child,
    RawInteraction,
    StepFinish,
    Text,
    TokenUsage,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from workflow_controller.driver.transcript.types import JSONValue


def _usage(raw: object, *, cumulative: bool = False) -> TokenUsage | None:
    """Read one Codex token count without adding cached input to input twice."""
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("Invalid Codex usage")
    if not raw:
        return None
    return TokenUsage(
        input=raw.get("input_tokens"),
        output=raw.get("output_tokens"),
        context_tokens=None if cumulative else raw.get("input_tokens"),
        total=raw.get("total_tokens"),
        reasoning=raw.get("reasoning_output_tokens"),
        cache_read=raw.get("cached_input_tokens", raw.get("cache_read_input_tokens")),
        cache_write=raw.get("cache_write_input_tokens", raw.get("cache_creation_input_tokens")),
    )


def _arguments(payload: dict[str, Any]) -> JSONValue:
    """Function arguments are JSON strings, custom tool inputs can be arbitrary text."""
    value = payload.get("arguments", payload.get("input"))
    if "arguments" in payload and isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _result(data: dict[str, Any], call_id: str, command: bool, at: int | None) -> ToolResult:
    """Prefer explicit completion facts over protocol output heuristics."""
    output = data.get(
        "aggregated_output", data.get("output", data.get("stdout", data.get("stderr")))
    )
    status = data.get("status")
    code = data.get("exit_code")
    if status in ("cancelled", "canceled", "interrupted"):
        return ToolResult(
            call_id, output, "cancelled", truncated=bool(data.get("truncated")), at_ms=at
        )
    failure: bool | None
    if status in ("failed", "declined", "error") or code not in (None, 0, "0"):
        failure = True
    elif status in ("completed", "ok") or code in (0, "0"):
        failure = False
    elif isinstance(output, dict) and output.get("error") is not None:
        failure = True
    else:
        failure = _function_output_status(_content_blocks_text(output), is_command=command)
    return ToolResult(
        call_id,
        output,
        "unknown" if failure is None else "error" if failure else "ok",
        truncated=bool(data.get("truncated")),
        at_ms=at,
    )


def _message(data: dict[str, Any], at: int | None) -> tuple[str, Text] | None:
    """Unify response items, legacy event messages and completed items."""
    kind = data.get("type")
    if kind in ("reasoning", "agent_reasoning", "Reasoning"):
        reasoning = _content_blocks_text(data.get("content")) or _content_blocks_text(
            data.get("summary")
        )
        return "assistant", Text(reasoning or str(data.get("text") or ""), "reasoning", at_ms=at)
    if kind in ("message", "agent_message", "user_message", "AgentMessage", "UserMessage"):
        role = data.get("role") or (
            "user" if kind in ("user_message", "UserMessage") else "assistant"
        )
        text = _content_blocks_text(data.get("content")) or data.get("message") or data.get("text")
        if isinstance(text, str) and isinstance(role, str):
            return role, Text(text, at_ms=at)
    return None


def _records(
    records: Iterator[dict[str, Any]], native_id: str
) -> Iterator[tuple[str, dict[str, Any], object]]:
    """Validate each envelope and deduplicate rows with an explicit ordinal."""
    ordinals: set[int] = set()
    for record in records:
        channel = record.get("type")
        data = record.get("payload")
        if not isinstance(channel, str) or not channel or not isinstance(data, dict):
            raise ValueError("Invalid Codex rollout record")
        if channel == "session_meta":
            if data.get("id") != native_id:
                raise ValueError("Codex session ID mismatch")
            continue
        ordinal = record.get("ordinal")
        if isinstance(ordinal, int):
            if ordinal in ordinals:
                continue
            ordinals.add(ordinal)
        if channel not in ("turn_context", "response_item", "event_msg"):
            continue
        if channel == "event_msg" and data.get("type") == "item_completed":
            channel = "item_completed"
            data = data.get("item")
            if not isinstance(data, dict):
                raise ValueError("Missing completed Codex item")
        if channel != "turn_context" and (
            not isinstance(data.get("type"), str) or not data["type"]
        ):
            raise ValueError("Missing Codex item type")
        yield channel, data, record.get("timestamp")


def _children(data: dict[str, Any], call_id: str | None, at: int | None) -> tuple[Child, ...]:
    """Reuse the driver's collaboration state mapping for recorded child lifetimes."""
    fact = _codex_subagent_fact({"type": "item.completed", "item": data})
    if not fact:
        return ()
    if fact["tool"] == "spawn_agent":
        return tuple(
            Child(child, "start", call_id, data.get("agent_type"), at_ms=at)
            for child in fact["child_ids"]
        )
    return tuple(
        Child(child, "stop", call_id, at_ms=at)
        for child, state in fact["states"].items()
        if state in _COMPLETED_STATES
    )


def load_transcript(path: Path, native_id: str) -> Transcript:
    """Parse one rollout; keep full output and pair tool results by call ID."""
    records = iter_jsonl(path)
    first = next(records)
    meta = first.get("payload")
    if (
        not native_id
        or first.get("type") != "session_meta"
        or not isinstance(meta, dict)
        or meta.get("id") != native_id
    ):
        raise ValueError("Missing or mismatched Codex session metadata")

    model = meta.get("model") or ""
    title = meta.get("title") or ""
    directory = meta.get("cwd") or ""
    created = timestamp_ms(first.get("timestamp", meta.get("timestamp")))
    updated = created
    cumulative = None
    rows: list[RawInteraction] = []
    calls: dict[str, str] = {}
    results: dict[str, int] = {}
    # A single utterance can be reported by several rollout channels. Preserve
    # successive identical messages in the same channel and in later turns.
    echoes: dict[tuple[str, str, str], Counter[str]] = defaultdict(Counter)
    for channel, data, ts in _records(records, native_id):
        at = timestamp_ms(ts)
        if at is not None:
            updated = at
        if channel == "turn_context":
            model = data.get("model") or model
            directory = data.get("cwd") or directory
            continue
        kind = data["type"]
        role = "assistant"
        call_id = data.get("call_id") or data.get("id")
        parts: tuple[Text | ToolUse | ToolResult | Child | StepFinish, ...]
        message = _message(data, at)
        if message is not None:
            role, text = message
            if not text.value:
                continue
            counts = echoes[role, text.kind, text.value]
            counts[channel] += 1
            if any(n >= counts[channel] for key, n in counts.items() if key != channel):
                continue
            if role == "user" and not title:
                title = text.value.strip()[:80]
            parts = (text,)
        elif kind in ("function_call", "custom_tool_call"):
            if not isinstance(call_id, str) or not call_id:
                raise ValueError("Missing Codex tool call ID")
            if call_id in calls:
                continue
            calls[call_id] = data.get("name") or ""
            parts = (ToolUse(call_id, calls[call_id], _arguments(data), at_ms=at),)
        elif kind in (
            "function_call_output",
            "custom_tool_call_output",
            "CommandExecution",
            "exec_command_end",
        ):
            if not isinstance(call_id, str) or not call_id:
                raise ValueError("Missing Codex tool result ID")
            role = "tool"
            result = _result(data, call_id, calls.get(call_id) == "exec_command", at)
            if call_id in results:
                # A protocol result and command completion may arrive in either order.
                previous = rows[results[call_id]]
                old = previous.parts[0]
                if isinstance(old, ToolResult):
                    if kind in ("CommandExecution", "exec_command_end"):
                        old, result = result, old
                    if old.output is None:
                        old = replace(old, output=result.output, truncated=result.truncated)
                    previous.parts = (old,)
                continue
            results[call_id] = len(rows)
            parts = (result,)
        elif kind == "token_count":
            info = data.get("info")
            if info is None:
                continue
            if not isinstance(info, dict):
                raise ValueError("Invalid Codex token count")
            cumulative = _usage(info.get("total_token_usage"), cumulative=True) or cumulative
            usage = _usage(info.get("last_token_usage"))
            if usage is None:
                continue
            parts = (StepFinish(usage, at_ms=at),)
        elif kind in ("task_started", "task_complete", "turn_aborted"):
            echoes.clear()
            if rows and kind != "task_started":
                rows[-1].finish_reason = rows[-1].state = (
                    "completed" if kind == "task_complete" else "cancelled"
                )
            continue
        else:
            parts = _children(data, call_id, at)
            if not parts:
                continue

        rows.append(interaction(role, parts, model, at, data.get("id")))
    summary = TranscriptMeta(
        native_id=native_id,
        title=title,
        directory=directory,
        model=model,
        agent="codex",
        parent_id=meta.get("parent_thread_id"),
        created_ms=created,
        updated_ms=updated,
        cumulative_usage=cumulative,
    )
    fill_tool_summaries(rows)
    return Transcript(summary, rows)
