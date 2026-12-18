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

"""Shared input handling for offline JSONL and NDJSON transcripts."""

from __future__ import annotations

import gzip
import json
import math
import zlib
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.transcript.types import (
    Child,
    RawInteraction,
    StepFinish,
    Text,
    ToolCallInfo,
    ToolResult,
    ToolUse,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MIN_MS = (datetime.min.replace(tzinfo=UTC) - _EPOCH) // timedelta(milliseconds=1)
_MAX_MS = (datetime.max.replace(tzinfo=UTC) - _EPOCH) // timedelta(milliseconds=1)


def iter_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    """Read complete UTF-8 objects, failing an import on missing or corrupt history."""
    if path.suffix.lower() == ".7z":
        raise ValueError("7z transcript reading is not supported")
    seen = False
    try:
        with (
            gzip.open(path, "rt", encoding="utf-8-sig")
            if path.suffix.lower() == ".gz"
            else path.open(encoding="utf-8-sig")
        ) as stream:
            for number, line in enumerate(stream, 1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"Invalid transcript JSON at line {number}") from exc
                if not isinstance(record, dict):
                    raise ValueError(f"Expected transcript object at line {number}")
                seen = True
                yield record
    except (OSError, EOFError, UnicodeError, zlib.error) as exc:
        raise ValueError(f"Cannot read transcript {path.name}") from exc
    if not seen:
        raise ValueError("Empty transcript")


def _parse_ms(value: object) -> int | None:
    """Convert ISO 8601 (UTC when unspecified) or numeric milliseconds to epoch ms."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else None
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return int(value)
    except ValueError:
        pass
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return round(parsed.timestamp() * 1000)
    except (OSError, OverflowError, ValueError):
        return None


def timestamp_ms(value: object, *fallbacks: object) -> int | None:
    """Choose the first UTC timestamp in range, keeping zero and discarding invalid clocks."""
    for candidate in (value, *fallbacks):
        ms = _parse_ms(candidate)
        if ms is not None and _MIN_MS <= ms <= _MAX_MS:
            return ms
    return None


def utc_from_ms(ms: int) -> datetime:
    """Convert validated epoch milliseconds without platform time_t limits or float rounding."""
    return _EPOCH + timedelta(milliseconds=ms)


def interaction(
    role: str,
    parts: tuple[Text | ToolUse | ToolResult | Child | StepFinish, ...],
    model: str,
    at_ms: int | None,
    row_id: str | None,
) -> RawInteraction:
    """Project an ordered record and its optional original ID and time into the common model."""
    text = "".join(p.value for p in parts if isinstance(p, Text) and p.kind == "text")
    reasoning = "".join(p.value for p in parts if isinstance(p, Text) and p.kind == "reasoning")
    usage = next((p.usage for p in reversed(parts) if isinstance(p, StepFinish)), None)
    at_ms = timestamp_ms(at_ms)
    return RawInteraction(
        id=row_id,
        role=role,
        parts=parts,
        model=model or None,
        model_id=model or None,
        content=text or None,
        reasoning=reasoning or None,
        usage=usage,
        timestamp=utc_from_ms(at_ms).isoformat() if at_ms is not None else "",
        time_info={"created": at_ms} if at_ms is not None else None,
    )


def fill_tool_summaries(rows: list[RawInteraction]) -> None:
    """Join cross-message results for legacy summaries without changing ordered parts."""
    results = {
        part.call_id: part
        for row in rows
        for part in row.iter_tools()
        if isinstance(part, ToolResult) and part.call_id
    }
    for row in rows:
        calls = []
        for part in row.iter_tools():
            if not isinstance(part, ToolUse):
                continue
            result = results.get(part.call_id)
            output = result.output if result else None
            calls.append(
                ToolCallInfo(
                    tool_call_id=part.call_id,
                    tool_name=part.name,
                    args_json=json.dumps(part.arguments),
                    result_json=output
                    if output is None or isinstance(output, str)
                    else json.dumps(output),
                    state=result.status if result else "unknown",
                    started_ms=part.at_ms,
                )
            )
        row.tool_calls = calls or None
