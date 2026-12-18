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

"""Claude CLI、SDK 及兼容捕获的 JSONL 会话读取。"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.claude.sources import claude_config_dirs, claude_project_key
from workflow_controller.driver.transcript.jsonl import (
    fill_tool_summaries,
    iter_jsonl,
    timestamp_ms,
)
from workflow_controller.driver.transcript.types import (
    RawInteraction,
    Text,
    TokenUsage,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

logger = logging.getLogger(__name__)


def _blocks(content: object, ms: int | None) -> Iterator[Text | ToolUse | ToolResult]:
    """逐块保留原顺序，跨行工具结果用原始调用 ID 配对。"""
    if isinstance(content, str):
        yield Text(content, at_ms=ms)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            match block.get("type"):
                case "text":
                    yield Text(str(block.get("text") or ""), at_ms=ms)
                case "thinking":
                    yield Text(str(block.get("thinking") or ""), "reasoning", at_ms=ms)
                case "tool_use":
                    yield ToolUse(
                        str(block.get("id") or ""),
                        str(block.get("name") or ""),
                        block.get("input", {}),
                        at_ms=ms,
                    )
                case "tool_result":
                    yield ToolResult(
                        str(block.get("tool_use_id") or ""),
                        block.get("content"),
                        "error" if block.get("is_error") else "ok",
                        at_ms=ms,
                    )


def _usage(raw: object, cost: float | None = None) -> TokenUsage | None:
    """区分未报告和零用量，兼容导出的可空缓存计数。"""
    if not isinstance(raw, dict) or not raw:
        return TokenUsage(cost=cost) if cost is not None else None

    def count(key: str) -> int | None:
        """仅读取非负整数计量值。"""
        value = raw.get(key)
        return value if type(value) is int and value >= 0 else None

    inp = count("input_tokens")
    out = count("output_tokens")
    read = count("cache_read_input_tokens")
    write = count("cache_creation_input_tokens")
    context = None if inp is read is write is None else (inp or 0) + (read or 0) + (write or 0)
    return TokenUsage(
        input=inp,
        output=out,
        cache_read=read,
        cache_write=write,
        total=context + out if context is not None and out is not None else None,
        context_tokens=context,
        input_messages_tokens=context,
        cost=cost,
    )


def _metadata(path: Path, native_id: str, rows: Iterable[dict[str, Any]]) -> TranscriptMeta:
    """提取首个有效标题、工作目录和模型，列举时无需解码全部对话。"""
    title = directory = model = ""
    for row in rows:
        message = row.get("message")
        directory = directory or str(row.get("cwd") or "")
        if not isinstance(message, dict):
            continue
        if not title and row.get("type") == "user":
            title = "".join(
                b.value
                for b in _blocks(message.get("content"), None)
                if isinstance(b, Text) and b.kind == "text"
            ).strip()
        if not model and row.get("type") == "assistant":
            model = str(message.get("model") or "")
        if title and model:
            break
    stat = path.stat()
    return TranscriptMeta(
        native_id,
        title,
        directory,
        model,
        "claude_code",
        created_ms=stat.st_ctime_ns // 1_000_000,
        updated_ms=stat.st_mtime_ns // 1_000_000,
    )


def list_sessions(directory: str = "", *, scan_user_homes: bool = False) -> list[TranscriptMeta]:
    """只列出主会话。未指定目录时取最近修改的 200 个文件。"""
    from dataclasses import replace

    files: dict[Path, int] = {}
    for config in claude_config_dirs(scan_user_homes=scan_user_homes):
        root = config / "projects"
        if directory:
            root = root / claude_project_key(directory)
        try:
            for path in root.glob("*.jsonl" if directory else "*/*.jsonl"):
                if path.is_file():
                    files[path.resolve()] = path.stat().st_mtime_ns
        except OSError:
            continue
    result = []
    paths = sorted(files, key=files.__getitem__, reverse=True)
    for path in paths if directory else paths[:200]:
        try:
            meta = _metadata(path, path.stem, iter_jsonl(path))
        except (OSError, ValueError):
            continue
        result.append(
            replace(
                meta,
                title=meta.title[:80],
                directory=meta.directory or directory or path.parent.name.replace("-", "/"),
            )
        )
    return result


def _interaction(row: dict[str, Any]) -> RawInteraction | None:
    """将原生消息解码为带时间和消息 ID 的有序片段。"""
    role = row.get("type")
    if role not in ("assistant", "user", "system", "result"):
        return None
    message = row.get("message")
    msg = message if isinstance(message, dict) else {}
    content = row.get("result") if role == "result" else msg.get("content", row.get("content"))
    ms = timestamp_ms(row.get("timestamp"))
    parts = tuple(_blocks(content, ms))
    usage = _usage(
        msg.get("usage", row.get("usage")), row.get("total_cost_usd", row.get("cost_usd"))
    )
    if not parts and not usage:
        return None
    text = "\n".join(b.value for b in parts if isinstance(b, Text) and b.kind == "text")
    reasoning = "\n".join(b.value for b in parts if isinstance(b, Text) and b.kind == "reasoning")
    if role == "user" and (
        "Base directory for this skill" in text
        or "<skill-format>" in text
        or text.startswith(("Launching skill:", "Launching skill "))
    ):
        role = "system"
    model = msg.get("model")
    finish = msg.get("stop_reason") or row.get("stopReason") or row.get("subtype")
    return RawInteraction(
        role=role,
        id=msg.get("id") or row.get("uuid"),
        parts=parts,
        content=text or None,
        reasoning=reasoning or None,
        timestamp=datetime.fromtimestamp(ms / 1000, tz=UTC).isoformat() if ms is not None else "",
        time_info={"created": ms} if ms is not None else None,
        model=model,
        model_id=model,
        usage=usage,
        latency=row.get("duration_ms"),
        finish_reason=finish,
        state="failed" if row.get("is_error") else "completed" if finish else "unknown",
    )


def load_transcript(path: Path, native_id: str) -> Transcript:
    """读取一份历史，保留每个工具结果原来的位置和失败状态。"""
    rows = list(iter_jsonl(path))
    meta = _metadata(path, native_id, rows)
    interactions: list[RawInteraction] = []
    for row in rows:
        msg = _interaction(row)
        if msg is None:
            continue
        # 只有相邻且 ID 相同的 assistant 分块可以合并，不能跨过用户或工具结果。
        if (
            msg.role == "assistant"
            and msg.id
            and interactions
            and interactions[-1].role == "assistant"
            and interactions[-1].id == msg.id
        ):
            prev = interactions[-1]
            prev.parts += msg.parts
            prev.content = prev.text() or None
            prev.reasoning = (
                "\n".join(
                    p.value for p in prev.parts if isinstance(p, Text) and p.kind == "reasoning"
                )
                or None
            )
            prev.usage = msg.usage or prev.usage
            prev.finish_reason = msg.finish_reason or prev.finish_reason
            prev.latency = msg.latency if msg.latency is not None else prev.latency
            prev.model = prev.model_id = msg.model or prev.model
            if msg.state != "unknown":
                prev.state = msg.state
        else:
            interactions.append(msg)
    fill_tool_summaries(interactions)
    return Transcript(meta, interactions)
