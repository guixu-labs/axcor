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

"""opencode.db 读取轨：v1 三表（session/message/part）与 v2 双表
（session_v2/session_message，opencode ≥2.0.26）同构产出 RawInteraction。

按会话落表探测：v2 命中优先，否则回落 v1 三表；两轨先归一为同构消息行
再共用装配。
"""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal

from workflow_controller.driver.transcript.jsonl import timestamp_ms, utc_from_ms
from workflow_controller.driver.transcript.types import (
    Child,
    RawInteraction,
    StepFinish,
    Text,
    TokenUsage,
    ToolCallInfo,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


def _open_ro(path: Path) -> sqlite3.Connection:
    """以只读模式在同一快照下读取会话和消息。"""
    db = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    return db


def _table_exists(db: sqlite3.Connection, name: str) -> bool:
    """兼容单版本和迁移中的双版本数据库。"""
    return (
        db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()
        is not None
    )


def _v2_session_row(db: sqlite3.Connection, session_id: str) -> sqlite3.Row | None:
    """opencode ≥2.0.26 的会话行（session_v2）；表不存在返回 None。"""
    if not _table_exists(db, "session_v2"):
        return None
    return db.execute("SELECT * FROM session_v2 WHERE id = ?", (session_id,)).fetchone()


def _session_row(db: sqlite3.Connection, session_id: str) -> tuple[dict[str, Any], bool]:
    """双写时以同一 ID 的 v2 会话为准，不混用两套消息。"""
    row = _v2_session_row(db, session_id)
    if row is not None:
        return dict(row), True
    if _table_exists(db, "session"):
        row = db.execute("SELECT * FROM session WHERE id = ?", (session_id,)).fetchone()
    return (dict(row) if row else {}), False


def _subagent_name_from_title(title: str | None) -> str | None:
    """读取两种标题格式里标注的子代理名称。"""
    match = re.match(r"@\(([^)]+)\)\s+subagent|@([\w-]+)", title or "")
    return (match[1] or match[2]) if match else None


def _object(value: Any) -> dict[str, Any]:
    """非对象字段按缺失处理。"""
    return value if isinstance(value, dict) else {}


def _decode(value: Any, *, label: str | None = None) -> dict[str, Any]:
    """普通展示跳过损坏行，审计读取传入行标识并拒绝不完整数据。"""
    try:
        record = json.loads(value)
    except (ValueError, TypeError) as exc:
        if label:
            raise ValueError(f"invalid JSON in OpenCode {label}: {exc}") from exc
        return {}
    if label and not isinstance(record, dict):
        raise ValueError(f"OpenCode {label} data must be a JSON object")
    return _object(record)


def _integer(value: Any) -> int | None:
    """读取数值或十进制字符串计数。"""
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError, OverflowError):
        return None


def _model(raw: Any, provider: str | None = None) -> str:
    """统一 session 的 JSON/纯字符串与消息的 providerID、modelID。"""
    if isinstance(raw, str) and raw.startswith("{"):
        raw = _decode(raw) or raw
    if isinstance(raw, dict):
        provider = raw.get("providerID") or provider
        raw = raw.get("modelID") or raw.get("id")
    if not raw:
        return ""
    return f"{provider}/{raw}" if provider else str(raw)


def _usage(data: dict[str, Any], *, cumulative: bool = False) -> TokenUsage | None:
    """仅消息级用量可推导上下文占用，累计值不能替代当前上下文。"""
    tokens = data.get("tokens")
    if isinstance(tokens, str):
        tokens = _decode(tokens)
    tokens = _object(tokens)
    if not tokens:
        tokens = {k.removeprefix("tokens_"): v for k, v in data.items() if k.startswith("tokens_")}
    cost = data.get("cost")
    if not any(value is not None for value in tokens.values()) and cost is None:
        return None
    cache = _object(tokens.get("cache"))
    input_count = _integer(tokens.get("input"))
    read = _integer(cache.get("read", tokens.get("cache_read")))
    write = _integer(cache.get("write", tokens.get("cache_write")))
    context = None
    if not cumulative and any(v is not None for v in (input_count, read, write)):
        context = (input_count or 0) + (read or 0) + (write or 0)
    return TokenUsage(
        total=_integer(tokens.get("total")),
        input=input_count,
        output=_integer(tokens.get("output")),
        reasoning=_integer(tokens.get("reasoning")),
        cache_read=read,
        cache_write=write,
        cost=cost if isinstance(cost, (int, float)) else None,
        context_tokens=context,
        input_messages_tokens=context,
    )


def _metadata(row: dict[str, Any]) -> TranscriptMeta:
    """将两版 session 摘要字段对齐，缺失的展示默认值由调用方决定。"""
    return TranscriptMeta(
        native_id=row["id"],
        title=row.get("title") or "",
        directory=row.get("directory") or "",
        model=_model(row.get("model")),
        agent=row.get("agent") or "",
        parent_id=row.get("parent_id") or None,
        created_ms=timestamp_ms(row.get("time_created")),
        updated_ms=timestamp_ms(row.get("time_updated")),
        cumulative_usage=_usage(row, cumulative=True),
        agent_type=_subagent_name_from_title(row.get("title")) if row.get("parent_id") else None,
    )


def list_sessions(path: Path, directory: str = "") -> list[TranscriptMeta]:
    """列出可导入的根会话，保留目录未知的旧记录。"""
    sessions: dict[str, TranscriptMeta] = {}
    try:
        with closing(_open_ro(path)) as db:
            for table in ("session", "session_v2"):
                if not _table_exists(db, table):
                    continue
                for row in db.execute(f"SELECT * FROM {table}"):
                    meta = _metadata(dict(row))
                    sessions[meta.native_id] = meta
    except (sqlite3.Error, OSError):
        return []
    return sorted(
        (
            s
            for s in sessions.values()
            if not s.parent_id and (not directory or s.directory in ("", directory))
        ),
        key=lambda s: s.updated_ms or s.created_ms or 0,
        reverse=True,
    )


def get_metadata(path: Path, native_id: str) -> TranscriptMeta | None:
    """只读会话摘要，展示路径不依赖消息表可用。"""
    try:
        with closing(_open_ro(path)) as db:
            row, _ = _session_row(db, native_id)
            return _metadata(row) if row else None
    except (sqlite3.Error, OSError):
        return None


def _latest_usage(db: sqlite3.Connection, session_id: str) -> TokenUsage | None:
    """兼容将会话累计用量保存在最新 session.updated.1 事件的版本。"""
    columns = {row[1] for row in db.execute("PRAGMA table_info(event)")}
    if not {"data", "aggregate_id", "type", "seq"}.issubset(columns):
        return None
    row = db.execute(
        "SELECT data FROM event WHERE aggregate_id=? AND type='session.updated.1' "
        "ORDER BY CAST(seq AS INTEGER) DESC LIMIT 1",
        (session_id,),
    ).fetchone()
    if row is None:
        return None
    update = _decode(row[0])
    return _usage(_object(update.get("info") or update.get("data")), cumulative=True)


def load_transcript(path: Path, native_id: str) -> Transcript:
    """按原生会话 ID 在只读快照内加载元数据和消息。"""
    try:
        with closing(_open_ro(path)) as db:
            row, v2 = _session_row(db, native_id)
            if not row:
                raise ValueError(f"Session {native_id[:12]} not found")
            meta = _metadata(row)
            interactions = _interactions(db, meta, v2)
            latest = _latest_usage(db, native_id)
    except (sqlite3.Error, OSError) as exc:
        raise ValueError(f"Cannot read OpenCode session {native_id[:12]}: {exc}") from exc
    if not meta.model:
        model = next((msg.model for msg in reversed(interactions) if msg.model), "")
        meta = replace(meta, model=model)
    if latest:
        meta = replace(meta, cumulative_usage=latest)
    return Transcript(meta, interactions)


@dataclass
class SessionMeta:
    """源会话元数据（opencode session 表字段）。"""

    parent_id: str | None = None
    version: str | None = None
    directory: str | None = None
    summary_additions: int = 0
    summary_deletions: int = 0
    summary_files: int = 0


def read_session_meta(db: sqlite3.Connection, session_id: str) -> SessionMeta:
    """保留转录导出所用的 OpenCode 版本与文件改动摘要。"""
    row, _ = _session_row(db, session_id)
    return SessionMeta(
        parent_id=row.get("parent_id") or None,
        version=row.get("version"),
        directory=row.get("directory"),
        summary_additions=row.get("summary_additions") or 0,
        summary_deletions=row.get("summary_deletions") or 0,
        summary_files=row.get("summary_files") or 0,
    )


def read_session(db: sqlite3.Connection, session_id: str) -> list[RawInteraction]:
    """使用调用方的导出连接读会话，找不到时返回空列表。"""
    row, v2 = _session_row(db, session_id)
    return _interactions(db, _metadata(row), v2) if row else []


def list_subagent_sessions(db: sqlite3.Connection, parent_session_id: str) -> list[str]:
    """仅从指定父会话的任务记录中提取子会话，不扫描其他会话。"""
    return list(
        dict.fromkeys(
            part.child_ref
            for message in read_session(db, parent_session_id)
            for part in message.parts
            if isinstance(part, Child) and part.phase == "start"
        )
    )


def _v1_messages(
    db: sqlite3.Connection, native_id: str, *, strict: bool = False
) -> Iterator[tuple[sqlite3.Row, dict, list]]:
    """一次批读 v1 的所有 part，按原生时序关联消息，避免按类型重排。"""
    parts: dict[str, list[dict]] = {}
    for row in db.execute(
        "SELECT p.id, p.message_id, p.time_created, p.data FROM part p "
        "JOIN message m ON m.id = p.message_id WHERE m.session_id = ? "
        "ORDER BY p.time_created, p.id",
        (native_id,),
    ):
        block = _decode(row["data"], label=f"part {row['id']}" if strict else None)
        if block:
            block["id"] = row["id"]
            block["time_created"] = row["time_created"]
            parts.setdefault(row["message_id"], []).append(block)
    for row in db.execute(
        "SELECT id, time_created, data FROM message WHERE session_id = ? ORDER BY time_created, id",
        (native_id,),
    ):
        data = _decode(row["data"], label=f"message {row['id']}" if strict else None)
        yield row, data, parts.get(row["id"], [])


def _v2_messages(
    db: sqlite3.Connection, native_id: str, *, strict: bool = False
) -> Iterator[tuple[sqlite3.Row, dict, list]]:
    """按 seq 的数值顺序读取 v2 消息，跳过 agent-switched 和 idle 等状态记录。"""
    for row in db.execute(
        "SELECT id, type, time_created, data FROM session_message WHERE session_id = ? "
        "AND type IN ('user','assistant','system') ORDER BY CAST(seq AS INTEGER), time_created, id",
        (native_id,),
    ):
        data = _decode(row["data"], label=f"message {row['id']}" if strict else None)
        if not data:
            continue
        data["role"] = row["type"]
        content = data.get("content")
        yield row, data, content if isinstance(content, list) else []


def tool_status(state: dict[str, Any]) -> Literal["ok", "error", "cancelled", "unknown"]:
    """退出码失败优先于工具报告的 completed。"""
    status = state.get("status")
    if (
        status in ("error", "failed")
        or state.get("error")
        or _object(state.get("metadata")).get("exit") not in (None, 0, "0")
    ):
        return "error"
    if status in ("cancelled", "canceled", "interrupted"):
        return "cancelled"
    if status in ("completed", "ok", "success"):
        return "ok"
    return "unknown"


def _output(block: dict, state: dict) -> Any:
    """用换行符连接 v2 的纯文本结果块，其他 JSON 保留原始结构。"""
    output = block.get("output", state.get("output", state.get("content")))
    if (
        isinstance(output, list)
        and output
        and all(_object(b).get("type") == "text" for b in output)
    ):
        return "\n".join(str(b.get("text") or "") for b in output)
    return output


def _task_info(output: Any, metadata: dict) -> tuple[str, str]:
    """从 metadata、task_id 行或 XML 标签中提取子会话 ID 和任务摘要。"""
    text = output if isinstance(output, str) else ""
    match = re.search(r'<task\s+id="([^"]+)"|task_id:\s*(\S+)', text)
    child = metadata.get("sessionId") or (match[1] or match[2] if match else "")
    summary = re.search(r"<task_result>\s*(.*?)\s*</task_result>", text, re.DOTALL)
    return child, summary[1] if summary else text


def _tool_parts(
    block: dict, v2: bool, at_ms: int | None, calls: list[ToolCallInfo]
) -> Iterator[ToolUse | Child | ToolResult]:
    """保留原始工具参数与结果，并单独装配已有导出所需的工具摘要。"""
    state = _object(block.get("state"))
    meta = _object(state.get("metadata"))
    part_id = block.get("id")
    call_id = (part_id if v2 else None) or block.get("callID") or part_id or ""
    name = block.get("name") or block.get("tool") or ""
    args = block.get("input", state.get("input"))
    output = _output(block, state)
    status = tool_status(state)
    clock = _object(state.get("time")) or _object(block.get("time"))
    start = timestamp_ms(clock.get("start"), clock.get("created"))
    end = timestamp_ms(clock.get("end"), clock.get("completed"))
    summary_args = args
    if isinstance(args, dict) and "input" not in block:
        summary_args = dict(args)
        if meta.get("sessionId"):
            summary_args["subagent_session_id"] = meta["sessionId"]
        if meta.get("model"):
            summary_args["subagent_model"] = _model(meta["model"]) if v2 else meta["model"]
        if title := meta.get("title") or state.get("title"):
            summary_args["summary"] = title
    calls.append(
        ToolCallInfo(
            tool_call_id=call_id,
            tool_name=name,
            args_json=json.dumps(summary_args) if summary_args is not None else None,
            result_json=output if isinstance(output, str) or output is None else json.dumps(output),
            state=status if status in ("error", "cancelled") else state.get("status") or "unknown",
            started_ms=start,
        )
    )
    start = start if start is not None else at_ms
    end = end if end is not None else at_ms
    yield ToolUse(call_id, name, args, at_ms=start, part_id=part_id)
    child = summary = agent_type = ""
    if name in ("task", "Agent"):
        child, summary = _task_info(output, meta)
        agent_type = _object(args).get("subagent_type") or "general"
        if not child and status == "ok":
            child = call_id
        if child:
            yield Child(child, "start", call_id, agent_type, at_ms=start, part_id=part_id)
    if status == "unknown" and (output is None or state.get("status") in ("pending", "running")):
        return
    if child:
        yield Child(child, "stop", call_id, agent_type, summary, at_ms=end, part_id=part_id)
    yield ToolResult(
        call_id,
        output,
        status,
        truncated=bool(meta.get("truncated") or state.get("truncated")),
        error=str(state["error"]) if state.get("error") else None,
        at_ms=end,
        part_id=part_id,
    )


def _step(data: dict, at_ms: int | None, part_id: str | None) -> StepFinish:
    """保留原生步骤的结束原因和用量。"""
    reason = data.get("reason") or data.get("finish")
    error = bool(data.get("error")) or reason == "error"
    return StepFinish(
        _usage(data), reason, error if error or reason else None, at_ms=at_ms, part_id=part_id
    )


def _interaction(
    row: sqlite3.Row, data: dict, blocks: list, meta: TranscriptMeta, v2: bool
) -> RawInteraction:
    """按原生顺序装配 parts，旧导出字段仍按消息分组。"""
    times = _object(data.get("time"))
    created = timestamp_ms(row["time_created"])
    started = timestamp_ms(times.get("created"), created)
    completed = timestamp_ms(times.get("completed"))
    time_info = {"created": started} if started is not None else {}
    if completed is not None:
        time_info["completed"] = completed
    parts: list[Text | ToolUse | ToolResult | Child | StepFinish] = []
    calls: list[ToolCallInfo] = []
    direct = data.get("text", data.get("content")) if v2 else data.get("content")
    if (
        isinstance(direct, str)
        and direct
        and not any(_object(b).get("type") == "text" for b in blocks)
    ):
        parts.append(Text(direct, at_ms=started))
    for block in blocks:
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        part_id = block.get("id")
        at_ms = timestamp_ms(
            block.get("time_created"), _object(block.get("time")).get("created"), started
        )
        if kind in ("text", "reasoning") and isinstance(block.get("text"), str):
            parts.append(Text(block["text"], kind, at_ms=at_ms, part_id=part_id))
        elif kind == "tool":
            parts.extend(_tool_parts(block, v2, at_ms, calls))
        elif kind == "step-finish":
            parts.append(_step(block, at_ms, part_id))

    role = data.get("role") or "unknown"
    usage = _usage(data)
    finish = data.get("finish")
    for i in reversed(range(len(parts))):
        step = parts[i]
        if isinstance(step, StepFinish):
            if step.usage is None and usage is not None:
                parts[i] = replace(step, usage=usage)
            usage = usage or step.usage
            finish = finish or step.finish_reason
            break
    else:
        if role == "assistant" and (usage or finish or data.get("error")):
            parts.append(_step(data, completed if completed is not None else started, None))

    reasoning = "\n".join(p.value for p in parts if isinstance(p, Text) and p.kind == "reasoning")
    text = "\n".join(p.value for p in parts if isinstance(p, Text) and p.kind == "text")
    model = _model(data.get("modelID") or data.get("model"), data.get("providerID"))
    provider, sep, model_id = model.partition("/")
    if not sep:
        provider, model_id = "", model
    state = "completed" if finish or completed is not None else "unknown"
    if data.get("error") or finish == "error":
        state = "failed"
    elif finish in ("cancelled", "canceled", "interrupted"):
        state = "cancelled"
    return RawInteraction(
        role=role,
        content=text or None,
        timestamp=utc_from_ms(created).isoformat() if created is not None else "",
        time_info=time_info,
        id=row["id"],
        reasoning=reasoning or None,
        agent=data.get("agent"),
        subagent_name=meta.agent_type,
        subagent_session_id=meta.native_id if meta.parent_id else None,
        tool_calls=calls or None,
        usage=usage,
        model=model or None,
        model_id=model_id or None,
        provider_id=provider or None,
        latency=completed - started if started is not None and completed is not None else None,
        finish_reason=finish,
        state=state,
        parts=tuple(parts),
    )


def _interactions(db: sqlite3.Connection, meta: TranscriptMeta, v2: bool) -> list[RawInteraction]:
    """v1/v2 共用同一套消息装配逻辑。"""
    messages = _v2_messages if v2 else _v1_messages
    return [
        _interaction(row, data, blocks, meta, v2)
        for row, data, blocks in messages(db, meta.native_id)
    ]
