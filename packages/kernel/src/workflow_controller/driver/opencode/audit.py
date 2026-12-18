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

"""OpenCode 离线审计，在单一只读快照中还原父子会话和工具关联。"""

from __future__ import annotations

import json
import re
import sqlite3
from collections import deque
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from workflow_controller.driver.transcript.types import StepFinish, Text, ToolResult, ToolUse
from workflow_controller.session.audit import AuditSource
from workflow_controller.session.events import Event, EventType

from .sources import find_opencode_db
from .transcript import (
    _interaction,
    _metadata,
    _object,
    _open_ro,
    _output,
    _table_exists,
    _v1_messages,
    _v2_messages,
    _v2_session_row,
)

_REQUIRED_COLUMNS = {
    "session": {"id", "parent_id", "directory", "time_created", "time_updated"},
    "message": {"id", "session_id", "time_created", "data"},
    "part": {"id", "message_id", "session_id", "time_created", "data"},
}
_TASK_ID_RE = re.compile(r"<task\s+id=[\"']([^\s\"'>]+)")
_EVENT_HISTORY_WARNING = (
    "OpenCode append-only event history is excluded; transient, removed, or "
    "unpersisted states are not reconstructed."
)

_V2_COLUMNS = {
    "session_v2": {"id", "parent_id", "directory"},
    "session_message": {"id", "session_id", "type", "seq", "time_created", "data"},
}


def read_audit_source(db_path: Path | None, root_session_id: str, project: Path) -> AuditSource:
    """按原生 ID 选择 v1/v2，拒绝其他项目的会话和损坏的证据。"""
    project = project.expanduser().resolve()
    if not project.is_dir():
        raise ValueError(f"project is not a directory: {project}")
    if not root_session_id:
        raise ValueError("OpenCode session ID must not be empty")
    path = (db_path or find_opencode_db({"PWD": str(project)})).expanduser().resolve()
    if not path.is_file():
        raise FileNotFoundError(f"OpenCode database does not exist: {path}")
    try:
        with closing(_open_ro(path)) as conn:
            v2 = _v2_session_row(conn, root_session_id) is not None or (
                _table_exists(conn, "session_v2") and not _table_exists(conn, "session")
            )
            _validate_opencode_schema(conn, v2)
            source = _read_source_rows(conn, root_session_id, project, v2)
    except sqlite3.Error as exc:
        raise ValueError(f"failed to read OpenCode database: {exc}") from exc
    source.warnings.append(_EVENT_HISTORY_WARNING)
    source.producer = "workflow-controller-opencode-offline"
    source.coverage = {
        "source": "opencode-db",
        "opencode_db": str(path),
        "root_session_id": root_session_id,
        "session_count": len(source.session_ids),
        "event_history_included": False,
    }
    return source


def _read_source_rows(
    conn: sqlite3.Connection,
    root_session_id: str,
    project: Path,
    v2: bool,
) -> AuditSource:
    rows = _session_tree(conn, root_session_id, v2)
    if not rows:
        raise KeyError(f"OpenCode session not found: {root_session_id}")
    root = rows[0]
    if not root["directory"]:
        raise ValueError("OpenCode session has no project directory")
    session_directory = Path(str(root["directory"])).expanduser().resolve()
    if session_directory != project and project not in session_directory.parents:
        raise ValueError(f"OpenCode session directory is outside project: {session_directory}")

    parent_by_session = {
        str(row["id"]): str(row["parent_id"]) if row["parent_id"] else None for row in rows
    }
    depths = _session_depths(rows, root_session_id)
    warnings: list[str] = []
    events, parent_tools, initial_prompt = _read_all_session_events(
        conn,
        rows,
        root_session_id,
        warnings,
        v2,
    )
    events.extend(_child_session_events(rows[1:], parent_by_session, parent_tools, warnings))

    session_ids = [str(row["id"]) for row in rows]
    _orphan_task_warnings(parent_tools, session_ids, warnings)
    session = _session_summary(
        root,
        rows,
        root_session_id,
        project,
        parent_by_session,
        depths,
        initial_prompt,
    )
    return AuditSource(
        session=session,
        events=events,
        session_ids=session_ids,
        parent_by_session=parent_by_session,
        parent_tool_by_session=parent_tools,
        warnings=warnings,
    )


def _orphan_task_warnings(
    parent_tools: dict[str, str],
    session_ids: list[str],
    warnings: list[str],
) -> None:
    included_session_ids = set(session_ids)
    for child_id in sorted(set(parent_tools) - included_session_ids):
        warnings.append(
            f"task tool references child session {child_id}, but it is not "
            "included in the parent_id session tree"
        )


def _read_all_session_events(
    conn: sqlite3.Connection,
    rows: list[sqlite3.Row],
    root_session_id: str,
    warnings: list[str],
    v2: bool,
) -> tuple[list[Event], dict[str, str], str | None]:
    parent_tools: dict[str, str] = {}
    events: list[Event] = []
    initial_prompt: str | None = None
    for row in rows:
        session_id = str(row["id"])
        session_events, child_tools, prompt = _read_session_events(
            conn,
            row,
            v2,
            parent_tools.get(session_id),
            warnings,
        )
        events.extend(session_events)
        parent_tools.update(child_tools)
        if session_id == root_session_id and prompt:
            initial_prompt = prompt
    return events, parent_tools, initial_prompt


def _child_session_events(
    rows: list[sqlite3.Row],
    parent_by_session: dict[str, str | None],
    parent_tools: dict[str, str],
    warnings: list[str],
) -> list[Event]:
    events: list[Event] = []
    for row in rows:
        child_id = str(row["id"])
        parent_id = parent_by_session[child_id]
        parent_tool_id = parent_tools.get(child_id)
        scope = _scope(
            child_id,
            parent_id,
            _session_agent(row),
            parent_tool_id=parent_tool_id,
        )
        events.extend(
            [
                Event(
                    f"session:{child_id}:start",
                    child_id,
                    0,
                    _timestamp(
                        _optional_column(row, "time_created"),
                        warnings,
                        label=f"session {child_id} creation time",
                    ),
                    EventType.SUBAGENT_START,
                    {**scope, "agent_type": scope["agent"]},
                ),
                Event(
                    f"session:{child_id}:stop",
                    child_id,
                    0,
                    _timestamp(
                        _optional_column(row, "time_updated"),
                        warnings,
                        label=f"session {child_id} update time",
                    ),
                    EventType.SUBAGENT_STOP,
                    {**scope, "agent_type": scope["agent"]},
                ),
            ]
        )
        if not parent_tool_id:
            warnings.append(f"child session {child_id} has no matching parent task tool call")
    return events


def _session_summary(
    root: sqlite3.Row,
    rows: list[sqlite3.Row],
    root_session_id: str,
    project: Path,
    parent_by_session: dict[str, str | None],
    depths: dict[str, int],
    initial_prompt: str | None,
) -> dict[str, Any]:
    return {
        "id": root_session_id,
        "native_session_id": root_session_id,
        "runtime": "opencode",
        "project_dir": str(project),
        "directory": str(root["directory"]),
        "title": _optional_column(root, "title"),
        "version": _optional_column(root, "version"),
        "agent": _session_agent(root),
        "model": _session_model(root),
        "initial_prompt": initial_prompt,
        "native_sessions": [
            {
                "id": str(row["id"]),
                "parent_id": parent_by_session[str(row["id"])],
                "depth": depths[str(row["id"])],
                "agent": _session_agent(row),
                "model": _session_model(row),
            }
            for row in rows
        ],
    }


def _validate_opencode_schema(conn: sqlite3.Connection, v2: bool) -> None:
    """审计要求能可靠定位会话目录、父子关系和原始记录。"""
    required_columns = _V2_COLUMNS if v2 else _REQUIRED_COLUMNS
    tables = {
        str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    missing_tables = set(required_columns) - tables
    if missing_tables:
        raise ValueError(
            f"OpenCode database is missing tables: {', '.join(sorted(missing_tables))}"
        )
    for table, required in required_columns.items():
        columns = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
        missing = required - columns
        if missing:
            raise ValueError(
                f"OpenCode {table} table is missing columns: {', '.join(sorted(missing))}"
            )


def _session_tree(conn: sqlite3.Connection, root_id: str, v2: bool) -> list[sqlite3.Row]:
    """按父子关系顺序读取当前版本的会话树，环路拒绝导出。"""
    table = "session_v2" if v2 else "session"
    root = conn.execute(f"SELECT * FROM {table} WHERE id=?", (root_id,)).fetchone()
    if root is None:
        return []
    order = "time_created,id" if "time_created" in dict(root) else "id"
    rows = [root]
    seen = {root_id}
    pending = deque([root_id])
    while pending:
        parent_id = pending.popleft()
        children = conn.execute(
            f"SELECT * FROM {table} WHERE parent_id=? ORDER BY {order}",
            (parent_id,),
        ).fetchall()
        for child in children:
            child_id = str(child["id"])
            if child_id in seen:
                raise ValueError(f"OpenCode session parent cycle detected at {child_id}")
            seen.add(child_id)
            rows.append(child)
            pending.append(child_id)
    return rows


def _session_depths(rows: list[sqlite3.Row], root_id: str) -> dict[str, int]:
    """查询已保证父行先于子行，直接累计树深度。"""
    depths = {root_id: 0}
    for row in rows[1:]:
        depths[str(row["id"])] = depths[str(row["parent_id"])] + 1
    return depths


def _text_message_event(
    event_id: str,
    session_id: str,
    iteration: int,
    timestamp: datetime,
    scope: dict[str, Any],
    role: str,
    text: str,
) -> Event:
    event_type = EventType.USER_MESSAGE if role == "user" else EventType.ASSISTANT_MESSAGE
    payload = {
        **scope,
        "content": [{"type": "text", "text": text}],
    }
    return Event(event_id, session_id, iteration, timestamp, event_type, payload)


def _child_session_id(part: dict[str, Any], state: dict[str, Any], tool: str) -> str | None:
    metadata = _object(state.get("metadata"))
    value = metadata.get("sessionId")
    if value:
        return str(value)
    # Only the task tool spawns a subagent; restrict the envelope regex to it
    # so a non-task tool whose output happens to contain "<task id=...>" can't
    # be misattributed as a parent tool-use.
    if tool != "task":
        return None
    output = _output(part, state)
    match = _TASK_ID_RE.search(output) if isinstance(output, str) else None
    return match.group(1) if match else None


def _scope(
    session_id: str,
    parent_session_id: str | None,
    agent: str | None,
    *,
    parent_tool_id: str | None = None,
) -> dict[str, Any]:
    return {
        "agent": agent,
        "native_session_id": session_id,
        "parent_native_session_id": parent_session_id,
        "parent_tool_use_id": parent_tool_id,
    }


def _session_agent(row: sqlite3.Row) -> str | None:
    value = _optional_column(row, "agent")
    if not value:
        return None
    return str(value)


def _session_model(row: sqlite3.Row) -> Any:
    value = _optional_column(row, "model")
    if not value:
        return None
    try:
        return json.loads(str(value))
    except json.JSONDecodeError:
        return str(value)


def _optional_column(row: sqlite3.Row, name: str) -> Any:
    try:
        return row[name]
    except IndexError:
        return None


def _timestamp(
    value: Any,
    warnings: list[str],
    *,
    fallback: Any = None,
    label: str = "timestamp",
) -> datetime:
    selected = value if value is not None else fallback
    if isinstance(selected, str) and selected.isdecimal():
        selected = int(selected)
    if isinstance(selected, (int, float)):
        try:
            return datetime.fromtimestamp(float(selected) / 1000, tz=UTC)
        except (OSError, OverflowError, ValueError):
            pass
    if isinstance(selected, str) and selected:
        try:
            parsed = datetime.fromisoformat(selected.replace("Z", "+00:00"))
        except ValueError:
            pass
        else:
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    warnings.append(
        f"{label} is missing or invalid; timestamp defaulted to 1970-01-01T00:00:00+00:00"
    )
    return datetime.fromtimestamp(0, tz=UTC)


def _read_session_events(
    conn: sqlite3.Connection,
    session: sqlite3.Row,
    v2: bool,
    parent_tool_id: str | None,
    warnings: list[str],
) -> tuple[list[Event], dict[str, str], str | None]:
    """使用与历史导入相同的消息解析器，补齐审计需要的源记录标识和父级。"""
    meta = _metadata(dict(session))
    sid = meta.native_id
    events: list[Event] = []
    child_tools: dict[str, str] = {}
    prompt = None
    iteration = 0
    messages = _v2_messages if v2 else _v1_messages
    for row, data, blocks in messages(conn, sid, strict=True):
        message_id = str(row["id"])
        started = _timestamp(
            _object(data.get("time")).get("created"),
            warnings,
            fallback=row["time_created"],
            label=f"message {message_id} creation time",
        )
        for index, block in enumerate(blocks):
            if not isinstance(block, dict):
                raise ValueError(
                    f"OpenCode message {message_id} contains a malformed content block"
                )
            if not block.get("id"):
                block["id"] = block.get("callID") or f"{message_id}:{index:06d}"
            if block.get("type") == "subtask":
                block["type"] = "text"
                block["text"] = (
                    f"[SUBTASK] {block.get('description') or ''}\n{block.get('prompt') or ''}".strip()
                )
            start = _object(block.get("time")).get("start")
            if start is not None:
                timestamp = _timestamp(start, warnings, label=f"part {block['id']} start time")
                block["time_created"] = round(timestamp.timestamp() * 1000)
        msg = _interaction(row, data, blocks, meta, v2)
        if msg.role == "assistant":
            iteration += 1
        scope = _scope(
            sid, meta.parent_id, msg.agent or meta.agent or None, parent_tool_id=parent_tool_id
        )
        if data.get("error"):
            events.append(
                Event(
                    f"message:{message_id}:error",
                    sid,
                    iteration,
                    started,
                    EventType.ERROR,
                    {**scope, "error": data["error"]},
                )
            )
        by_id = {block["id"]: block for block in blocks}
        for part in msg.parts:
            stamp = started if part.at_ms is None else _timestamp(part.at_ms, warnings)
            key = f"part:{part.part_id}" if part.part_id else f"message:{message_id}"
            if isinstance(part, Text):
                text = (
                    f"<thinking>{part.value}</thinking>"
                    if part.kind == "reasoning"
                    else part.value.strip()
                )
                if not text:
                    continue
                if msg.role == "user" and prompt is None:
                    prompt = text
                events.append(
                    _text_message_event(
                        f"{key}:message" if part.part_id else key,
                        sid,
                        iteration,
                        stamp,
                        scope,
                        msg.role,
                        text,
                    )
                )
            elif isinstance(part, ToolUse):
                args = part.arguments if part.arguments is not None else {}
                events.append(
                    Event(
                        f"{key}:use",
                        sid,
                        iteration,
                        stamp,
                        EventType.TOOL_USE,
                        {
                            **scope,
                            "id": part.call_id,
                            "name": part.name,
                            "input": args if isinstance(args, dict) else {"value": args},
                        },
                    )
                )
                block = by_id[part.part_id]
                child = _child_session_id(block, _object(block.get("state")), part.name)
                if child:
                    child_tools.setdefault(child, part.call_id)
            elif isinstance(part, ToolResult):
                events.append(
                    Event(
                        f"{key}:result",
                        sid,
                        iteration,
                        stamp,
                        EventType.TOOL_RESULT,
                        {
                            **scope,
                            "tool_use_id": part.call_id,
                            "content": part.output if part.output is not None else part.error,
                            "is_error": None if part.status == "unknown" else part.status != "ok",
                        },
                    )
                )
            elif isinstance(part, StepFinish):
                events.append(
                    Event(
                        key if part.part_id else f"{key}:finish",
                        sid,
                        iteration,
                        stamp,
                        EventType.STEP_FINISH,
                        {
                            **scope,
                            "reason": part.finish_reason,
                            "cost": part.usage.cost if part.usage else None,
                        },
                    )
                )
    return events, child_tools, prompt
