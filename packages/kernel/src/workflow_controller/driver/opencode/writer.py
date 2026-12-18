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

"""将历史消息写入工作区独占的 OpenCode 会话库，供原生续跑使用。"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.opencode.replay import fork_env, init_fork_db_from_source
from workflow_controller.driver.opencode.sources import find_opencode_db
from workflow_controller.driver.opencode.store import BUSY_TIMEOUT_MS, opencode_db_path
from workflow_controller.driver.transcript.paths import rewrite_content_string, rewrite_paths
from workflow_controller.plugin.session_history import SessionWriteResult

if TYPE_CHECKING:
    from collections.abc import Iterator

    from workflow_controller.plugin.session_history import (
        HistoryMessage,
        HistoryToolCall,
        SessionHistory,
    )


def _model(model: str) -> dict[str, str]:
    """拆分带可选供应商前缀的模型名。"""
    provider, sep, name = model.partition("/")
    return {"providerID": provider if sep else "", "modelID": name if sep else model}


def _tokens() -> dict[str, Any]:
    """填充原生续跑必需的计量结构。"""
    return {"total": 0, "input": 0, "output": 0, "reasoning": 0, "cache": {"write": 0, "read": 0}}


def _insert(con: sqlite3.Connection, table: str, row: dict[str, Any]) -> None:
    """只写模板实际支持的列，缺少必需表时拒绝发布。"""
    available = {c[1] for c in con.execute(f"PRAGMA table_info({table})")}
    if not available and table == "project":
        return
    if "id" not in available:
        raise RuntimeError(f"Unsupported OpenCode schema: missing {table}.id")
    columns = [key for key in row if key in available]
    placeholders = ",".join("?" for _ in columns)
    con.execute(
        f"INSERT OR REPLACE INTO {table} ({','.join(columns)}) VALUES ({placeholders})",
        [row[key] for key in columns],
    )


def _write_session(con: sqlite3.Connection, history: SessionHistory, target: Path) -> None:
    """先登记目标目录所属项目，再创建无父会话的主会话。"""
    now = time.time_ns() // 1_000_000
    project = (
        "rc_proj_" + hashlib.sha1(str(target).encode(), usedforsecurity=False).hexdigest()[:12]
    )
    _insert(
        con,
        "project",
        {
            "id": project,
            "worktree": str(target),
            "name": f"[reconstructed] {target.name}",
            "time_created": now,
            "time_updated": now,
            "sandboxes": "[]",
        },
    )
    model = _model(history.model)
    session_model = (
        json.dumps(
            {"id": model["modelID"], "providerID": model["providerID"], "variant": "default"},
            ensure_ascii=False,
        )
        if history.model
        else None
    )
    _insert(
        con,
        "session",
        {
            "id": history.native_session_id,
            "project_id": project,
            "parent_id": None,
            "slug": f"reconstructed-{history.native_session_id[:12]}",
            "directory": str(target),
            "title": history.title,
            "version": "0.0.1-reconstructed",
            "summary_additions": 0,
            "summary_deletions": 0,
            "summary_files": 0,
            "time_created": now,
            "time_updated": now,
            "path": "",
            "agent": "build",
            "model": session_model,
            "cost": 0,
            "tokens_input": 0,
            "tokens_output": 0,
            "tokens_reasoning": 0,
            "tokens_cache_read": 0,
            "tokens_cache_write": 0,
        },
    )


def _message_data(
    message: HistoryMessage, model: str, parent: str | None, target: str
) -> dict[str, Any]:
    """同一轮的多个 assistant 步骤都指向最近一条用户消息。"""
    ts = message.started_ms
    data: dict[str, Any] = {"role": message.role, "time": {"created": ts}, "agent": "build"}
    if message.role == "user":
        if model:
            data["model"] = _model(model)
        data["summary"] = {"diffs": []}
    else:
        if parent:
            data["parentID"] = parent
        if model:
            data.update(_model(model))
        data.update(
            mode="build",
            path={"cwd": target, "root": "/"},
            cost=0,
            tokens=_tokens(),
            finish=message.finish_reason,
        )
        data["time"]["completed"] = ts
    return data


def _tool_data(call: HistoryToolCall, origin: str, target: str) -> dict[str, Any]:
    """改写目标目录并保留子会话标识，便于按派发边界重放。"""
    arguments = deepcopy(call.arguments)
    if isinstance(arguments, str):
        arguments = rewrite_content_string(arguments, origin, target)
    else:
        rewrite_paths(arguments, origin, target)
    output = rewrite_content_string(call.output, origin, target)
    if call.child_id and call.child_id not in output:
        output = f"task_id: {call.child_id}" + ("\n" + output if output else "")
    return {
        "type": "tool",
        "tool": call.name,
        "callID": call.call_id,
        "state": {
            "status": "error" if call.is_error else "completed",
            "input": arguments,
            "output": output,
            "time": {"start": call.started_ms, "end": call.ended_ms},
        },
    }


def _parts(
    message: HistoryMessage, origin: str, target: str
) -> Iterator[tuple[int, int, dict[str, Any], str]]:
    """按原生顺序写出片段，显式步骤边界是 OpenCode 续跑的必要条件。"""
    ts = message.started_ms
    if message.role != "user":
        yield ts, ts, {"type": "step-start"}, ""
        for text in message.reasoning:
            yield (
                ts,
                ts,
                {"type": "reasoning", "text": rewrite_content_string(text, origin, target)},
                "",
            )
    if message.text or message.role == "user":
        yield (
            ts,
            ts,
            {"type": "text", "text": rewrite_content_string(message.text, origin, target)},
            "",
        )
    if message.role == "user":
        return
    end = ts
    for call in message.tools:
        yield call.started_ms, call.ended_ms, _tool_data(call, origin, target), call.child_id
        end = max(end, call.started_ms)
    yield (
        end,
        end,
        {
            "type": "step-finish",
            "reason": message.finish_reason or "stop",
            "tokens": _tokens(),
            "cost": 0,
        },
        "",
    )


def _write_messages(
    con: sqlite3.Connection, history: SessionHistory, target: Path
) -> tuple[int, int, dict[str, str]]:
    """写入消息与片段并记录每个子会话对应的原生派发 ID。"""
    sid = history.native_session_id
    parent = None
    dispatches: dict[str, str] = {}
    message_count = part_count = 0
    for index, message in enumerate(history.messages):
        # 回注的 task 结果已包含在工具片段中。原始序号仍参与后续消息 ID 生成。
        if message.role == "user" and (
            message.text.startswith("task_id:") or "<task_result>" in message.text
        ):
            continue
        message_count += 1
        message_id = f"msg_rc_{sid[:8]}_{index:04d}"
        data = _message_data(message, history.model, parent, str(target))
        _insert(
            con,
            "message",
            {
                "id": message_id,
                "session_id": sid,
                "time_created": message.started_ms,
                "time_updated": message.started_ms,
                "data": json.dumps(data, ensure_ascii=False),
            },
        )
        if message.role == "user":
            parent = message_id
        for start, end, part, child in _parts(message, history.origin_cwd, str(target)):
            part_id = f"prt_rc_{sid[:8]}_{part_count:04d}"
            _insert(
                con,
                "part",
                {
                    "id": part_id,
                    "message_id": message_id,
                    "session_id": sid,
                    "time_created": start,
                    "time_updated": end,
                    "data": json.dumps(part, ensure_ascii=False),
                },
            )
            if child:
                dispatches[child] = part_id
            part_count += 1
    return message_count, part_count, dispatches


def write_session(
    history: SessionHistory, *, target_cwd: Path, source_db: Path | None = None
) -> SessionWriteResult:
    """从只读模板创建新库，全部写入成功后才替换目标工作区中的旧库。"""
    target = target_cwd.expanduser().resolve()
    source = (source_db or find_opencode_db()).expanduser().resolve()
    if not source.is_file():
        raise RuntimeError(f"source opencode.db not found: {source}")
    env = fork_env(target)
    destination = opencode_db_path(env)
    if destination.is_symlink() or not destination.resolve().is_relative_to(target):
        raise RuntimeError("OpenCode destination must stay inside the target workspace")
    if destination.exists() and destination.samefile(source):
        raise RuntimeError("OpenCode source and destination must differ")

    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        pending = Path(scratch) / destination.name
        if not init_fork_db_from_source(pending, source):
            raise RuntimeError(f"failed to init fork opencode.db from {source}")
        try:
            with closing(sqlite3.connect(pending, timeout=BUSY_TIMEOUT_MS / 1000)) as con, con:
                _write_session(con, history, target)
                message_count, part_count, dispatches = _write_messages(con, history, target)
        except sqlite3.Error as exc:
            raise RuntimeError(f"failed to write rows to fork opencode.db: {exc}") from exc
        for suffix in ("-wal", "-shm"):
            Path(f"{destination}{suffix}").unlink(missing_ok=True)
        pending.replace(destination)

    return SessionWriteResult(
        database_path=destination,
        env_overrides=env,
        task_part_ids=dispatches,
        message_count=message_count,
        part_count=part_count,
    )
