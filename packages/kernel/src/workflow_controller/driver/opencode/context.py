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

"""交接时检查 OpenCode 最近一次已完成的上下文用量，并保存原始消息快照。"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

from .sources import find_opencode_db
from .transcript import _decode, _object, _open_ro, _session_row, _usage

if TYPE_CHECKING:
    from collections.abc import Iterator


def _version(db: sqlite3.Connection, session_id: str, parent_id: str | None) -> bool | None:
    """仅接受指定父级的子会话，None 表示查不到或不属于本次交接。"""
    row, v2 = _session_row(db, session_id)
    if not row or (parent_id is not None and (not parent_id or row.get("parent_id") != parent_id)):
        return None
    return v2


def read_context(session_id: str, parent_id: str | None, env: dict[str, str] | None = None) -> int:
    """仅读取最新 20 条消息，跳过进行中和无有效读数的记录。"""
    try:
        with closing(_open_ro(find_opencode_db(env))) as db:
            v2 = _version(db, session_id, parent_id)
            if v2 is None:
                return 0
            query = (
                "SELECT data FROM session_message WHERE session_id=? AND type='assistant' "
                "ORDER BY CAST(seq AS INTEGER) DESC, time_created DESC LIMIT 20"
                if v2
                else "SELECT data FROM message WHERE session_id=? ORDER BY time_created DESC LIMIT 20"
            )
            for (raw,) in db.execute(query, (session_id,)):
                data = _decode(raw)
                if not v2 and data.get("role") != "assistant":
                    continue
                if not _object(data.get("time")).get("completed") and not (
                    v2 and data.get("finish")
                ):
                    continue
                usage = _usage(data)
                if usage and usage.context_tokens is not None:
                    return usage.context_tokens
    except (sqlite3.Error, OSError):
        return 0
    return 0


def _source_rows(db: sqlite3.Connection, session_id: str, v2: bool) -> Iterator[dict]:
    """v1 保留 message/part 原始行，v2 额外保留角色、序号与消息标识。"""
    if v2:
        for row in db.execute(
            "SELECT id, seq, type, time_created, data FROM session_message WHERE session_id=? "
            "ORDER BY CAST(seq AS INTEGER), time_created, id",
            (session_id,),
        ):
            yield {**dict(row), "kind": "message", "data": json.loads(row["data"])}
        return
    columns = {row[1] for row in db.execute("PRAGMA table_info(part)")}
    part_filter = (
        "session_id=?"
        if "session_id" in columns
        else ("message_id IN (SELECT id FROM message WHERE session_id=?)")
    )
    for kind, raw, _ in db.execute(
        "SELECT 'message', data, time_created FROM message WHERE session_id=? "
        f"UNION ALL SELECT 'part', data, time_created FROM part WHERE {part_filter} "
        "ORDER BY time_created",
        (session_id, session_id),
    ):
        yield {"kind": kind, "data": json.loads(raw)}


def snapshot(
    session_id: str, parent_id: str | None, target: Path, env: dict[str, str] | None = None
) -> bool:
    """流式写入快照，记录损坏时不留下半份交接文件。"""
    temporary = None
    try:
        with closing(_open_ro(find_opencode_db(env))) as db:
            v2 = _version(db, session_id, parent_id)
            if v2 is None:
                return False
            target.parent.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=target.parent, delete=False
            ) as out:
                temporary = Path(out.name)
                for row in _source_rows(db, session_id, v2):
                    out.write(json.dumps(row, ensure_ascii=False) + "\n")
                if not out.tell():
                    return False
            temporary.replace(target)
            return True
    except (sqlite3.Error, OSError, TypeError, ValueError):
        return False
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
