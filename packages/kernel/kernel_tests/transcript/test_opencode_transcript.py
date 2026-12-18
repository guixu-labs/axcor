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

"""OpenCode 的原始片段、上下文和会话累计用量。"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

from workflow_controller.driver.opencode.context import read_context, snapshot
from workflow_controller.driver.opencode.transcript import (
    get_metadata,
    list_sessions,
    load_transcript,
)
from workflow_controller.driver.transcript import Child, StepFinish, Text, ToolResult, ToolUse


def test_v1_preserves_part_order_and_separates_usage(tmp_path):
    """保留原始调用 ID、步骤与输出，单步用量不被累计值覆盖。"""
    path = tmp_path / "history #1.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session (id, title, model, tokens_input);
            CREATE TABLE message (id, session_id, time_created, data);
            CREATE TABLE part (id, message_id, time_created, data);
            CREATE TABLE event (aggregate_id, type, seq TEXT, data);
            INSERT INTO session VALUES ('s','test','{"providerID":"p","id":"m"}',18);
            INSERT INTO message VALUES ('msg','s',1,'{"role":"assistant","finish":"stop"}');
            INSERT INTO event VALUES ('s','session.updated.1','10','{"info":{"tokens":{"input":99},"cost":0.5}}');
            INSERT INTO event VALUES ('s','session.updated.1','9','{"data":{"tokens":{"input":1}}}');
        """)
        blocks = [
            {"type": "text", "text": "start"},
            {
                "type": "tool",
                "tool": "bash",
                "callID": "run",
                "state": {
                    "status": "completed",
                    "metadata": {"exit": 1},
                    "input": {"command": "false"},
                    "output": "x" * 701,
                },
            },
            {"type": "reasoning", "text": "failed"},
            {"type": "text", "text": "end"},
            {
                "type": "step-finish",
                "reason": "stop",
                "tokens": {"input": 4, "cache": {"read": 3, "write": 1}},
            },
        ]
        db.executemany(
            "INSERT INTO part VALUES (?, 'msg', ?, ?)",
            [(f"part-{i}", i, json.dumps(b)) for i, b in reversed(list(enumerate(blocks, 2)))],
        )
        db.commit()
    transcript = load_transcript(path, "s")
    assert transcript.meta.model == "p/m"
    assert transcript.meta.cumulative_usage.input == 99
    assert transcript.meta.cumulative_usage.cost == 0.5
    assert transcript.meta.cumulative_usage.context_tokens is None
    (msg,) = transcript.interactions
    assert msg.text(include_reasoning=True) == "startfailedend"
    assert [type(part) for part in msg.parts] == [Text, ToolUse, ToolResult, Text, Text, StepFinish]
    use, result = msg.iter_tools()
    assert use.call_id == result.call_id == "run"
    from workflow_controller.driver.opencode.cli import _opencode_line_to_event

    live = _opencode_line_to_event(
        json.dumps({"type": "tool_use", "part": {"id": "part-1", **blocks[1]}}), "local", 1
    )
    assert live[1].data["tool_use_id"] == result.call_id
    assert live[1].data["is_error"] is True
    assert result.part_id == "part-3" and result.at_ms == 3
    assert result.status == "error" and result.output == "x" * 701
    assert msg.usage.context_tokens == 8
    assert msg.usage.output is None


def test_v2_prefers_native_sequence_and_tracks_children(tmp_path):
    """双写库选 v2，工具结果与子会话保持关联，未完成工具无虚构返回。"""
    path = tmp_path / "dual.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session (id, directory, title, parent_id, time_updated);
            CREATE TABLE session_v2 (id, directory, title, parent_id, time_updated);
            CREATE TABLE session_message (id, session_id, seq TEXT, type, time_created, data);
            INSERT INTO session VALUES ('root','/work','old',NULL,1),('other','/else','other',NULL,4);
            INSERT INTO session_v2 VALUES ('root','/work','new',NULL,3),('child','/work','@build','root',4);
            INSERT INTO session_message VALUES ('u','root','2','user',1,'{"text":"go"}');
            INSERT INTO session_message VALUES ('skip','root','9','idle',1,'{}');
        """)
        blocks = [
            {
                "type": "tool",
                "name": "task",
                "id": "abc",
                "state": {
                    "status": "completed",
                    "metadata": {"sessionId": "child"},
                    "input": {"subagent_type": "build"},
                    "content": [{"type": "text", "text": "done"}],
                },
            },
            {"type": "tool", "name": "bash", "id": "partial", "state": {"content": "partial"}},
            {"type": "tool", "name": "bash", "id": "pending", "state": {"status": "running"}},
        ]
        db.execute(
            "INSERT INTO session_message VALUES ('a','root','10','assistant',1,?)",
            (json.dumps({"content": blocks, "tokens": {"input": 10, "output": 0}}),),
        )
        db.commit()
    assert [meta.native_id for meta in list_sessions(path, "/work")] == ["root"]
    assert get_metadata(path, "root").title == "new"
    assert get_metadata(path, "child").parent_id == "root"
    user, answer = load_transcript(path, "root").interactions
    assert user.text() == "go"
    use, start, stop, result, _, partial, pending, finish = answer.parts
    assert partial.status == "unknown"
    assert [start.phase, stop.phase] == ["start", "stop"]
    assert isinstance(start, Child) and start.child_ref == stop.child_ref == "child"
    assert start.call_id == use.call_id == stop.call_id == result.call_id == "abc"
    assert stop.summary == result.output == "done"
    assert pending.call_id == "pending" and finish.usage.input == 10
    assert finish.usage.output == 0


def test_missing_source_does_not_create_a_database(tmp_path):
    """列表和展示缺库时退化，显式读取报告错误。"""
    path = tmp_path / "missing.db"
    assert list_sessions(path) == []
    assert get_metadata(path, "missing") is None
    with pytest.raises(ValueError):
        load_transcript(path, "missing")
    assert not path.exists()


def test_v2_context_and_snapshot_are_scoped_to_the_parent(tmp_path):
    """上下文只取已完成的最近步骤，快照仍保留进行中的消息。"""
    env = {"XDG_DATA_HOME": str(tmp_path)}
    path = tmp_path / "opencode" / "opencode.db"
    path.parent.mkdir()
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session_v2 (id, parent_id);
            CREATE TABLE session_message (id, session_id, seq TEXT, type, time_created, data);
            INSERT INTO session_v2 VALUES ('child','root');
            INSERT INTO session_message VALUES ('b','child','10','assistant',10,
                '{"time":{"completed":11},"tokens":{"input":5,"cache":{"read":7,"write":1}}}');
            INSERT INTO session_message VALUES ('a','child','2','assistant',2,
                '{"time":{"completed":3},"tokens":{"input":1}}');
            INSERT INTO session_message VALUES ('c','child','11','assistant',12,
                '{"tokens":{"input":999}}');
        """)
    target = tmp_path / "snapshot.jsonl"
    assert read_context("child", "other", env) == 0
    assert not snapshot("child", "other", target, env)
    assert not target.exists()
    assert read_context("child", "root", env) == 13
    assert snapshot("child", "root", target, env)
    rows = [json.loads(line) for line in target.read_text().splitlines()]
    assert [r["id"] for r in rows] == ["a", "b", "c"]
    assert rows[2]["data"]["tokens"]["input"] == 999
