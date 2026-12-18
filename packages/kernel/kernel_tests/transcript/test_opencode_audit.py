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

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

from workflow_controller.session.audit import read_audit_source
from workflow_controller.session.events import EventType


def test_child_session_regex_fallback_only_applies_to_task_tool() -> None:
    from workflow_controller.driver.opencode.audit import _child_session_id

    envelope = '<task id="ses_child" state="completed"><task_result>ok</task_result></task>'
    assert _child_session_id({"output": envelope}, {}, "task") == "ses_child"
    # A non-task tool whose output happens to contain the envelope must not be
    # misattributed as a parent tool-use.
    assert _child_session_id({"output": envelope}, {}, "read") is None
    assert _child_session_id({"output": "log line\ntask_id: ses_wrong"}, {}, "task") is None
    # Metadata always wins, regardless of tool name.
    assert _child_session_id({}, {"metadata": {"sessionId": "ses_meta"}}, "read") == "ses_meta"


def test_v2_audit_keeps_nested_tool_evidence_and_completion_state(tmp_path):
    """v2 内嵌工具与子会话使用同一批审计证据，未结束的工具不补结果。"""
    path = tmp_path / "history #1.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session_v2(id, title, parent_id, directory);
            CREATE TABLE session_message(id, session_id, type, seq, time_created, data);
        """)
        db.executemany(
            "INSERT INTO session_v2 VALUES (?,?,?,?)",
            [
                ("root", "one", None, str(tmp_path)),
                ("child", "two", "root", str(tmp_path)),
            ],
        )
        task = {
            "type": "tool",
            "name": "task",
            "id": "t",
            "state": {
                "status": "completed",
                "content": [{"type": "text", "text": "done"}],
                "metadata": {"sessionId": "child"},
            },
        }
        calls = [
            {
                "id": "broken",
                "name": "bash",
                "type": "tool",
                "state": {
                    "status": "completed",
                    "metadata": {"exit": 7},
                    "content": [{"type": "text", "text": "oops"}],
                },
            },
            {"id": "pending", "name": "bash", "type": "tool", "state": {"status": "running"}},
            {"id": "unknown", "name": "read", "type": "tool", "state": {"content": "data"}},
        ]
        db.executemany(
            "INSERT INTO session_message VALUES (?,?,?,?,?,?)",
            [
                ("m1", "root", "assistant", "1", "1000", json.dumps({"content": [task]})),
                ("m2", "child", "assistant", "2", "1200", json.dumps({"content": calls})),
            ],
        )
        db.commit()
    source = read_audit_source(path, "root", tmp_path)
    assert source.parent_tool_by_session == {"child": "t"}
    results = {
        e.data["tool_use_id"]: e.data
        for e in source.events
        if e.event_type == EventType.TOOL_RESULT
    }
    assert results["broken"]["is_error"] is True
    assert results["broken"]["content"] == "oops"
    assert results["broken"]["parent_tool_use_id"] == "t"
    assert results["unknown"]["is_error"] is None
    assert "pending" not in results
