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

"""异常时间按缺失处理，导入时保留历史的原始顺序。"""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime

from workflow_controller.driver.claude.transcript import load_transcript as read_claude
from workflow_controller.driver.opencode.transcript import load_transcript as read_opencode
from workflow_controller.driver.transcript import RawInteraction, Text, Transcript, TranscriptMeta
from workflow_controller.session.history import import_events


def test_claude_split_and_single_message_use_same_separators(tmp_path):
    """同一消息分行后正文与思考仍按块分隔，超出时间范围的块保留原位置。"""
    blocks = [
        {"type": "text", "text": "A"},
        {"type": "thinking", "thinking": "first"},
        {"type": "text", "text": "B"},
        {"type": "thinking", "thinking": "second"},
    ]
    rows = [
        {"type": "assistant", "timestamp": timestamp, "message": {"id": key, "content": parts}}
        for key, timestamp, parts in [
            ("whole", 10**36, blocks),
            ("split", 1000, blocks[:2]),
            ("split", -(10**36), blocks[2:]),
        ]
    ]
    path = tmp_path / "claude.jsonl"
    path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    history = read_claude(path, "sid")
    whole, split = history.interactions
    assert whole.content == split.content == "A\nB"
    assert whole.reasoning == split.reasoning == "first\nsecond"
    assert whole.timestamp == "" and whole.time_info is None
    assert [p.at_ms for p in split.parts] == [1000, 1000, None, None]
    events = import_events(history, "local", "test")
    assert {event.timestamp for event in events} == {datetime.fromtimestamp(1, UTC)}


def test_opencode_invalid_clocks_fall_back_to_message_time(tmp_path):
    """会话、消息、片段和工具时间越界时仍可读取并导入。"""
    path = tmp_path / "opencode.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session_v2 (id, time_created);
            CREATE TABLE session_message (id, session_id, type, seq, time_created, data);
            INSERT INTO session_v2 VALUES ('s', 1700000000000000000);
            INSERT INTO session_message VALUES ('u','s','user',1,1700000000000000000,'{"text":"go"}');
        """)
        tool = {
            "type": "tool",
            "id": "tool",
            "name": "read",
            "time_created": 10**36,
            "state": {"status": "completed", "time": {"start": 10**36, "end": -(10**36)}},
        }
        data = {"time": {"created": 10**36, "completed": -(10**36)}, "content": [tool]}
        db.execute(
            "INSERT INTO session_message VALUES ('a','s','assistant',2,'0',?)",
            (json.dumps(data),),
        )
        db.commit()
    history = read_opencode(path, "s")
    user, assistant = history.interactions
    assert history.meta.created_ms is None
    assert user.timestamp == "" and not user.time_info
    assert assistant.time_info == {"created": 0} and assistant.latency is None
    assert [p.at_ms for p in assistant.parts] == [0, 0]
    events = import_events(history, "local", "test")
    assert {event.timestamp for event in events} == {datetime.fromtimestamp(0, UTC)}


def test_import_keeps_last_valid_part_time():
    """外部传入的越界时间不应使导入失败或让后续事件回到消息开头。"""
    msg = RawInteraction(
        role="assistant",
        time_info={"created": 1000},
        parts=(Text("A", at_ms=2000), Text("B", at_ms=10**36), Text("C", at_ms=3000)),
    )
    events = import_events(Transcript(TranscriptMeta("s"), [msg]), "local", "test")
    assert [event.timestamp.timestamp() for event in events] == [1, 1, 2, 2, 3]
    assert [event.data["content"][0]["text"] for event in events[2:]] == ["A", "B", "C"]
