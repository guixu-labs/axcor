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

"""DSH 离线 headless capture 解析。"""

import json

import pytest

from workflow_controller.driver.dsh.transcript import load_transcript
from workflow_controller.driver.transcript import StepFinish, Text, ToolResult, ToolUse


def test_dsh_reads_capture_and_avoids_duplicate_tools_and_final_text(tmp_path):
    """No inferred user prompt, cached tokens or duplicate final output."""
    events = [
        {"type": "session", "sessionId": "sid", "cwd": "/work"},
        {"type": "thinking", "text": "plan"},
        {"type": "tool_call", "callId": "a", "tool": "bash", "input": {"command": "pwd"}},
        {
            "type": "tool_result",
            "callId": "a",
            "status": "error",
            "result": {"code": 1},
            "error": {"message": "failed"},
        },
        {"type": "text", "text": "done"},
        {"type": "status", "phase": "step_end", "usage": {"inputTokens": 3, "outputTokens": 2}},
        {"type": "status", "phase": "turn_end", "reason": {"kind": "completed"}},
        {"type": "final", "text": "done", "reason": {"kind": "completed"}},
    ]
    path = tmp_path / "capture.ndjson"
    path.write_text("\n".join(json.dumps(e) for e in events))
    transcript = load_transcript(path, "sid")
    assert transcript.meta.directory == "/work"
    parts = [part for row in transcript.interactions for part in row.parts]
    assert [type(p) for p in parts] == [Text, ToolUse, ToolResult, Text, StepFinish]
    thinking, use, result, answer, step = parts
    assert thinking.kind == "reasoning" and answer.value == "done"
    assert use.call_id == result.call_id == "a"
    assert result.status == "error" and result.error == "failed" and result.output == {"code": 1}
    assert step.usage.input == 3 and step.usage.output == 2
    assert step.usage.total is None and step.usage.cache_read is None
    assert transcript.interactions[-1].finish_reason == "completed"


def test_dsh_rejects_missing_invalid_or_foreign_capture(tmp_path):
    """Reading a file must not fall back to DSH_HOME or another session."""
    path = tmp_path / "dsh.ndjson"
    with pytest.raises(ValueError):
        load_transcript(path, "sid")
    for content in (
        "",
        "[]",
        '{"type":"session","sessionId":"other"}',
        '{"type":"text","text":"orphan"}',
    ):
        path.write_text(content)
        with pytest.raises(ValueError):
            load_transcript(path, "sid")
