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

"""Codex 主会话 rollout 离线读取。"""

import gzip
import json

import pytest

from workflow_controller.driver.codex.transcript import load_transcript
from workflow_controller.driver.transcript import Child, StepFinish, Text, ToolResult, ToolUse


def _rollout(path, *records):
    """Write a small rollout with timestamps and a native session ID."""
    entries = [
        ("session_meta", {"id": "sid", "cwd": "/work", "parent_thread_id": "parent"}),
        *records,
    ]
    lines = [
        json.dumps({"type": channel, "timestamp": f"2026-01-01T00:00:{i:02d}Z", "payload": data})
        for i, (channel, data) in enumerate(entries)
    ]
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def test_codex_reads_all_messages_and_keeps_complete_command_output(tmp_path):
    """Only mirror events and fallback results are duplicates, not repeated user text."""
    argument = {"cmd": "ls"}
    output = "x" * 4500
    user = {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "go"}]}
    call = {
        "type": "function_call",
        "name": "exec_command",
        "call_id": "a",
        "arguments": json.dumps(argument),
    }
    fallback = {"type": "function_call_output", "call_id": "a", "output": "fallback"}
    command = {"type": "CommandExecution", "id": "a", "exit_code": 2, "aggregated_output": output}
    counts = {
        "last_token_usage": {"input_tokens": 10, "cached_input_tokens": 4, "output_tokens": 3},
        "total_token_usage": {"input_tokens": 71, "output_tokens": 11},
    }
    path = _rollout(
        tmp_path / "codex.jsonl",
        ("turn_context", {"model": "model-x"}),
        ("event_msg", {"type": "user_message", "message": "go"}),
        ("response_item", user),
        ("response_item", {"type": "reasoning", "summary": [{"text": "plan"}]}),
        ("response_item", call),
        ("response_item", fallback),
        ("event_msg", {"type": "item_completed", "item": command}),
        ("event_msg", {"type": "token_count", "info": counts}),
        ("event_msg", {"type": "task_complete"}),
        ("response_item", user),
    )
    history = load_transcript(path, "sid")
    assert history.meta.directory == "/work" and history.meta.model == "model-x"
    assert history.meta.title == "go" and history.meta.parent_id == "parent"
    assert history.meta.created_ms == 1767225600000
    assert history.meta.cumulative_usage.input == 71
    assert history.meta.cumulative_usage.context_tokens is None
    parts = [part for row in history.interactions for part in row.parts]
    assert [type(p) for p in parts] == [Text, Text, ToolUse, ToolResult, StepFinish, Text]
    first, reasoning, use, result, finish, last = parts
    assert first.value == last.value == "go"
    assert reasoning.kind == "reasoning" and reasoning.value == "plan"
    assert use.arguments == argument and use.call_id == result.call_id == "a"
    assert result.output == output and result.status == "error" and not result.truncated
    assert finish.usage.input == 10 and finish.usage.cache_read == 4
    assert finish.usage.context_tokens == 10
    assert history.interactions[2].tool_calls[0].result_json == result.output


def test_codex_falls_back_to_metadata_and_only_deduplicates_integer_ordinals(tmp_path):
    """布尔序号不应吞掉后续数字序号，空时间可从元数据恢复。"""
    rows = [{"type": "session_meta", "timestamp": None, "payload": {"id": "sid", "timestamp": 0}}]
    rows.extend(
        {
            "type": "event_msg",
            "ordinal": ordinal,
            "timestamp": 10**36,
            "payload": {"type": "agent_message", "message": text},
        }
        for ordinal, text in [(True, "first"), (1, "second"), (1, "duplicate")]
    )
    path = tmp_path / "codex.jsonl"
    path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
    history = load_transcript(path, "sid")
    assert history.meta.created_ms == history.meta.updated_ms == 0
    assert [msg.content for msg in history.interactions] == ["first", "second"]
    assert all(not msg.timestamp and not msg.time_info for msg in history.interactions)


def test_codex_offline_children_and_unknown_result(tmp_path):
    """Read compressed captures with child facts, missing status and structured results."""
    spawn = {"type": "CollabAgentToolCall", "tool": "spawn_agent", "receiver_thread_ids": ["child"]}
    stop = {
        "type": "CollabAgentToolCall",
        "tool": "wait",
        "agents_states": {"child": {"completed": "ok"}},
    }
    path = _rollout(
        tmp_path / "codex.jsonl",
        ("event_msg", {"type": "item_completed", "item": spawn}),
        ("event_msg", {"type": "item_completed", "item": stop}),
        (
            "response_item",
            {"type": "function_call_output", "call_id": "a", "output": {"text": "value"}},
        ),
    )
    zipped = path.with_suffix(".jsonl.gz")
    zipped.write_bytes(gzip.compress(path.read_bytes()))
    start, end, result = [
        part for msg in load_transcript(zipped, "sid").interactions for part in msg.parts
    ]
    assert isinstance(start, Child) and start.child_ref == end.child_ref == "child"
    assert start.phase == "start" and end.phase == "stop"
    assert result.status == "unknown" and result.output == {"text": "value"}


def test_codex_missing_corrupt_or_unrelated_rollout(tmp_path):
    """An explicit read must not silently succeed with partial or unrelated history."""
    path = tmp_path / "codex.jsonl"
    with pytest.raises(ValueError):
        load_transcript(path, "sid")
    _rollout(path)
    with pytest.raises(ValueError):
        load_transcript(path, "other")
    path.write_text(path.read_text() + "\n{")
    with pytest.raises(ValueError, match="line 2"):
        load_transcript(path, "sid")
