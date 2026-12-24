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

"""API、插件和驱动统一读取已绑定的会话。"""

import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import AppConfig, SessionConfig
from workflow_controller.driver.claude import jsonl
from workflow_controller.driver.claude.transcript import claude_project_key
from workflow_controller.driver.codex.store import OUTPUT_TEXT_LIMIT, RolloutProgressReader
from workflow_controller.driver.opencode import db_reader
from workflow_controller.driver.transcript_manager import TranscriptManager
from workflow_controller.driver.transcript_types import TranscriptContext
from workflow_controller.plugin.context import PluginServices
from workflow_controller.plugin.registry import _session_lookup_factories
from workflow_controller.session.manager import SessionPool
from workflow_controller.store.event_router import EventStoreRouter

from .test_session_units import _synthetic_opencode_db, _synthetic_opencode_db_v2


@pytest.mark.parametrize(
    ("driver", "wrapper"), [("claude_cli", ""), ("claude_sdk", ""), ("codex_cli", "cpx")]
)
async def test_api_and_plugins_use_session_binding(tmp_path, monkeypatch, driver, wrapper):
    """Claude 原生记录和 cpx 捕获都走现有 JSONL 读取器，查询不改变池驻留。"""
    pool = SessionPool()
    router = EventStoreRouter(tmp_path)
    pool.set_event_router(router)
    host = SimpleNamespace(pool=pool, event_router=router, config=AppConfig(runtime="opencode"))
    api = SessionAPI(host)
    services = PluginServices(**_session_lookup_factories(host))
    config = SessionConfig(
        name="worker",
        runtime="opencode",
        cwd=str(tmp_path),
        cli_wrapper=wrapper,
        env_overrides={"CLAUDE_CONFIG_DIR": str(tmp_path), "CANNBOT_PROXY_DIR": "captures"},
    )
    session = await pool.create(config)
    await pool.save_binding(session, driver, "native")
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "opencode")
    if wrapper == "cpx":
        path = tmp_path / "captures/cpx-native.jsonl"
    else:
        path = tmp_path / "projects" / claude_project_key(config.cwd) / "native.jsonl"
        with pytest.raises(FileNotFoundError):
            api.read_transcript(session.id)
    path.parent.mkdir(parents=True)
    path.touch()
    assert api.read_transcript(session.id) == []
    path.write_text('{"type":"user","message":{"content":"hello"}}\n', encoding="utf-8")
    expected = jsonl.read_session(str(path), "native")
    assert [row.content for row in expected] == ["hello"]
    before = router.get_session_sync(session.id)
    with patch.object(
        router, "get_session_sync", side_effect=AssertionError("expected pool lookup")
    ):
        assert api.read_transcript(session.id) == services.read_transcript(session.id) == expected
    assert session.driver is None
    assert pool.discard(session.id)
    assert api.read_transcript(session.id) == services.read_transcript(session.id) == expected
    assert pool.get(session.id) is None
    assert router.get_session_sync(session.id) == before


@pytest.mark.parametrize("write_db", [_synthetic_opencode_db, _synthetic_opencode_db_v2])
def test_opencode_reuses_db_reader(tmp_path, write_db, monkeypatch):
    """离线读取保留 OpenCode 原有的消息、工具与用量。"""
    path = tmp_path / "opencode.db"
    write_db(path, "native")
    ctx = TranscriptContext(driver_id="opencode", native_session_id="native", source_path=path)
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        expected = db_reader.read_session(db, "native")
    assert expected and TranscriptManager.read_session(ctx) == expected
    monkeypatch.setenv("HOME", str(tmp_path))
    for key in ("OPENCODE_DB_PATH", "OPENCODE_DB", "OPENCODE_PROJECT_DIR"):
        monkeypatch.delenv(key, raising=False)
    config = tmp_path / ".opencode/config.json"
    config.parent.mkdir()
    config.write_text(json.dumps({"db_path": path.name}), encoding="utf-8")
    project = TranscriptContext(driver_id="opencode", native_session_id="native", cwd=str(tmp_path))
    assert TranscriptManager.read_session(project) == expected


@pytest.mark.parametrize(
    "driver,wrapper",
    [("claude_cli", ""), ("opencode", ""), ("codex_cli", ""), ("codex_cli", "cpx")],
)
def test_read_missing_source_raises(tmp_path, driver, wrapper):
    """指定的文件或数据库缺失时不能伪装成空会话。"""
    ctx = TranscriptContext(
        driver_id=driver,
        native_session_id="native",
        cli_wrapper=wrapper,
        source_path=tmp_path / "absent",
    )
    with pytest.raises(FileNotFoundError):
        TranscriptManager.read_session(ctx)


def test_claude_rejects_invalid_id(tmp_path):
    """非法会话 ID 属于参数错误。"""
    with pytest.raises(ValueError, match="Invalid Claude"):
        TranscriptManager.read_session(
            TranscriptContext(driver_id="claude_sdk", native_session_id="../bad", cwd=str(tmp_path))
        )


@pytest.mark.parametrize("suffix", [".gz", ".7z"])
def test_cpx_rejects_missing_and_compressed_capture(tmp_path, monkeypatch, suffix):
    """cpx 找不到捕获时沿用定位错误，压缩捕获明确拒绝读取。"""
    monkeypatch.setenv("HOME", str(tmp_path))
    ctx = TranscriptContext(
        driver_id="codex_cli",
        native_session_id="native",
        cli_wrapper="cpx",
        env={"CANNBOT_PROXY_DIR": str(tmp_path)},
    )
    with pytest.raises(ValueError, match="cpx capture file not found"):
        TranscriptManager.read_session(ctx)
    (tmp_path / f"cpx-native.jsonl{suffix}").touch()
    with pytest.raises(NotImplementedError, match="compressed cpx"):
        TranscriptManager.read_session(ctx)


def test_dsh_read_unsupported():
    """DSH 未提供原生读取实现。"""
    with pytest.raises(NotImplementedError):
        TranscriptManager.read_session(
            TranscriptContext(driver_id="dsh", native_session_id="native")
        )


def test_codex_history_reuses_progress_parser(tmp_path):
    """同一份记录中，用户输入和完整工具输出只在历史读取时保留。"""
    path = tmp_path / ".codex/sessions/rollout-native.jsonl"
    path.parent.mkdir(parents=True)
    output = "x" * (OUTPUT_TEXT_LIMIT + 1)
    call = {"type": "function_call", "name": "read", "call_id": "c", "arguments": '{"p": 1}'}
    result = {"type": "function_call_output", "call_id": "c", "output": output}
    answer = {"type": "AgentMessage", "content": [{"text": "done"}]}
    records = [
        ("session_meta", {"id": "native"}),
        ("response_item", {"type": "message", "role": "user", "content": [{"text": "go"}]}),
        ("response_item", {"type": "reasoning", "summary": [{"text": "plan"}]}),
        ("response_item", call),
        ("response_item", result),
        ("event_msg", {"type": "item_completed", "item": answer}),
    ]
    lines = [json.dumps({"type": k, "payload": v}).encode() for k, v in records]
    path.write_bytes(b"\n".join(lines) + b"\n")
    progress = RolloutProgressReader().read_messages(lines)
    assert [msg["type"] for msg in progress] == ["thinking", "tool_use", "tool_result", "text"]
    assert progress[2]["content"] == output[:OUTPUT_TEXT_LIMIT] + "…[截断]"
    ctx = TranscriptContext(driver_id="codex_cli", native_session_id="native", cwd=str(tmp_path))
    user, thought, tool, reply = TranscriptManager.read_session(ctx)
    assert (user.role, user.content, thought.reasoning, reply.content) == (
        "user",
        "go",
        "plan",
        "done",
    )
    (info,) = tool.tool_calls
    assert (info.tool_call_id, info.tool_name, json.loads(info.args_json)) == (
        "c",
        "read",
        {"p": 1},
    )
    assert info.result_json == output


@pytest.mark.parametrize("complete", [False, True])
def test_codex_history_returns_pending_output_at_eof(tmp_path, complete):
    """历史在 EOF 回填结果，实时进度仍等完成事件，孤立结果保留源时间。"""
    path = tmp_path / "rollout.jsonl"
    lines = [
        b'{"timestamp":"t1","type":"response_item","payload":{"type":"function_call","name":"exec_command","call_id":"c"}}',
        b'{"timestamp":"t2","type":"response_item","payload":{"type":"function_call_output","call_id":"c","output":"Process exited with code 2"}}',
        b'{"timestamp":"t3","type":"response_item","payload":{"type":"function_call_output","call_id":"other","output":"orphan"}}',
    ]
    done = b'{"type":"event_msg","payload":{"type":"task_complete"}}'
    path.write_bytes(b"\n".join(lines + ([done] if complete else [])))
    ctx = TranscriptContext(driver_id="codex_cli", native_session_id="native", source_path=path)
    command, orphan = TranscriptManager.read_session(ctx)
    (tool,) = command.tool_calls
    assert (command.timestamp, tool.state, tool.result_json) == (
        "t1",
        "error",
        "Process exited with code 2",
    )
    assert (orphan.role, orphan.timestamp, orphan.tool_calls[0].result_json) == (
        "tool",
        "t3",
        "orphan",
    )
    reader = RolloutProgressReader()
    assert [msg["type"] for msg in reader.read_messages(lines[:2])] == ["tool_use"]
    (result,) = reader.read_messages([done])
    assert result["content"] == tool.result_json


def test_codex_history_skips_blank_lines_and_empty_user_text(tmp_path, caplog):
    """忽略空白和无文本的用户消息，不根据内容猜测消息来源。"""
    path = tmp_path / "rollout.jsonl"
    context = "<environment_context>example</environment_context>"
    lines = [
        json.dumps(
            {
                "type": "response_item",
                "payload": {"type": "message", "role": "user", "content": text},
            }
        )
        for text in ("", "   ", [{"type": "input_image"}], context)
    ]
    path.write_text("\n \t\n".join(lines), encoding="utf-8")
    ctx = TranscriptContext(driver_id="codex_cli", native_session_id="native", source_path=path)
    with caplog.at_level("DEBUG", logger="workflow_controller.driver.codex.rollout"):
        rows = TranscriptManager.read_session(ctx)
    assert [(row.role, row.content) for row in rows] == [("user", context)]
    assert "忽略无法解析的 rollout 行" not in caplog.text
