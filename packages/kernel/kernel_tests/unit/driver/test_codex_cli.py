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

import asyncio
import contextlib
import json
import logging
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from workflow_controller.driver import cli_base, codex_catalog, codex_cli
from workflow_controller.driver.codex_cli import (
    CodexCLIDriver,
    _build_args,
    _codex_config_overrides,
    _codex_hook_invocation,
    _codex_line_to_events,
    _codex_proc_env,
    _codex_subagent_fact,
    _drain_stderr,
    _resolve_codex_reset_at,
    _stderr_tail_text,
)
from workflow_controller.driver.hooks import (
    CodexHookConfigWriter,
    DriverHooks,
    SubagentProgressBridge,
)
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.session.events import EventType

_QUERY_ENV = {
    "ANTHROPIC_API_KEY": "secret",
    "ANTHROPIC_BASE_URL": "https://example.test/v1",
}

# 命令/MCP 工具项产出的事件类型三连（USE→RESULT→CALL）
_TOOL_EVENT_TRIPLE = [
    EventType.TOOL_USE,
    EventType.TOOL_RESULT,
    EventType.TOOL_CALL,
]


async def _events_from_spawned_proc(
    monkeypatch: pytest.MonkeyPatch,
    proc: _FakeCodexProc,
    driver: CodexCLIDriver | None = None,
) -> list:
    """把 asyncio.create_subprocess_exec 打成返回 proc，跑标准 query 并收集事件。"""

    async def fake_spawn(*args, **kwargs):
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    if driver is None:
        driver = CodexCLIDriver()
    events = []
    async for event in driver.query(
        "hi",
        model="gpt-test",
        env=_QUERY_ENV,
    ):
        events.append(event)
    return events


async def _query_with_managed_hooks(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    writer: CodexHookConfigWriter,
    fake_spawn,
) -> list:
    """以给定 fake_spawn 跑一次带托管 hooks 的标准 codex query，收集事件。"""
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    events = []
    async for event in CodexCLIDriver().query(
        "hi",
        session_id="session-1",
        model="gpt-test",
        cwd=str(tmp_path),
        env=_QUERY_ENV,
        hooks=DriverHooks(
            session_id="session-1",
            hook_server_base_url="http://127.0.0.1:18765",
            runtime_hook_config_valid=lambda: writer.is_managed(tmp_path),
        ),
    ):
        events.append(event)
    return events


async def _query_with_gate(monkeypatch: pytest.MonkeyPatch, gate, fake_spawn) -> list:
    async def answer_question(session_id: str, data: dict):
        return "yes"

    monkeypatch.setattr(
        "workflow_controller.driver.runtime_gate.PerQueryGate",
        lambda *, hooks, session_id, require_callback: gate,
    )
    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    events = []
    async for event in CodexCLIDriver().query(
        "hi",
        session_id="session-1",
        model="gpt-test",
        env=_QUERY_ENV,
        hooks=DriverHooks(
            session_id="session-1",
            on_gate_question=answer_question,
        ),
    ):
        events.append(event)
    return events


class TestCodexLineToEvents:
    @staticmethod
    def test_thread_started():
        line = json.dumps({"type": "thread.started", "thread_id": "thread-123"})
        events = _codex_line_to_events(line, "sid", 1)
        assert len(events) == 1
        assert events[0].event_type == EventType.ITERATION_START
        assert events[0].data["session_id"] == "thread-123"
        assert events[0].data["subtype"] == "init"

    @staticmethod
    @pytest.mark.parametrize(
        "item_type",
        [
            "CollabAgentToolCall",
            "collab_agent_tool_call",
            "collab_tool_call",
        ],
    )
    def test_subagent_fact_extracts_collab_spawn(item_type):
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "type": item_type,
                    "tool": "spawn_agent",
                    "receiver_thread_ids": ["child-1"],
                    "agents_states": {"child-1": "pending_init"},
                },
            }
        )

        assert _codex_subagent_fact(json.loads(line)) == {
            "kind": "collab",
            "tool": "spawn_agent",
            "child_ids": ["child-1"],
            "states": {"child-1": "pending_init"},
        }

    @staticmethod
    def test_subagent_fact_extracts_parent_started():
        data = {"type": "thread.started", "thread_id": "parent-1"}

        assert _codex_subagent_fact(data) == {
            "kind": "parent_started",
            "parent_id": "parent-1",
        }

    @staticmethod
    @pytest.mark.parametrize(
        "state_value",
        [
            {"status": "completed", "message": None},
            {"completed": "Ran the requested command"},
            "completed",
        ],
    )
    def test_subagent_fact_normalizes_collab_states(state_value):
        data = {
            "type": "item.completed",
            "item": {
                "type": "CollabAgentToolCall",
                "tool": "wait",
                "receiver_thread_ids": [],
                "agents_states": {"child-1": state_value},
            },
        }

        assert _codex_subagent_fact(data)["states"] == {"child-1": "completed"}

    @staticmethod
    def test_turn_completed_normalizes_usage():
        line = json.dumps(
            {
                "type": "turn.completed",
                "usage": {
                    "input_tokens": 100,
                    "cached_input_tokens": 40,
                    "output_tokens": 30,
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 2)
        assert len(events) == 1
        assert events[0].event_type == EventType.STEP_FINISH
        assert events[0].data["usage"] == {
            "input_tokens": 100,
            "output_tokens": 30,
            "cache_creation_input_tokens": 0,
            "cache_read_input_tokens": 40,
        }

    @staticmethod
    def test_turn_completed_normalizes_cache_write_input_tokens():
        line = json.dumps(
            {
                "type": "turn.completed",
                "usage": {
                    "input_tokens": 100,
                    "cached_input_tokens": 40,
                    "cache_write_input_tokens": 55,
                    "output_tokens": 30,
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 2)
        assert len(events) == 1
        assert events[0].event_type == EventType.STEP_FINISH
        assert events[0].data["usage"]["cache_creation_input_tokens"] == 55

    @staticmethod
    def test_turn_failed():
        line = json.dumps({"type": "turn.failed", "error": {"message": "boom"}})
        events = _codex_line_to_events(line, "sid", 1)
        assert len(events) == 1
        assert events[0].event_type == EventType.ERROR
        assert events[0].data["error"] == "boom"

    @staticmethod
    def test_turn_failed_normalizes_responses_protocol_mismatch() -> None:
        line = json.dumps(
            {
                "type": "turn.failed",
                "error": {
                    "message": (
                        "[Invalid request body: body.messages: Field required; "
                        "body.tool_choice: Input should be a valid dictionary]"
                    ),
                },
            }
        )

        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [EventType.ERROR]
        assert events[0].data["error"] == "response is not OpenAI Responses format"

    @staticmethod
    def test_turn_failed_normalizes_missing_messages_parameter():
        line = json.dumps(
            {
                "type": "turn.failed",
                "error": {
                    "message": ("The request failed because it is missing `messages` parameter."),
                },
            }
        )

        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [EventType.ERROR]
        assert events[0].data["error"] == "response is not OpenAI Responses format"

    @staticmethod
    @pytest.mark.parametrize(
        "message",
        [
            "not implemented",
            '{"error":{"message":"not implemented","code":"convert_request_failed"}}',
        ],
    )
    def test_turn_failed_normalizes_gateway_model_conversion_not_implemented(message: str):
        line = json.dumps({"type": "turn.failed", "error": {"message": message}})

        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [EventType.ERROR]
        assert (
            events[0].data["error"]
            == "gateway does not support this model with OpenAI Responses format"
        )

    @staticmethod
    def test_status_numbers_do_not_match_as_substrings():
        line = json.dumps(
            {
                "type": "turn.failed",
                "error": {"message": "port 14018, line 2403, and timeout 429ms"},
            }
        )
        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [EventType.ERROR]


class TestCodexProcEnv:
    @staticmethod
    def test_custom_provider_does_not_rewrite_workspace_config(
        tmp_path,
        monkeypatch,
    ):
        for key in ("ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_MODEL"):
            monkeypatch.delenv(key, raising=False)
        monkeypatch.setenv("OPENAI_API_KEY", "host-openai-real-key")
        monkeypatch.setenv("WORKFLOW_CONTROLLER_CODEX_API_KEY", "host-codex-real-key")
        monkeypatch.setenv("WORKFLOW_CONTROLLER_CODEX_TEST_RESIDUE", "host-codex-residue")
        config_dir = tmp_path / ".codex"
        config_dir.mkdir()
        (config_dir / "config.toml").write_text(
            'notify = true\n[model_providers.existing]\nname = "Existing"\n',
            encoding="utf-8",
        )

        env = _codex_proc_env(
            {
                "ANTHROPIC_API_KEY": "secret",
                "ANTHROPIC_BASE_URL": "https://example.test/v1",
                "ANTHROPIC_MODEL": "gpt-test",
            },
            cwd=str(tmp_path),
        )
        config_text = (config_dir / "config.toml").read_text(encoding="utf-8")
        overrides = _codex_config_overrides("https://example.test/v1")

        assert env["CODEX_HOME"] == str(config_dir)
        assert env["WORKFLOW_CONTROLLER_CODEX_API_KEY"] == "secret"
        assert "ANTHROPIC_API_KEY" not in env
        assert "OPENAI_API_KEY" not in env
        assert "WORKFLOW_CONTROLLER_CODEX_TEST_RESIDUE" not in env
        assert config_text == 'notify = true\n[model_providers.existing]\nname = "Existing"\n'
        assert overrides == [
            "-c",
            'model_provider="workflow_controller"',
            "-c",
            'model_providers.workflow_controller.name="Workflow Controller provider"',
            "-c",
            'model_providers.workflow_controller.base_url="https://example.test/v1"',
            "-c",
            'model_providers.workflow_controller.env_key="WORKFLOW_CONTROLLER_CODEX_API_KEY"',
            "-c",
            'model_providers.workflow_controller.wire_api="responses"',
        ]

    @staticmethod
    def test_gateway_root_base_url_gets_versioned_responses_path():
        overrides = _codex_config_overrides("https://yibuapi.com")

        assert 'model_providers.workflow_controller.base_url="https://yibuapi.com/v1"' in overrides

        explicit = _codex_config_overrides("https://open.bigmodel.cn/api/v1")
        assert (
            'model_providers.workflow_controller.base_url="https://open.bigmodel.cn/api/v1"'
            in explicit
        )

    @staticmethod
    def test_missing_base_url_fails_closed(tmp_path, monkeypatch):
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        monkeypatch.setenv("OPENAI_API_KEY", "host-openai-secret")

        with pytest.raises(ValueError, match="explicit provider base_url"):
            _codex_proc_env(
                {"ANTHROPIC_API_KEY": "secret", "ANTHROPIC_MODEL": "gpt-test"},
                cwd=str(tmp_path),
            )

        with pytest.raises(ValueError, match="explicit provider base_url"):
            _codex_config_overrides("")
        assert not (tmp_path / ".codex").exists()

    @staticmethod
    def test_creates_isolated_codex_home(tmp_path):
        env = _codex_proc_env(_QUERY_ENV, cwd=str(tmp_path))

        assert (tmp_path / ".codex").is_dir()
        assert env["CODEX_HOME"] == str(tmp_path / ".codex")
        assert not (tmp_path / ".codex" / "config.toml").exists()

    @staticmethod
    def test_agent_message():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {"id": "i1", "type": "agent_message", "text": "hello"},
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert len(events) == 1
        assert events[0].event_type == EventType.ASSISTANT_MESSAGE
        assert events[0].data["content"] == [{"type": "text", "text": "hello"}]

    @staticmethod
    def test_reasoning_uses_thinking_block():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {"id": "i1", "type": "reasoning", "text": "thinking..."},
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert events[0].event_type == EventType.ASSISTANT_MESSAGE
        assert events[0].data["content"][0]["type"] == "thinking"

    @staticmethod
    def test_command_execution_emits_tool_events():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "cmd1",
                    "type": "command_execution",
                    "command": "bash -lc ls",
                    "aggregated_output": "README.md",
                    "exit_code": 0,
                    "status": "completed",
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert [e.event_type for e in events] == _TOOL_EVENT_TRIPLE
        assert events[0].data == {
            "id": "cmd1",
            "name": "Bash",
            "input": {"command": "bash -lc ls"},
        }
        assert events[1].data["tool_name"] == "Bash"
        assert events[1].data["content"] == "README.md"
        assert events[1].data["is_error"] is False
        assert events[2].data["arg"] == "bash -lc ls"

    @staticmethod
    def test_command_execution_nonzero_exit_is_error():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "cmd1",
                    "type": "command_execution",
                    "command": "false",
                    "aggregated_output": "failed",
                    "exit_code": 1,
                    "status": "completed",
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert events[1].data["is_error"] is True
        assert events[2].data["is_error"] is True
        assert events[2].data["error"] == "failed"

    @staticmethod
    def test_mcp_tool_call_emits_tool_events():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "mcp1",
                    "type": "mcp_tool_call",
                    "server": "github",
                    "tool": "get_issue",
                    "arguments": {"issue_number": 1},
                    "result": {"content": "issue body"},
                    "status": "completed",
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert [e.event_type for e in events] == _TOOL_EVENT_TRIPLE
        assert events[0].data["name"] == "get_issue"
        assert events[1].data["content"] == "issue body"

    @staticmethod
    def test_mcp_error_is_error():
        line = json.dumps(
            {
                "type": "item.completed",
                "item": {
                    "id": "mcp1",
                    "type": "mcp_tool_call",
                    "tool": "bad",
                    "arguments": {},
                    "error": {"message": "denied"},
                    "status": "failed",
                },
            }
        )
        events = _codex_line_to_events(line, "sid", 1)
        assert events[1].data["is_error"] is True
        assert events[2].data["error"] == "denied"

    @staticmethod
    def test_started_and_updated_ignored():
        started = json.dumps(
            {
                "type": "item.started",
                "item": {"id": "i1", "type": "agent_message", "text": "partial"},
            }
        )
        updated = json.dumps(
            {
                "type": "item.updated",
                "item": {"id": "i1", "type": "agent_message", "text": "partial"},
            }
        )
        assert _codex_line_to_events(started, "sid", 1) == []
        assert _codex_line_to_events(updated, "sid", 1) == []

    @staticmethod
    def test_top_level_error():
        line = json.dumps({"type": "error", "message": "auth failed"})
        events = _codex_line_to_events(line, "sid", 1)
        assert len(events) == 1
        assert events[0].event_type == EventType.ERROR
        assert events[0].data["error"] == "auth failed"

    @staticmethod
    def test_unknown_type_and_bad_json_ignored():
        assert _codex_line_to_events(json.dumps({"type": "unknown"}), "sid", 1) == []
        assert _codex_line_to_events("not json {", "sid", 1) == []

    @pytest.mark.parametrize(
        "provider_env",
        [
            {},
            {"ANTHROPIC_API_KEY": ""},
            {"ANTHROPIC_API_KEY": " \t\n"},
        ],
    )
    def test_missing_provider_api_key_fails_closed(
        self,
        provider_env: dict[str, str],
        monkeypatch,
    ):
        monkeypatch.setenv("ANTHROPIC_API_KEY", "host-anthropic-secret")
        monkeypatch.setenv("OPENAI_API_KEY", "host-openai-secret")
        monkeypatch.setenv("CODEX_HOME", "/tmp/host-codex-home")

        with pytest.raises(ValueError, match="provider API key"):
            _codex_proc_env(provider_env)

    @pytest.mark.parametrize(
        ("message", "kind"),
        [
            ("authentication failed", "auth_error"),
            ("HTTP 429: too many requests", "rejected"),
            ("You’ve hit your usage limit. Try again later.", "rejected"),
        ],
    )
    def test_turn_failed_error_text_becomes_limit_signal(self, message, kind):
        line = json.dumps({"type": "turn.failed", "error": {"message": message}})
        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [
            EventType.RATE_LIMIT,
            EventType.ERROR,
        ]
        assert events[0].data["limit_signal"]["kind"] == kind
        if kind == "rejected":
            assert events[0].data["limit_signal"]["reset_at"] is not None
        assert events[0].data["raw"] == message

    @pytest.mark.parametrize("message", ["authentication failed", "HTTP 429"])
    def test_top_level_error_becomes_limit_signal(self, message):
        line = json.dumps({"type": "error", "message": message})
        events = _codex_line_to_events(line, "sid", 1)

        assert [event.event_type for event in events] == [
            EventType.RATE_LIMIT,
            EventType.ERROR,
        ]
        assert events[1].data["error"] == message

    def test_codex_rate_limit_reset_time_uses_hint_or_five_hour_fallback(self):
        now = datetime(2026, 11, 26, 9, 0, tzinfo=UTC)

        hinted = _resolve_codex_reset_at(
            "HTTP 429: too many requests. Try again at 18:30",
            now=now,
        )
        hinted_meridiem = _resolve_codex_reset_at(
            "You’ve hit your usage limit. Try again at 6:30 PM.",
            now=now,
        )
        hinted_date = _resolve_codex_reset_at(
            "You’ve hit your usage limit. Try again at Nov 30th, 2026 6:30 PM.",
            now=now,
        )
        fallback = _resolve_codex_reset_at("HTTP 429: too many requests", now=now)

        assert hinted == hinted_meridiem == now.replace(hour=18, minute=30)
        assert hinted_date == datetime(2026, 11, 30, 18, 30, tzinfo=UTC)
        assert fallback == now + timedelta(hours=5)


class TestCodexGateConfig:
    @staticmethod
    def test_gate_overrides_fail_closed():
        overrides = _codex_config_overrides(
            "https://example.test/v1",
            gate_url="http://127.0.0.1:9/mcp",
        )

        assert 'mcp_servers.workflow_controller_gate.url="http://127.0.0.1:9/mcp"' in overrides
        assert "mcp_servers.workflow_controller_gate.required=true" in overrides
        assert "mcp_servers.workflow_controller_gate.tool_timeout_sec=86400" in overrides
        assert (
            "mcp_servers.workflow_controller_gate.tools."
            'workflow_controller_ask.approval_mode="approve"' in overrides
        )


class TestBuildArgs:
    @staticmethod
    def test_command_prefix_precedes_codex_command():
        """验证 CLI wrapper 位于完整 Codex 命令前。"""
        args = _build_args(
            bin_path="codex",
            prompt="p",
            model="",
            cwd=None,
            permission_mode="read-only",
            add_dirs=[],
            resume=None,
            fork_session=False,
            command_prefix=["cpx"],
        )

        assert args[:5] == ["cpx", "codex", "exec", "--json", "--skip-git-repo-check"]

    @staticmethod
    def test_basic_args():
        args = _build_args(
            bin_path="codex",
            prompt="do work",
            model="gpt-5",
            cwd="/tmp/proj",
            permission_mode="bypassPermissions",
            add_dirs=[],
            resume=None,
            fork_session=False,
        )
        assert args[:6] == [
            "codex",
            "exec",
            "--json",
            "--skip-git-repo-check",
            "--cd",
            "/tmp/proj",
        ]
        assert "--model" in args
        assert "gpt-5" in args
        assert "--approve-for-me" not in args
        assert args[args.index("--sandbox") + 1] == "danger-full-access"
        assert args[-2:] == ["--", "do work"]

    @staticmethod
    def test_config_overrides_are_process_arguments():
        overrides = _codex_config_overrides("https://a.test/v1")
        args = _build_args(
            bin_path="codex",
            prompt="do work",
            model="gpt-5",
            cwd="/tmp/proj",
            permission_mode="read-only",
            add_dirs=[],
            resume=None,
            fork_session=False,
            config_overrides=overrides,
        )

        assert args[:8] == [
            "codex",
            "exec",
            "--json",
            "--skip-git-repo-check",
            "--cd",
            "/tmp/proj",
            "-c",
            'model_provider="workflow_controller"',
        ]
        assert 'model_providers.workflow_controller.base_url="https://a.test/v1"' in args
        assert "--model" in args

    @staticmethod
    def test_model_catalog_is_injected_as_config_argument(tmp_path):
        catalog = tmp_path / "models.json"
        catalog.write_text(
            '{"models":[{"slug":"test-model"}]}',
            encoding="utf-8",
        )

        overrides = _codex_config_overrides(
            "https://a.test/v1",
            model_catalog=catalog,
        )

        assert f'model_catalog_json="{catalog.resolve()}"' in overrides
        assert 'web_search="disabled"' in overrides

    @staticmethod
    def test_resolve_model_catalog_uses_provider_path(tmp_path):
        catalog = tmp_path / "explicit-models.json"
        catalog.write_text('{"models":[{"slug":"test-model"}]}', encoding="utf-8")

        assert (
            getattr(codex_cli, "_resolve_model_catalog")(
                {"model_catalog_path": str(catalog)},
                "test-model",
            )
            == catalog.resolve()
        )

    @staticmethod
    def test_resolve_model_catalog_expands_home_path(tmp_path, monkeypatch):
        home = tmp_path / "home"
        catalog = home / "models.json"
        catalog.parent.mkdir(parents=True)
        catalog.write_text('{"models":[{"slug":"test-model"}]}', encoding="utf-8")
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setattr(Path, "home", lambda: home)

        assert (
            getattr(codex_cli, "_resolve_model_catalog")(
                {"model_catalog_path": "~/models.json"},
                "test-model",
            )
            == catalog.resolve()
        )

    @staticmethod
    def test_resolve_model_catalog_does_not_fallback_to_host_catalog(
        tmp_path,
        monkeypatch,
    ):
        home = tmp_path / "home"
        host_catalog = home / ".codex" / "models.json"
        host_catalog.parent.mkdir(parents=True)
        host_catalog.write_text('{"models":[]}', encoding="utf-8")
        (host_catalog.parent / "config.toml").write_text(
            f"model_catalog_json = {json.dumps(str(host_catalog))}\n",
            encoding="utf-8",
        )
        monkeypatch.setenv("HOME", str(home))
        monkeypatch.setattr(Path, "home", lambda: home)
        monkeypatch.delenv("CODEX_HOME", raising=False)

        assert getattr(codex_cli, "_resolve_model_catalog")({}, "test-model") is None

    @staticmethod
    def test_resolve_model_catalog_rejects_inaccessible_path(
        tmp_path,
        monkeypatch,
    ):
        catalog = tmp_path / "models.json"
        catalog.write_text('{"models":[{"slug":"test-model"}]}', encoding="utf-8")
        real_is_file = Path.is_file

        def inaccessible_is_file(path: Path) -> bool:
            if path == catalog:
                raise PermissionError
            return real_is_file(path)

        monkeypatch.setattr(Path, "is_file", inaccessible_is_file)

        with pytest.raises(
            ValueError,
            match="请输入合法且包含正确模型名的 model catalog JSON 文件路径",
        ):
            getattr(codex_cli, "_resolve_model_catalog")(
                {"model_catalog_path": str(catalog)},
                "test-model",
            )

    @staticmethod
    def test_resume_and_fork():
        args = _build_args(
            bin_path="codex",
            prompt="continue",
            model="",
            cwd=None,
            permission_mode="workspace-write",
            add_dirs=[],
            resume="thread-1",
            fork_session=True,
        )
        assert args == [
            "codex",
            "exec",
            "--json",
            "--skip-git-repo-check",
            "--sandbox",
            "workspace-write",
            "fork",
            "thread-1",
            "--",
            "continue",
        ]

    @pytest.mark.parametrize(
        ("raw_path", "content"),
        [
            pytest.param("models.json", None, id="relative"),
            pytest.param(None, "{", id="invalid-json"),
            pytest.param(None, "{}", id="missing-models"),
            pytest.param(
                None,
                '{"models":[{"slug":"other-model"}]}',
                id="missing-model",
            ),
        ],
    )
    def test_resolve_model_catalog_rejects_invalid_catalog(
        self,
        tmp_path,
        raw_path,
        content,
    ):
        catalog = tmp_path / "models.json"
        if content is not None:
            catalog.write_text(content, encoding="utf-8")

        with pytest.raises(
            ValueError,
            match="请输入合法且包含正确模型名的 model catalog JSON 文件路径",
        ):
            getattr(codex_cli, "_resolve_model_catalog")(
                {"model_catalog_path": raw_path or str(catalog)},
                "test-model",
            )

    @pytest.mark.parametrize(
        ("permission_mode", "sandbox"),
        [
            ("acceptEdits", "workspace-write"),
            ("default", "read-only"),
            ("read-only", "read-only"),
            ("plan", "read-only"),
            ("workspace-write", "workspace-write"),
            ("danger-full-access", "danger-full-access"),
            ("unknown-mode", "read-only"),
        ],
    )
    def test_permission_mode_mapping(self, permission_mode, sandbox):
        args = _build_args(
            bin_path="codex",
            prompt="p",
            model="",
            cwd=None,
            permission_mode=permission_mode,
            add_dirs=[],
            resume=None,
            fork_session=False,
        )
        assert args == [
            "codex",
            "exec",
            "--json",
            "--skip-git-repo-check",
            "--sandbox",
            sandbox,
            "--",
            "p",
        ]


@pytest.mark.asyncio
async def test_drain_stderr_downgrades_known_and_unknown_noise(caplog):
    """cpx 状态、stdin 提示与普通文本都降级为 debug。"""

    class FakeStderr:
        """StreamReader 形态的 stderr：每个预设行一个 chunk，读空返回 b""。"""

        def __init__(self, lines: list[str]):
            self._chunks = [line.encode() + b"\n" for line in lines]

        async def read(self, _n: int) -> bytes:
            return self._chunks.pop(0) if self._chunks else b""

    lines = [
        "Reading additional input from stdin...",
        "[cpx-cli] launching: codex exec --json",
        "[cpx-cli] ERROR: launch failed",
        "plain continuation text",
    ]
    proc = SimpleNamespace(stderr=FakeStderr(lines))
    tail = deque()
    error_tail = deque()

    with caplog.at_level(logging.DEBUG, logger="workflow_controller.driver.codex_cli"):
        await _drain_stderr(proc, tail, error_tail)

    assert [record.levelno for record in caplog.records] == [
        logging.DEBUG,
        logging.DEBUG,
        logging.ERROR,
        logging.DEBUG,
    ]
    assert list(error_tail) == ["[cpx-cli] ERROR: launch failed"]


@pytest.mark.asyncio
async def test_drain_stderr_warns_errors_and_preserves_error_tail():
    """错误行记错误日志且单独保留，不被后续普通行挤出 tail。"""
    error = "2026-11-17T00:00:00.000000Z ERROR codex_core: boom"
    lines = [f"{error}\n".encode()] + [f"normal {i}\n".encode() for i in range(25)]
    proc = SimpleNamespace(stderr=_FakeCodexErr(lines))
    tail = deque(maxlen=20)
    error_tail = deque(maxlen=20)

    await _drain_stderr(proc, tail, error_tail)

    assert list(error_tail) == [error]
    assert len(tail) == 20
    assert _stderr_tail_text(tail, error_tail).startswith(error)


@pytest.mark.asyncio
async def test_query_resolves_permission_mode(monkeypatch):
    captured: dict[str, object] = {}

    def fake_build_args(*, permission_mode: str, **kwargs):
        captured["permission_mode"] = permission_mode
        return ["/nonexistent-codex-bin"]

    monkeypatch.setattr(codex_cli, "_build_args", fake_build_args)
    driver = CodexCLIDriver(permission_mode="read-only")
    events = []

    async for event in driver.query(
        "hi",
        model="gpt-test",
        env=_QUERY_ENV,
    ):
        events.append(event)

    assert captured["permission_mode"] == "read-only"
    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert events[-1].data["reason"] == "spawn_failed"

    driver = CodexCLIDriver(permission_mode="read-only")

    async for _ in driver.query(
        "hi",
        model="gpt-test",
        permission_mode="workspace-write",
        env=_QUERY_ENV,
    ):
        pass

    assert captured["permission_mode"] == "workspace-write"


@pytest.mark.asyncio
async def test_query_rejects_system_prompt():
    driver = CodexCLIDriver()
    events = []
    async for event in driver.query(
        "hi",
        model="gpt-test",
        system_prompt="x",
    ):
        events.append(event)
    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "system_prompt" in events[1].data["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "env",
    [
        None,
        {
            "WORKFLOW_CONTROLLER_CODEX_AUTH_MODE": "chatgpt_subscription",
            "WORKFLOW_CONTROLLER_CODEX_HOME": "/tmp/host-codex-home",
        },
    ],
)
async def test_query_missing_provider_api_key_rejects_before_spawn(monkeypatch, env):
    def fake_spawn(*args, **kwargs):
        raise AssertionError("codex must not spawn without provider credentials")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "host-anthropic-secret")
    monkeypatch.setenv("OPENAI_API_KEY", "host-openai-secret")
    monkeypatch.setenv("CODEX_HOME", "/tmp/host-codex-home")
    driver = CodexCLIDriver()
    events = [event async for event in driver.query("hi", model="gpt-test", env=env)]

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "provider API key" in events[1].data["error"]
    assert events[-1].data["reason"] == "rejected_params"


@pytest.mark.asyncio
async def test_query_missing_base_url_rejects_before_spawn(monkeypatch):
    def fake_spawn(*args, **kwargs):
        raise AssertionError("codex must not spawn without an explicit base_url")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    monkeypatch.setenv("OPENAI_API_KEY", "host-openai-secret")
    driver = CodexCLIDriver()
    events = []
    async for event in driver.query(
        "hi",
        model="gpt-test",
        env={"ANTHROPIC_API_KEY": "secret"},
    ):
        events.append(event)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "explicit provider base_url" in events[1].data["error"]
    assert events[-1].data["reason"] == "rejected_params"


@pytest.mark.asyncio
async def test_query_requires_explicit_model():
    driver = CodexCLIDriver()
    events = [event async for event in driver.query("hi", model="")]

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "explicit model" in events[1].data["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_turns": 1},
        {"allowed_tools": ["Bash"]},
        {"disallowed_tools": ["Bash"]},
    ],
)
async def test_query_rejects_unsupported_tool_and_turn_params(kwargs):
    driver = CodexCLIDriver()
    events = [event async for event in driver.query("hi", model="gpt-test", **kwargs)]
    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        {"system_prompt": "x"},
        {"max_turns": 1},
        {"allowed_tools": ["Bash"]},
    ],
)
async def test_query_rejects_params_before_gate_start(monkeypatch, kwargs):
    async def answer_question(session_id: str, data: dict):
        return "yes"

    def fake_gate(*args, **kwargs):
        raise AssertionError("invalid params must not start gate")

    monkeypatch.setattr(
        "workflow_controller.driver.runtime_gate.PerQueryGate",
        fake_gate,
    )
    events = []
    async for event in CodexCLIDriver().query(
        "hi",
        model="gpt-test",
        env=_QUERY_ENV,
        hooks=DriverHooks(
            session_id="session-1",
            on_gate_question=answer_question,
        ),
        **kwargs,
    ):
        events.append(event)

    assert events[-1].data["reason"] == "rejected_params"


@pytest.mark.asyncio
async def test_query_internal_error_emits_iteration_end(monkeypatch):
    proc = _FakeCodexProc(0, [b""], [])

    async def failing_wait() -> int:
        raise RuntimeError("boom")

    proc.wait = failing_wait
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert events[-1].data["reason"] == "internal_error"


@pytest.mark.asyncio
async def test_query_rate_limit_error_emits_limit_signal(monkeypatch):
    proc = _FakeCodexProc(
        1,
        [b'{"type":"turn.failed","error":{"message":"HTTP 429: too many requests"}}\n', b""],
        [],
    )
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.RATE_LIMIT,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert events[1].data["limit_signal"]["kind"] == "rejected"


class _FakeCodexIn:
    @staticmethod
    def close() -> None:
        pass


class _FakeCodexOut:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def read(self, _n: int = -1) -> bytes:
        if not self._chunks:
            return b""
        return self._chunks.pop(0)


class _HangingCodexOut:
    """读完给定块后模拟输出流持续阻塞。"""

    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def read(self, _n: int = -1) -> bytes:
        if self._chunks:
            return self._chunks.pop(0)
        await asyncio.Event().wait()
        return b""


class _FakeSubagentMonitor:
    """记录协作事实与 finish 调用的假监视器。"""

    def __init__(self) -> None:
        self.facts: list[dict] = []
        self.finished = False
        self.started_children: set[str] = set()

    async def handle_fact(self, fact: dict) -> None:
        self.facts.append(fact)

    async def finish(self) -> None:
        self.finished = True

    async def notify_subagent_started(self, child_thread_id: str) -> None:
        self.started_children.add(child_thread_id)


class _FakeCodexOpenOut:
    """返回首块后模拟输出流保持打开。"""

    def __init__(self, chunk: bytes, driver: CodexCLIDriver) -> None:
        self._chunk = chunk
        self._driver = driver
        self.second_read = False

    async def read(self, _n: int = -1) -> bytes:
        if self._chunk is None:
            self.second_read = True
            await self._driver.stop()
            return b""
        chunk, self._chunk = self._chunk, None
        return chunk


class _FakeCodexErr:
    """StreamReader 形态的 stderr：每个预设行一个 chunk，读空返回 b""。"""

    def __init__(self, lines: list[bytes]) -> None:
        self._chunks = list(lines)

    async def read(self, _n: int = -1) -> bytes:
        return self._chunks.pop(0) if self._chunks else b""


class _FakeCodexProc:
    def __init__(
        self,
        returncode: int,
        stdout_chunks: list[bytes],
        stderr_lines: list[bytes],
    ) -> None:
        self.returncode = returncode
        self.pid = 1234
        self.stdin = _FakeCodexIn()
        self.stdout = _FakeCodexOut(stdout_chunks)
        self.stderr = _FakeCodexErr(stderr_lines)

    async def wait(self) -> int:
        return self.returncode


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "trust_status", ["trusted", "untrusted", "modified", "missing", "disabled"]
)
async def test_subscription_activation_checks_hooks_with_same_sanitized_home_as_query(
    monkeypatch, tmp_path, trust_status
):
    """A subscription Worker runs only with enabled and trusted project hooks."""
    home = tmp_path / "codex-subscription"
    for key in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN"):
        monkeypatch.setenv(key, "ambient")
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "unrelated-home"))
    project = tmp_path.resolve()
    listed_hooks = [
        {
            "sourcePath": str(project / ".codex" / "hooks.json"),
            "eventName": event[0].lower() + event[1:],
            "handlerType": "command",
            "command": groups[0]["hooks"][0]["command"],
            "enabled": event != "Stop" or trust_status != "disabled",
            "trustStatus": trust_status
            if event == "Stop" and trust_status != "disabled"
            else "trusted",
        }
        for event, groups in CodexHookConfigWriter.build_config()["hooks"].items()
        if event != "Stop" or trust_status != "missing"
    ]
    config = {"config": {"projects": {str(project): {"trust_level": "trusted"}}}, "layers": []}
    if trust_status == "trusted":
        config["layers"] = [
            {
                "name": {"type": "user"},
                "version": "1",
                "config": {
                    "instructions": "x" * (80 * 1024),
                },
            }
        ]
    inventory = {"data": [{"cwd": str(project), "errors": [], "hooks": listed_hooks}]}

    def app_server_process(results):
        """Supply one independent RPC stream for activation or query."""
        proc = AsyncMock(returncode=0)
        proc.stdin = Mock()
        proc.stdin.drain = AsyncMock()
        proc.stdout = asyncio.StreamReader()
        for request_id, result in ((0, {}), *results):
            proc.stdout.feed_data(
                (json.dumps({"id": request_id, "result": result}) + "\n").encode()
            )
        proc.stdout.feed_eof()
        return proc

    activation_server = app_server_process(
        ((2, config), (4, inventory), (6, config), (7, inventory))
    )
    query_server = app_server_process(((1, config), (2, inventory)))
    execution = _FakeCodexProc(0, [b'{"type":"turn.completed","usage":{}}\n'], [])
    spawn = AsyncMock(side_effect=[activation_server, query_server, execution])
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)

    driver = CodexCLIDriver(codex_bin="codex-test")
    binding = SubscriptionBinding(home)
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    if trust_status == "trusted":
        await driver.prepare_execution(tmp_path, provider_binding=binding, env={}, hooks=hooks)
    else:
        with pytest.raises(ValueError, match="Could not verify Codex project hook trust"):
            await driver.prepare_execution(tmp_path, provider_binding=binding, env={}, hooks=hooks)

    inspect_hooks = spawn.call_args
    assert inspect_hooks.args == ("codex-test", "app-server", "--listen", "stdio://")
    request = json.loads(activation_server.stdin.write.call_args.args[0])
    assert request["method"] == "hooks/list"
    assert request["params"]["cwds"] == [str(project)]
    if trust_status != "trusted":
        assert spawn.await_count == 1
        return

    events = [
        event
        async for event in driver.query(
            "hi",
            cwd=str(tmp_path),
            provider_binding=binding,
            model="gpt-test",
            hooks=hooks,
        )
    ]

    assert spawn.await_count == 3
    assert spawn.call_args_list[1] == inspect_hooks
    run = spawn.call_args
    assert run.args[:3] == ("codex-test", "exec", "--json")
    assert 'model_provider="openai"' in run.args
    assert 'forced_login_method="chatgpt"' in run.args
    assert "--dangerously-bypass-hook-trust" not in run.args
    assert inspect_hooks.kwargs["env"] == run.kwargs["env"]
    env = run.kwargs["env"]
    assert env["CODEX_HOME"] == str(home)
    assert (
        not {
            "OPENAI_API_KEY",
            "OPENAI_BASE_URL",
            "CODEX_API_KEY",
            "CODEX_ACCESS_TOKEN",
            "WORKFLOW_CONTROLLER_CODEX_AUTH_MODE",
            "WORKFLOW_CONTROLLER_CODEX_HOME",
            "WORKFLOW_CONTROLLER_CODEX_API_KEY",
        }
        & env.keys()
    )
    assert home.is_dir()
    assert EventType.STEP_FINISH in [event.event_type for event in events]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "authorization", ["first-use", "revoked", "explicitly-untrusted", "unknown-disable-reason"]
)
async def test_subscription_preparation_respects_disabled_project_layer(
    monkeypatch, tmp_path, authorization
):
    """父目录信任不替代 Codex 实际禁用的项目层。"""
    from workflow_controller.driver.authorization_history import record_authorizations

    project = (tmp_path / "workspace").resolve()
    home = tmp_path / "codex"
    home.mkdir()
    CodexHookConfigWriter().prepare(project)
    projects = {str(project.parent): {"trust_level": "trusted"}}
    if authorization == "revoked":
        record_authorizations(home, "codex_cli", project, ("project",))
    if authorization == "explicitly-untrusted":
        projects[str(project)] = {"trust_level": "untrusted"}

    layer = {"name": {"type": "project", "dotCodexFolder": str(project / ".codex")}}
    disabled = {
        "config": {"projects": projects},
        "layers": [
            {
                **layer,
                "disabledReason": (
                    "Project configuration disabled by policy"
                    if authorization == "unknown-disable-reason"
                    else "To load project-local config, hooks, and exec policies, "
                    f"add {project} as a trusted project in {home}/config.toml."
                ),
            },
            {"name": {"type": "user"}, "version": "v1", "config": {"projects": projects}},
        ],
    }
    enabled = {
        "config": {"projects": {**projects, str(project): {"trust_level": "trusted"}}},
        "layers": [layer, {"name": {"type": "user"}, "version": "v2"}],
    }
    hooks = [
        {
            "sourcePath": str(project / ".codex" / "hooks.json"),
            "eventName": event[0].lower() + event[1:],
            "handlerType": "command",
            "command": groups[0]["hooks"][0]["command"],
            "enabled": True,
            "trustStatus": "trusted",
        }
        for event, groups in CodexHookConfigWriter.build_config()["hooks"].items()
    ]
    inventory = {"data": [{"cwd": str(project), "errors": [], "hooks": hooks}]}
    server = AsyncMock(returncode=0)
    server.stdin = Mock()
    server.stdin.drain = AsyncMock()
    server.stdout = asyncio.StreamReader()
    for request_id, result in (
        (0, {}),
        (2, disabled),
        (3, {"version": "v2"}),
        (4, inventory),
        (6, enabled),
        (7, inventory),
    ):
        server.stdout.feed_data((json.dumps({"id": request_id, "result": result}) + "\n").encode())
    server.stdout.feed_eof()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=server))
    options = {
        "provider_binding": SubscriptionBinding(home),
        "env": {},
        "hooks": DriverHooks(
            session_id="s1",
            runtime_hook_config_valid=lambda: True,
            hook_server_base_url="http://127.0.0.1:18765",
        ),
    }
    driver = CodexCLIDriver()

    if authorization == "first-use":
        await driver.prepare_execution(project, **options)
    else:
        with pytest.raises(ValueError, match="Could not verify Codex project hook trust"):
            await driver.prepare_execution(project, **options)

    requests = [json.loads(call.args[0]) for call in server.stdin.write.call_args_list]
    writes = [request for request in requests if request["method"] == "config/batchWrite"]
    if authorization == "first-use":
        assert len(writes) == 1
        assert writes[0]["params"]["edits"] == [
            {
                "keyPath": "projects",
                "value": {str(project): {"trust_level": "trusted"}},
                "mergeStrategy": "upsert",
            }
        ]
    else:
        assert not writes


@pytest.mark.asyncio
async def test_subscription_hook_check_reports_missing_codex_binary(monkeypatch, tmp_path):
    """codex 二进制缺失时提示安装/检查 PATH，而非误导为 hook 未信任。"""
    spawn = AsyncMock(side_effect=FileNotFoundError("codex"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-missing")

    with pytest.raises(ValueError, match="Install the Codex CLI"):
        await driver.prepare_execution(
            tmp_path,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )

    assert spawn.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("oversized", [False, True], ids=["unsupported", "oversized-response"])
async def test_subscription_hook_check_distinguishes_protocol_failures(
    monkeypatch, tmp_path, oversized
):
    """区分缺失 RPC 响应与响应超限。"""
    app_server = AsyncMock()
    app_server.returncode = 0
    app_server.stdin = Mock()
    app_server.stdin.drain = AsyncMock()
    app_server.stdout = asyncio.StreamReader()
    expected = "does not support the experimental hooks/list API"
    if oversized:
        app_server.stdout.feed_data(b'{"id":0,"result":{}}\n')
        app_server.stdout.feed_data(
            b'{"id":2,"result":{"config":"' + b"x" * (8 * 1024 * 1024) + b'"}}\n'
        )
        expected = "response larger than 8 MiB"
    app_server.stdout.feed_eof()
    spawn = AsyncMock(return_value=app_server)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-old")

    with pytest.raises(ValueError, match=expected):
        await driver.prepare_execution(
            tmp_path,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )

    assert spawn.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["config-not-object", "project-entry-scalar"])
async def test_subscription_hook_check_maps_malformed_config_to_unsupported(
    monkeypatch, tmp_path, kind
):
    """畸形 config/read 响应按不支持映射，而不是让 AttributeError 逃逸。"""
    project = tmp_path.resolve()
    if kind == "config-not-object":
        config_read = {"config": "not-an-object"}
    else:
        config_read = {"config": {"projects": {str(project): "scalar"}}, "layers": []}
    app_server = AsyncMock()
    app_server.returncode = 0
    app_server.stdin = Mock()
    app_server.stdin.drain = AsyncMock()
    app_server.stdout = asyncio.StreamReader()
    app_server.stdout.feed_data(b'{"id":0,"result":{}}\n')
    app_server.stdout.feed_data((json.dumps({"id": 2, "result": config_read}) + "\n").encode())
    app_server.stdout.feed_eof()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=app_server))
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-old")

    with pytest.raises(ValueError, match="does not support the experimental hooks/list API"):
        await driver.prepare_execution(
            project,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )


@pytest.mark.asyncio
async def test_subscription_hook_check_reports_version_conflict_as_retryable(monkeypatch, tmp_path):
    """重叠激活的版本化写入冲突按可重试失败报告，而不是误导为 CLI 不支持。"""
    from workflow_controller.driver.hooks import CodexHookConfigWriter

    project = (tmp_path / "workspace").resolve()
    CodexHookConfigWriter().prepare(project)
    app_server = AsyncMock()
    app_server.returncode = 0
    app_server.stdin = Mock()
    app_server.stdin.drain = AsyncMock()
    app_server.stdout = asyncio.StreamReader()
    app_server.stdout.feed_data(b'{"id":0,"result":{}}\n')
    app_server.stdout.feed_data(
        (
            json.dumps(
                {
                    "id": 2,
                    "result": {
                        "config": {"projects": {}},
                        "layers": [{"name": {"type": "user"}, "version": "v1", "config": {}}],
                    },
                }
            )
            + "\n"
        ).encode()
    )
    app_server.stdout.feed_data(
        (
            json.dumps(
                {
                    "id": 3,
                    "error": {"code": "VersionMismatch", "message": "expected v1, got v2"},
                }
            )
            + "\n"
        ).encode()
    )
    app_server.stdout.feed_eof()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=app_server))
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-test")

    with pytest.raises(ValueError, match="another activation updated the same configuration"):
        await driver.prepare_execution(
            project,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )


def _hook_trust_server(monkeypatch, responses):
    """Return a fake app-server preloaded with (id, full JSON-RPC message) responses."""
    server = AsyncMock(returncode=0)
    server.stdin = Mock()
    server.stdin.drain = AsyncMock()
    server.stdout = asyncio.StreamReader()
    for request_id, message in responses:
        server.stdout.feed_data((json.dumps({"id": request_id, **message}) + "\n").encode())
    server.stdout.feed_eof()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=server))
    return server


def _subscription_hooks() -> DriverHooks:
    return DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )


def _trusted_hook_inventory(project: Path) -> dict:
    hooks = [
        {
            "sourcePath": str(project / ".codex" / "hooks.json"),
            "eventName": event[0].lower() + event[1:],
            "handlerType": "command",
            "command": groups[0]["hooks"][0]["command"],
            "enabled": True,
            "trustStatus": "trusted",
        }
        for event, groups in CodexHookConfigWriter.build_config()["hooks"].items()
    ]
    return {"data": [{"cwd": str(project), "errors": [], "hooks": hooks}]}


def _config_write_requests(server: Mock) -> list[dict]:
    requests = [json.loads(call.args[0]) for call in server.stdin.write.call_args_list]
    return [request for request in requests if request["method"] == "config/batchWrite"]


@pytest.mark.asyncio
async def test_subscription_ancestor_untrusted_does_not_override_own_trust(monkeypatch, tmp_path):
    """祖先目录 untrusted 不否决工作区自身的显式 trusted（与 Codex CLI 实测一致）。"""
    project = (tmp_path / "workspace").resolve()
    CodexHookConfigWriter().prepare(project)
    config = {
        "config": {
            "projects": {
                str(project.parent): {"trust_level": "untrusted"},
                str(project): {"trust_level": "trusted"},
            }
        },
        "layers": [{"name": {"type": "user"}, "version": "v1"}],
    }
    inventory = _trusted_hook_inventory(project)
    server = _hook_trust_server(
        monkeypatch,
        (
            (0, {"result": {}}),
            (2, {"result": config}),
            (4, {"result": inventory}),
            (6, {"result": config}),
            (7, {"result": inventory}),
        ),
    )

    await CodexCLIDriver(codex_bin="codex-test").prepare_execution(
        project,
        provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
        env={},
        hooks=_subscription_hooks(),
    )

    assert _config_write_requests(server) == []


@pytest.mark.asyncio
async def test_subscription_hook_check_keeps_non_version_write_errors_generic(
    monkeypatch, tmp_path
):
    """config/batchWrite 的非版本冲突错误不归类为可重试的版本冲突。"""
    project = (tmp_path / "workspace").resolve()
    CodexHookConfigWriter().prepare(project)
    config = {
        "config": {"projects": {}},
        "layers": [{"name": {"type": "user"}, "version": "v1", "config": {}}],
    }
    _hook_trust_server(
        monkeypatch,
        (
            (0, {"result": {}}),
            (2, {"result": config}),
            (3, {"error": {"code": -32600, "message": "config write rejected"}}),
        ),
    )

    with pytest.raises(ValueError, match="does not support the experimental hooks/list API"):
        await CodexCLIDriver(codex_bin="codex-test").prepare_execution(
            project,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=_subscription_hooks(),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["inventory", "verification", "malformed"])
async def test_subscription_preparation_restores_user_trust_tables_after_failure(
    monkeypatch, tmp_path, failure
):
    """Restore project and hook tables after failed preparation, including malformed RPCs."""
    project = (tmp_path / "workspace.with-dot").resolve()
    CodexHookConfigWriter().prepare(project)
    original = {
        "projects": {str(project): {"existing": "keep"}},
        "hooks": {"state": {"another:hook.with-dot": {"trusted_hash": "keep"}}},
    }
    config = {
        "config": original,
        "layers": [{"name": {"type": "user"}, "version": "v1", "config": original}],
    }
    inventory = _trusted_hook_inventory(project)
    for hook in inventory["data"][0]["hooks"]:
        hook.update(trustStatus="untrusted", key=hook["eventName"], currentHash="new")
    invalid_inventory = {"data": [{"cwd": str(project), "errors": ["unreadable"], "hooks": []}]}
    responses = [
        (0, {"result": {}}),
        (2, {"result": config}),
        (3, {"result": {"version": "v2"}}),
        (4, {"result": invalid_inventory if failure == "inventory" else inventory}),
    ]
    if failure != "inventory":
        responses.extend(
            [
                (5, {"result": {"version": "v3"}}),
                (6, {"result": config if failure == "verification" else {}}),
            ]
        )
    responses.append((9, {"result": {"version": "v4"}}))
    server = _hook_trust_server(monkeypatch, responses)

    error = "does not support the experimental" if failure == "malformed" else "Could not verify"
    with pytest.raises(ValueError, match=error):
        await CodexCLIDriver(codex_bin="codex-test").prepare_execution(
            project,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=_subscription_hooks(),
        )

    writes = _config_write_requests(server)
    assert [write["id"] for write in writes] == ([3, 9] if failure == "inventory" else [3, 5, 9])
    rollback = writes[-1]["params"]
    assert rollback["expectedVersion"] == ("v2" if failure == "inventory" else "v3")
    assert rollback["edits"] == [
        {"keyPath": table, "value": original[table], "mergeStrategy": "replace"}
        for table in (["projects"] if failure == "inventory" else ["projects", "hooks"])
    ]


@pytest.mark.asyncio
async def test_app_server_line_maps_truncated_large_line_to_incomplete_error():
    """大响应行中途 EOF 映射为可诊断的失败，而不是裸 IncompleteReadError 逃逸。"""

    class _TruncatedReader:
        async def readuntil(self):
            raise asyncio.LimitOverrunError("separator not found", 3)

        async def readexactly(self, n):
            raise asyncio.IncompleteReadError(b"abc", 3)

    from workflow_controller.driver import codex_hook_trust

    with pytest.raises(codex_hook_trust.CodexHookResponseIncompleteError):
        await codex_hook_trust._read_app_server_line(_TruncatedReader())

    reader = asyncio.StreamReader(limit=4)
    reader.feed_data(b'{"truncated":')
    reader.feed_eof()
    with pytest.raises(codex_hook_trust.CodexHookResponseIncompleteError):
        await codex_hook_trust._read_app_server_line(reader)

    reader = asyncio.StreamReader()
    reader.feed_data(b'{"truncated":')
    reader.feed_eof()
    with pytest.raises(codex_hook_trust.CodexHookResponseIncompleteError):
        await codex_hook_trust._read_app_server_line(reader)


def test_confirmed_authorizations_treats_empty_history_db_as_first_use(tmp_path):
    """建库与建表之间崩溃留下的零字节库按无授权处理，而不是永久失败。"""
    from workflow_controller.driver.authorization_history import confirmed_authorizations

    (tmp_path / ".workflow-controller-authorization.sqlite3").write_bytes(b"")
    assert confirmed_authorizations(tmp_path, "codex_cli", tmp_path) == set()


@pytest.mark.asyncio
async def test_subscription_hook_check_reports_timeout_as_retryable(monkeypatch, tmp_path):
    """探测超时不归入「CLI 不支持」，提示缓慢启动/瞬时挂起并建议重试激活。"""
    from workflow_controller.driver import codex_cli

    monkeypatch.setattr(codex_cli, "_HOOK_TRUST_TIMEOUT", 0.05)
    app_server = AsyncMock()
    app_server.returncode = 0
    app_server.stdin = Mock()
    app_server.stdin.drain = AsyncMock()
    app_server.stdout = asyncio.StreamReader()  # 无响应也无 EOF → readline 挂起
    app_server.stderr = asyncio.StreamReader()
    app_server.stderr.feed_eof()
    spawn = AsyncMock(return_value=app_server)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-slow")

    with pytest.raises(ValueError, match=r"did not respond within 0\.05 seconds"):
        await driver.prepare_execution(
            tmp_path,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )

    assert spawn.await_count == 1


@pytest.mark.asyncio
async def test_subscription_hook_check_drain_timeout_does_not_hang(monkeypatch, tmp_path):
    """stderr 读端被外部持有而挂死时，收尾有防御性超时，不无限阻塞激活。"""
    from workflow_controller.driver import codex_cli

    monkeypatch.setattr(codex_cli, "_HOOK_TRUST_DRAIN_TIMEOUT", 0.05)
    app_server = AsyncMock()
    app_server.returncode = 0
    app_server.stdin = Mock()
    app_server.stdin.drain = AsyncMock()
    app_server.stdout = asyncio.StreamReader()
    app_server.stdout.feed_eof()  # 主路径：hooks/list 无结果 → UNSUPPORTED
    app_server.stderr = asyncio.StreamReader()  # 永不 EOF → drain 挂死，靠防御性超时收尾
    spawn = AsyncMock(return_value=app_server)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    hooks = DriverHooks(
        session_id="session-1",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    driver = CodexCLIDriver(codex_bin="codex-old")

    with pytest.raises(ValueError, match="does not support the experimental hooks/list API"):
        await driver.prepare_execution(
            tmp_path,
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            env={},
            hooks=hooks,
        )

    assert spawn.await_count == 1


@pytest.mark.asyncio
async def test_subscription_reports_exec_error_without_login_preflight(monkeypatch, tmp_path):
    """The only subprocess is inference, and its error reaches the caller."""
    execution = _FakeCodexProc(1, [], [b"Error: ChatGPT login is required.\n"])
    spawn = AsyncMock(return_value=execution)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)

    events = [
        event
        async for event in CodexCLIDriver().query(
            "hi",
            cwd=str(tmp_path),
            provider_binding=SubscriptionBinding(tmp_path / "codex-subscription"),
            model="gpt-test",
        )
    ]

    assert spawn.call_count == 1
    assert spawn.call_args.args[:3] == ("codex", "exec", "--json")
    assert events[-2].event_type == EventType.ERROR
    assert "ChatGPT login is required." in events[-2].data["error"]


@pytest.mark.asyncio
async def test_missing_cpx_reports_wrapper_command_and_remedy(monkeypatch):
    """验证 cpx 缺失时按 wrapper 报错。"""
    spawn = AsyncMock(side_effect=FileNotFoundError("cpx"))
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec", spawn
    )
    events = []
    async for event in CodexCLIDriver(
        codex_bin="codex",
        command_prefix=["cpx"],
    ).query("hi", model="gpt-test", env=_QUERY_ENV):
        events.append(event)

    assert spawn.call_args.args[:2] == ("cpx", "codex")
    assert events[1].data["error"].startswith("command not found: cpx;")
    assert "install cpx" in events[1].data["error"]


@pytest.mark.asyncio
async def test_glm_5_2_preset_catalog_is_injected(monkeypatch, tmp_path):
    monkeypatch.setattr(
        codex_catalog,
        "_bundled_model_slugs",
        lambda: frozenset(),
    )
    resolution = codex_catalog.resolve_codex_catalog(
        model="glm-5.2",
        config_dir=tmp_path,
    )
    assert resolution.status == "preset"
    catalog = resolution.model_catalog_path
    assert catalog is not None
    spawn = AsyncMock(return_value=_FakeCodexProc(0, [b""], []))
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec", spawn
    )

    _ = []
    async for event in CodexCLIDriver().query(
        "hi",
        model="glm-5.2",
        env={**_QUERY_ENV, "model_catalog_path": str(catalog)},
    ):
        _.append(event)

    assert f'model_catalog_json="{catalog.resolve()}"' in spawn.call_args.args
    model_index = spawn.call_args.args.index("--model")
    assert spawn.call_args.args[model_index + 1] == "glm-5.2"
    assert "model_catalog_path" not in spawn.call_args.kwargs["env"]
    assert not [key for key in spawn.call_args.kwargs["env"] if key.endswith("MODEL_CATALOG")]


@pytest.mark.asyncio
async def test_claude_model_with_catalog_is_passed_to_codex(monkeypatch, tmp_path):
    catalog = tmp_path / "models.json"
    catalog.write_text('{"models":[{"slug":"claude-opus-5-5"}]}', encoding="utf-8")
    spawn = AsyncMock(return_value=_FakeCodexProc(0, [b""], []))
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec", spawn
    )

    events = []
    async for event in CodexCLIDriver().query(
        "hi",
        model="claude-opus-5-5",
        env={**_QUERY_ENV, "model_catalog_path": str(catalog)},
    ):
        events.append(event)

    assert not [event for event in events if event.event_type == EventType.ERROR]
    assert f'model_catalog_json="{catalog.resolve()}"' in spawn.call_args.args
    model_index = spawn.call_args.args.index("--model")
    assert spawn.call_args.args[model_index + 1] == "claude-opus-5-5"


@pytest.mark.asyncio
async def test_missing_provider_catalog_omits_codex_config(monkeypatch):
    spawn = AsyncMock(return_value=_FakeCodexProc(0, [b""], []))
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec", spawn
    )

    _ = []
    async for event in CodexCLIDriver().query(
        "hi",
        model="gpt-test",
        env=_QUERY_ENV,
    ):
        _.append(event)

    assert spawn.await_count == 1
    assert not any(argument.startswith("model_catalog_json=") for argument in spawn.call_args.args)


@pytest.mark.asyncio
async def test_query_spawns_codex_in_requested_cwd(monkeypatch, tmp_path):
    spawn = AsyncMock(return_value=_FakeCodexProc(0, [b""], []))
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec", spawn
    )

    async for _ in CodexCLIDriver().query(
        "hi",
        model="gpt-test",
        cwd=str(tmp_path),
        env=_QUERY_ENV,
    ):
        pass

    assert spawn.call_args.kwargs["cwd"] == str(tmp_path)
    cwd_index = spawn.call_args.args.index("--cd")
    assert spawn.call_args.args[cwd_index + 1] == str(tmp_path)


@pytest.mark.asyncio
async def test_query_zero_exit_emits_iteration_end(monkeypatch):
    proc = _FakeCodexProc(
        0,
        [b'{"type":"thread.started","thread_id":"t1"}\n', b""],
        [],
    )
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ITERATION_START,
        EventType.ITERATION_END,
    ]


@pytest.mark.asyncio
async def test_query_starts_and_stops_gate(monkeypatch):
    class FakeGate:
        url = "http://127.0.0.1:9/mcp"

        def __init__(self):
            self.started = False
            self.stopped = False

        async def start(self):
            self.started = True

        async def stop(self):
            self.stopped = True

    gate = FakeGate()
    proc = _FakeCodexProc(0, [], [])
    captured = {}

    async def fake_spawn(*args, **kwargs):
        captured["args"] = args
        return proc

    events = await _query_with_gate(monkeypatch, gate, fake_spawn)

    assert events[-1].event_type == EventType.ITERATION_END
    assert gate.started and gate.stopped
    assert 'mcp_servers.workflow_controller_gate.url="http://127.0.0.1:9/mcp"' in captured["args"]


@pytest.mark.asyncio
async def test_query_gate_failure_does_not_spawn(monkeypatch):
    class FakeGate:
        stopped = False

        async def start(self):
            raise RuntimeError("no port")

        async def stop(self):
            self.stopped = True

    gate = FakeGate()

    def fake_spawn(*args, **kwargs):
        raise AssertionError("gate failure must not spawn codex")

    events = await _query_with_gate(monkeypatch, gate, fake_spawn)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert events[-1].data["reason"] == "gate_failed"
    assert gate.stopped


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_during", ["gate_start", "spawn"])
async def test_query_cancellation_stops_gate_before_stream(monkeypatch, cancel_during):
    async def answer_question(session_id: str, data: dict):
        return "yes"

    class FakeGate:
        url = "http://127.0.0.1:9/mcp"

        def __init__(self):
            self.stopped = False

        async def start(self):
            reached_cancel_point.set()
            if cancel_during == "gate_start":
                await asyncio.Event().wait()

        async def stop(self):
            self.stopped = True

    gate = FakeGate()
    reached_cancel_point = asyncio.Event()

    async def fake_spawn(*args, **kwargs):
        reached_cancel_point.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(
        "workflow_controller.driver.runtime_gate.PerQueryGate",
        lambda *, hooks, session_id, require_callback: gate,
    )
    monkeypatch.setattr(
        "workflow_controller.driver.codex_cli.asyncio.create_subprocess_exec",
        fake_spawn,
    )
    events = CodexCLIDriver().query(
        "hi",
        session_id="session-1",
        model="gpt-test",
        env=_QUERY_ENV,
        hooks=DriverHooks(
            session_id="session-1",
            on_gate_question=answer_question,
        ),
    )

    try:
        assert (await events.__anext__()).event_type == EventType.USER_MESSAGE
        query_task = asyncio.create_task(events.__anext__())
        await asyncio.wait_for(reached_cancel_point.wait(), timeout=1)
        query_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await query_task
    finally:
        await events.aclose()

    assert gate.stopped


async def test_query_forwards_subagent_facts_and_finishes_monitor(monkeypatch):
    monitor = _FakeSubagentMonitor()
    proc = _FakeCodexProc(
        0,
        [
            b'{"type":"thread.started","thread_id":"parent-1"}\n',
            b'{"type":"item.completed","item":{"type":"CollabAgentToolCall",'
            b'"tool":"spawn_agent","receiver_thread_ids":["child-1"],'
            b'"agents_states":{"child-1":"pending_init"}}}\n',
            b'{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":2}}\n',
            b"",
        ],
        [],
    )

    async def fake_spawn(*args, **kwargs):
        return proc

    async def on_subagent_progress(_session_id: str, _data: dict) -> None:
        return None

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    monkeypatch.setattr(
        codex_cli,
        "SubagentProgressMonitor",
        lambda hooks, session_id, codex_home: monitor,
    )
    driver = CodexCLIDriver()
    events = [
        event
        async for event in driver.query(
            "hi",
            model="gpt-test",
            env=_QUERY_ENV,
            session_id="sid",
            hooks=DriverHooks(session_id="sid", on_subagent_progress=on_subagent_progress),
        )
    ]

    assert events[-1].event_type == EventType.ITERATION_END
    assert monitor.facts == [
        {"kind": "parent_started", "parent_id": "parent-1"},
        {
            "kind": "collab",
            "tool": "spawn_agent",
            "child_ids": ["child-1"],
            "states": {"child-1": "pending_init"},
        },
    ]
    assert monitor.finished


@pytest.mark.asyncio
async def test_query_cancel_finishes_subagent_monitor(monkeypatch):
    monitor = _FakeSubagentMonitor()
    bridge = SubagentProgressBridge()
    proc = _FakeCodexProc(0, [], [])
    proc.stdout = _HangingCodexOut(
        [
            b'{"type":"thread.started","thread_id":"parent-1"}\n',
            b'{"type":"item.completed","item":{"type":"CollabAgentToolCall",'
            b'"tool":"spawn_agent","receiver_thread_ids":["child-1"],'
            b'"agents_states":{"child-1":"pending_init"}}}\n',
        ]
    )

    async def fake_spawn(*args, **kwargs):
        return proc

    async def on_subagent_progress(_session_id: str, _data: dict) -> None:
        return None

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_spawn)
    monkeypatch.setattr(
        codex_cli,
        "SubagentProgressMonitor",
        lambda hooks, session_id, codex_home: monitor,
    )
    driver = CodexCLIDriver()
    events = driver.query(
        "hi",
        model="gpt-test",
        env=_QUERY_ENV,
        session_id="sid",
        hooks=DriverHooks(
            session_id="sid",
            on_subagent_progress=on_subagent_progress,
            subagent_progress_bridge=bridge,
        ),
    )

    async def consume() -> None:
        async for _event in events:
            pass

    task = asyncio.create_task(consume())
    for _ in range(200):
        if len(monitor.facts) == 2:
            break
        await asyncio.sleep(0.01)
    await bridge.notify_started("child-1")
    assert monitor.started_children == {"child-1"}
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert len(monitor.facts) == 2
    assert monitor.finished
    assert bridge._monitor is None


@pytest.mark.asyncio
async def test_query_ends_after_turn_completed_without_stdout_eof(monkeypatch):
    driver = CodexCLIDriver()
    proc = _FakeCodexProc(-9, [], [])
    proc.stdout = _FakeCodexOpenOut(
        b'{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":2}}\n',
        driver,
    )
    events = await _events_from_spawned_proc(monkeypatch, proc, driver)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.STEP_FINISH,
        EventType.ITERATION_END,
    ]
    assert not proc.stdout.second_read


@pytest.mark.asyncio
async def test_query_nonzero_exit_after_final_turn_completed_without_newline(monkeypatch):
    proc = _FakeCodexProc(
        3,
        [b'{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":2}}', b""],
        [],
    )
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.STEP_FINISH,
        EventType.ITERATION_END,
    ]


@pytest.mark.asyncio
async def test_query_nonzero_exit_emits_error_with_stderr_tail(monkeypatch):
    proc = _FakeCodexProc(
        3,
        [b'{"type":"thread.started","thread_id":"t1"}\n', b""],
        [b"boom one\n", b"boom two\n"],
    )
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ITERATION_START,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    err = events[2].data["error"]
    assert "code 3" in err
    assert "boom one" in err
    assert "boom two" in err


@pytest.mark.asyncio
async def test_query_nonzero_exit_after_stream_error_no_fallback_and_ends_iteration(monkeypatch):
    proc = _FakeCodexProc(
        1,
        [
            b'{"type":"error","message":"auth failed"}\n'
            b'{"type":"turn.failed","error":{"message":"boom"}}\n',
            b"",
        ],
        [b"fallback stderr\n"],
    )
    events = await _events_from_spawned_proc(monkeypatch, proc)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert events[1].data["error"] == "auth failed"
    assert events[2].data["error"] == "boom"
    assert "fallback stderr" not in events[-1].data.get("error", "")


@pytest.mark.asyncio
async def test_query_stop_emits_iteration_end(monkeypatch):
    proc = _FakeCodexProc(-9, [], [])
    driver = CodexCLIDriver()
    proc.stdout = _FakeCodexStoppingOut(driver)

    def fake_kill_proc(fake_proc: _FakeCodexProc) -> None:
        fake_proc.returncode = -9

    # stop() 继承自基类（经 cli_base.kill_proc_group），query 收尾走本模块绑定
    monkeypatch.setattr(codex_cli, "kill_proc_group", fake_kill_proc)
    monkeypatch.setattr(cli_base, "kill_proc_group", fake_kill_proc)
    events = await _events_from_spawned_proc(monkeypatch, proc, driver)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ITERATION_END,
    ]
    assert all(event.event_type != EventType.ERROR for event in events)


class _FakeCodexStoppingOut:
    def __init__(self, driver: CodexCLIDriver) -> None:
        self._driver = driver
        self._stopped = False

    async def read(self, _n: int = -1) -> bytes:
        if not self._stopped:
            self._stopped = True
            await self._driver.stop()
        return b""


class _FakeCodexStopWithChunkOut:
    """stop 与 chunk 同批到达：已读 chunk 的行必须完整消费（块级 stop 语义）。"""

    def __init__(self, chunk: bytes, driver: CodexCLIDriver) -> None:
        self._chunk = chunk
        self._driver = driver
        self._read = False

    async def read(self, _n: int = -1) -> bytes:
        if self._read:
            return b""
        self._read = True
        await self._driver.stop()
        return self._chunk


@pytest.mark.asyncio
async def test_query_stop_mid_chunk_still_consumes_read_chunk(monkeypatch):
    proc = _FakeCodexProc(-9, [], [])
    driver = CodexCLIDriver()
    proc.stdout = _FakeCodexStopWithChunkOut(
        b'{"type":"thread.started","thread_id":"t1"}\n'
        b'{"type":"turn.completed","usage":{"input_tokens":1,"output_tokens":2}}\n',
        driver,
    )

    def fake_kill_proc(fake_proc: _FakeCodexProc) -> None:
        fake_proc.returncode = -9

    monkeypatch.setattr(codex_cli, "kill_proc_group", fake_kill_proc)
    monkeypatch.setattr(cli_base, "kill_proc_group", fake_kill_proc)
    events = await _events_from_spawned_proc(monkeypatch, proc, driver)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ITERATION_START,
        EventType.STEP_FINISH,
        EventType.ITERATION_END,
    ]


@pytest.mark.asyncio
async def test_query_enables_managed_hooks(tmp_path, monkeypatch):
    verify = AsyncMock(return_value=None)
    monkeypatch.setattr(CodexCLIDriver, "_check_hook_trust", verify)
    writer = CodexHookConfigWriter()
    writer.prepare(tmp_path)
    proc = _FakeCodexProc(0, [], [])
    captured: dict[str, object] = {}

    async def fake_spawn(*args, **kwargs):
        captured["args"] = args
        captured["env"] = kwargs["env"]
        return proc

    events = await _query_with_managed_hooks(monkeypatch, tmp_path, writer, fake_spawn)

    assert [event.event_type for event in events][-1] == EventType.ITERATION_END
    verify.assert_awaited_once()
    assert "--dangerously-bypass-hook-trust" not in captured["args"]
    env = captured["env"]
    assert env["WORKFLOW_CONTROLLER_HOOK_SERVER_URL"] == "http://127.0.0.1:18765"


@pytest.mark.asyncio
async def test_query_rejects_changed_hooks_before_spawn(tmp_path, monkeypatch):
    writer = CodexHookConfigWriter()
    writer.prepare(tmp_path)
    hooks_file = tmp_path / ".codex" / "hooks.json"
    hooks_file.write_text("{}", encoding="utf-8")

    def fake_spawn(*args, **kwargs):
        raise AssertionError("changed hooks must fail before spawn")

    events = await _query_with_managed_hooks(monkeypatch, tmp_path, writer, fake_spawn)

    assert events[-1].data["reason"] == "rejected_params"
    assert "managed" in events[1].data["error"]


def test_query_rejects_invalid_hook_url(tmp_path):
    writer = CodexHookConfigWriter()
    writer.prepare(tmp_path)

    with pytest.raises(ValueError, match="HTTP URL with host and port"):
        _codex_hook_invocation(
            DriverHooks(
                session_id="session-1",
                hook_server_base_url="https://127.0.0.1:18765",
                runtime_hook_config_valid=lambda: writer.is_managed(tmp_path),
            ),
        )


def test_codex_proc_env_drops_host_provider_secrets(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-secret")
    monkeypatch.setenv("ANTHROPIC_MODEL", "claude-sonnet-4")
    monkeypatch.setenv("OPENCODE_CONFIG_CONTENT", "{}")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "claude-oauth-secret")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-secret")
    monkeypatch.setenv("CODEX_HOME", "/tmp/codex-home")

    env = getattr(codex_cli, "_codex_proc_env")(
        _QUERY_ENV,
        cwd=str(tmp_path),
    )

    assert "ANTHROPIC_API_KEY" not in env
    assert "ANTHROPIC_MODEL" not in env
    assert "OPENCODE_CONFIG_CONTENT" not in env
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in env
    assert "OPENAI_API_KEY" not in env
    assert env["WORKFLOW_CONTROLLER_CODEX_API_KEY"] == "secret"
    assert env["CODEX_HOME"] == str(tmp_path / ".codex")


def test_read_tools_confine_files_and_search(tmp_path, monkeypatch):
    """三个读取入口和目录列表都不能借链接读出项目。"""
    from workflow_controller.driver import codex_read_tools as read_tools

    project = tmp_path / "project"
    project.mkdir()
    monkeypatch.chdir(project)
    (project / "file.txt").write_text("needle")
    (tmp_path / "private").write_text("needle outside")
    (project / "link").symlink_to(tmp_path / "private")
    (project / "escape").symlink_to(tmp_path, target_is_directory=True)
    (project / ".env").write_text("needle hidden")
    assert read_tools.read("file.txt") == "needle"
    assert read_tools.list_files() == "file.txt"
    assert read_tools.glob("*") == "file.txt"
    assert read_tools.grep("needle") == "file.txt:1: needle"
    for path in ("../private", str(tmp_path / "private"), "escape/private", "link", ".env"):
        with pytest.raises((OSError, ValueError)):
            read_tools.read(path)


@pytest.mark.asyncio
async def test_restricted_codex_query_is_scoped_to_one_call(tmp_path, monkeypatch):
    """恢复时只传本次白名单，退出后清理临时目录和设置。"""
    source = tmp_path / "catalog.json"
    source.write_text('{"models":[{"slug":"gpt-test","apply_patch_tool_type":"freeform"}]}')
    driver = CodexCLIDriver(resume="native", add_dirs=["/extra"])
    catalog_paths = []
    calls = []

    async def spawn(args, env, opts):
        """记录进程启动时可见的目录和选项。"""
        calls.append(args)
        path = Path(
            json.loads(
                next(a.split("=", 1)[1] for a in args if a.startswith("model_catalog_json="))
            )
        )
        assert path.is_file()
        catalog_paths.append(path)
        if opts.allowed_tools:
            assert "apply_patch_tool_type" not in path.read_text()
        return None, []

    monkeypatch.setattr(driver, "_spawn_codex_proc", spawn)
    for allowed in (["Read", "Glob", "Read"], []):
        async for _ in driver.query(
            "hi",
            cwd=str(tmp_path),
            env={**_QUERY_ENV, "model_catalog_path": str(source)},
            model="gpt-test",
            allowed_tools=allowed,
        ):
            pass
    limited, normal = calls
    assert limited[limited.index("--sandbox") + 1] == "read-only"
    assert 'mcp_servers.project.enabled_tools=["Read", "Glob"]' in limited
    assert "--ignore-user-config" in limited and "--no-subagents" in limited
    assert "--add-dir" not in limited and "resume" in limited
    assert "--ignore-user-config" not in normal and "--add-dir" in normal
    assert not catalog_paths[0].exists() and catalog_paths[1] == source
    assert "apply_patch_tool_type" in source.read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize("prepare", [False, True])
async def test_codex_keeps_allowlist_when_caller_clears_it_during_setup(
    tmp_path, monkeypatch, prepare
):
    """异步准备时清空调用方列表，本次查询仍应只允许 Read。"""
    from workflow_controller.driver import codex_read_tools as read_tools

    allowed = ["Read"]

    def build_catalog(binary, path):
        """在参数校验与进程启动之间模拟调用方复用列表。"""
        allowed.clear()
        return '{"models":[{"slug":"gpt-test"}]}'

    driver = CodexCLIDriver()
    spawn = AsyncMock(return_value=(None, []))
    monkeypatch.setattr(read_tools, "catalog", build_catalog)
    monkeypatch.setattr(driver, "_spawn_codex_proc", spawn)
    query = driver.query
    if prepare:
        monkeypatch.setattr(
            driver, "prepare_execution", AsyncMock(side_effect=lambda *a, **kw: allowed.clear())
        )
        query = driver.prepare_and_query
    async for _ in query(
        "hi", cwd=str(tmp_path), env=_QUERY_ENV, model="gpt-test", allowed_tools=allowed
    ):
        pass

    spawn.assert_awaited_once()
    args = spawn.await_args.args[0]
    assert args[args.index("--sandbox") + 1] == "read-only"
    assert 'mcp_servers.project.enabled_tools=["Read"]' in args


def test_read_and_grep_reject_fifo_before_open(tmp_path, monkeypatch):
    """特殊文件不能以读模式打开，即使随后会检查文件类型。"""
    import os

    from workflow_controller.driver import codex_read_tools as read_tools

    monkeypatch.chdir(tmp_path)
    os.mkfifo("pipe")
    original_open = os.open

    def checked_open(path, flags, *args, **kwargs):
        """允许只取路径描述符，禁止打开管道读取。"""
        if path == "pipe" and not flags & getattr(os, "O_PATH", 0):
            pytest.fail("opened FIFO for reading")
        return original_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", checked_open)
    with pytest.raises(ValueError):
        read_tools.read("pipe")
    assert read_tools.grep("needle") == ""


def test_search_budget_counts_empty_directories(tmp_path, monkeypatch):
    """遍历子目录和空目录也要消耗同一份扫描额度。"""
    from workflow_controller.driver import codex_read_tools as read_tools

    monkeypatch.chdir(tmp_path)
    for i in range(3):
        (tmp_path / str(i) / "empty").mkdir(parents=True)
    monkeypatch.setattr(read_tools, "_ENTRY_LIMIT", 4)
    assert read_tools.glob("*.txt") == "Search truncated"
    assert read_tools.grep("needle") == "Search truncated"
    monkeypatch.setattr(read_tools, "_ENTRY_LIMIT", 2)
    assert read_tools.list_files().splitlines()[-1] == "Search truncated"
