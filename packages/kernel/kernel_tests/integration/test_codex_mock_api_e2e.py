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

"""E2E: 真实 codex 二进制 + mock Responses API.

与 ``test_codex_cli_session_e2e.py``（假 codex 二进制）互补：本测试 spawn
**真实** codex CLI 二进制，仅 mock HTTP Responses API 层。覆盖全链路：

  Session -> AuthRotator -> CodexCLIDriver -> real ``codex exec --json`` -> mock API

mock server 返回罐头 SSE 流模拟 OpenAI Responses API，不调用真实模型推理。

codex 不在 PATH 时跳过；CI 由 ``backend`` job 安装固定版本的 codex 后在全量 pytest 中运行本文件。
"""

from __future__ import annotations

import http.server
import json
import shutil
import sys
import threading
import tomllib
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.auth_rotator import AuthRotator
from workflow_controller.core.auth_rotator.persistence import (
    AuthProvider,
    AuthProviderType,
    KeyStatus,
)
from workflow_controller.core.loop import SingleLoopEngine
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.driver.codex_cli import CodexCLIDriver
from workflow_controller.driver.hooks import CodexHookConfigWriter, DriverHooks
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.hooks.server import HookServer
from workflow_controller.session.session import Session, SessionState

if TYPE_CHECKING:
    from pathlib import Path

requires_real_codex = pytest.mark.skipif(
    shutil.which("codex") is None,
    reason="codex CLI not found in PATH",
)


def _build_canned_sse_stream() -> bytes:
    """构造极简 SSE 流模拟 OpenAI Responses API 一次完整回复."""
    events: list[tuple[str, dict]] = [
        (
            "response.created",
            {
                "type": "response.created",
                "response": {
                    "id": "resp_mock",
                    "status": "in_progress",
                    "model": "gpt-test",
                },
            },
        ),
        (
            "response.output_item.added",
            {
                "type": "response.output_item.added",
                "output_index": 0,
                "item": {
                    "type": "message",
                    "role": "assistant",
                    "status": "in_progress",
                    "content": [],
                },
            },
        ),
        (
            "response.content_part.added",
            {
                "type": "response.content_part.added",
                "item_id": "msg_mock",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": ""},
            },
        ),
        (
            "response.output_text.delta",
            {
                "type": "response.output_text.delta",
                "output_index": 0,
                "content_index": 0,
                "item_id": "msg_mock",
                "delta": "OK",
            },
        ),
        (
            "response.content_part.done",
            {
                "type": "response.content_part.done",
                "item_id": "msg_mock",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "OK"},
            },
        ),
        (
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": {
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": "OK"}],
                },
            },
        ),
        (
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_mock",
                    "status": "completed",
                    "model": "gpt-test",
                    "usage": {
                        "input_tokens": 3,
                        "output_tokens": 2,
                        "total_tokens": 5,
                    },
                },
            },
        ),
    ]
    chunks: list[bytes] = []
    for event_type, data in events:
        chunks.append(f"event: {event_type}\n".encode())
        chunks.append(f"data: {json.dumps(data)}\n\n".encode())
    return b"".join(chunks)


class _MockResponsesHandler(http.server.BaseHTTPRequestHandler):
    """处理 POST /v1/responses, 返回罐头 SSE 流."""

    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:
        if self.path != "/v1/responses":
            self.send_error(404)
            return
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        server = self.server
        if hasattr(server, "_captured_requests"):
            server._captured_requests.append(
                {
                    "path": self.path,
                    "headers": dict(self.headers),
                    "body": body,
                }
            )
        sse_body = _build_canned_sse_stream()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(sse_body)))
        self.end_headers()
        self.wfile.write(sse_body)

    def log_message(self, *_args: object) -> None:
        pass


class _MockServer:
    """mock Responses API HTTP server (临时端口, 上下文管理)."""

    def __init__(self) -> None:
        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockResponsesHandler)
        self._server._captured_requests: list[dict] = []
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}/v1"

    @property
    def captured_requests(self) -> list[dict]:
        return self._server._captured_requests

    def __enter__(self) -> _MockServer:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def _write_model_catalog(path: Path) -> None:
    """写入 codex 可解析的 model catalog JSON."""
    path.write_text(
        json.dumps(
            {
                "models": [
                    {
                        "slug": "gpt-test",
                        "display_name": "gpt-test",
                        "description": "mock model for e2e test",
                        "default_reasoning_level": "high",
                        "supported_reasoning_levels": [],
                        "shell_type": "shell_command",
                        "visibility": "list",
                        "supported_in_api": True,
                        "priority": 0,
                        "base_instructions": "",
                        "supports_reasoning_summaries": False,
                        "default_reasoning_summary": "none",
                        "support_verbosity": False,
                        "apply_patch_tool_type": "freeform",
                        "truncation_policy": {"mode": "bytes", "limit": 10000},
                        "context_window": 1048576,
                        "max_context_window": 1048576,
                        "effective_context_window_percent": 95,
                        "supports_parallel_tool_calls": True,
                        "experimental_supported_tools": [],
                        "input_modalities": ["text"],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _write_codex_config(codex_home: Path) -> str:
    """写入 CODEX_HOME/config.toml 并返回文件内容（用于不变性断言）."""
    codex_home.mkdir(exist_ok=True)
    config_path = codex_home / "config.toml"
    config_text = "[model_providers.workflow_controller]\nrequires_openai_auth = false\n"
    config_path.write_text(config_text, encoding="utf-8")
    return config_text


def _assert_config_preserved(codex_home: Path, original_text: str) -> None:
    """driver 不改写 config.toml：原内容逐字节保留，真实 codex 只允许在末尾追加项目信任条目。"""
    text = (codex_home / "config.toml").read_text(encoding="utf-8")
    assert text.startswith(original_text)
    appended = tomllib.loads(text[len(original_text) :])
    assert set(appended) <= {"projects"}
    assert all(set(entry) == {"trust_level"} for entry in appended.get("projects", {}).values())


def _auth_rotator_with_api_key(tmp_path: Path, base_url: str, model_catalog: Path) -> AuthRotator:
    """带一个未用 API key 条目的 AuthRotator, base_url 指向 mock server."""
    rotator = AuthRotator(
        state_path=tmp_path / "auth_state.json",
        env_path=tmp_path / ".env",
        runtime="codex_cli",
    )
    getattr(rotator, "_providers").append(
        AuthProvider(
            provider_type=AuthProviderType.API_KEY,
            status=KeyStatus.UNUSED,
            key="test-secret-key",
            model="gpt-test",
            base_url=base_url,
            runtime="codex_cli",
            model_catalog_path=str(model_catalog),
        )
    )
    return rotator


def _codex_worker_session(tmp_path: Path, original_home: str) -> Session:
    """单 agent codex_cli worker 会话 (model 留空, 由 rotator 选 key)."""
    return Session(
        name="codex-worker",
        role="worker",
        config=SessionConfig(
            name="codex-worker",
            runtime="codex_cli",
            cwd=str(tmp_path),
            model="",
            provider_index=0,
            env_overrides={"HOME": original_home} if original_home else {},
        ),
    )


def _original_home(request: pytest.FixtureRequest) -> str:
    """pytest_configure 改写 HOME 后, 取回原始 HOME 供 codex bash wrapper 定位 node."""
    original_env = getattr(request.config, "_workflow_controller_original_environment", {})
    return original_env.get("HOME", "")


@requires_real_codex
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_real_codex_with_mock_api_streams_events(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    """真实 codex 二进制 + mock Responses API: 验证全链路事件流."""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)

    model_catalog = tmp_path / "host-models.json"
    _write_model_catalog(model_catalog)
    _write_codex_config(tmp_path / ".codex")
    original_home = _original_home(request)

    with _MockServer() as mock_server:
        rotator = _auth_rotator_with_api_key(tmp_path, mock_server.base_url, model_catalog)
        session = _codex_worker_session(tmp_path, original_home)
        session.set_auth_rotator(rotator)

        events = [event async for event in session.query("Reply OK")]

    event_types = [event.event_type.value for event in events]
    assert event_types == [
        "user_message",
        "iteration_start",
        "assistant_message",
        "step_finish",
        "iteration_end",
    ]

    assistant_events = [e for e in events if e.event_type.value == "assistant_message"]
    assert len(assistant_events) == 1
    content = assistant_events[0].data.get("content", [])
    assert len(content) == 1
    assert content[0]["type"] == "text"
    assert content[0]["text"] == "OK"

    step_finish_events = [e for e in events if e.event_type.value == "step_finish"]
    assert len(step_finish_events) == 1
    usage = step_finish_events[0].data.get("usage", {})
    assert usage.get("input_tokens") == 3
    assert usage.get("output_tokens") == 2

    assert len(mock_server.captured_requests) >= 1
    req = mock_server.captured_requests[0]
    assert req["path"] == "/v1/responses"
    headers = {k.lower(): v for k, v in req["headers"].items()}
    auth_header = headers.get("authorization", "")
    assert "test-secret-key" in auth_header
    req_body = json.loads(req["body"])
    assert req_body.get("model") == "gpt-test"


@requires_real_codex
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_real_codex_mock_api_preserves_codex_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> None:
    """真实 codex 二进制: 验证 CODEX_HOME 隔离与 driver 不改写 config.toml."""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)

    model_catalog = tmp_path / "host-models.json"
    _write_model_catalog(model_catalog)
    config_text = _write_codex_config(tmp_path / ".codex")
    original_home = _original_home(request)

    with _MockServer() as mock_server:
        rotator = _auth_rotator_with_api_key(tmp_path, mock_server.base_url, model_catalog)
        session = _codex_worker_session(tmp_path, original_home)
        session.set_auth_rotator(rotator)

        events = [event async for event in session.query("Reply OK")]

    # 链路真实跑通：codex 确实打了 mock API
    assert len(mock_server.captured_requests) >= 1
    # 事件流无 ERROR、含 step_finish（turn.completed 被正确翻译）
    event_types = [event.event_type.value for event in events]
    assert "error" not in event_types
    assert "step_finish" in event_types
    # CODEX_HOME 真实生效：codex 在 tmp_path/.codex 下留下会话产物
    assert any((tmp_path / ".codex" / "sessions").rglob("rollout-*.jsonl"))
    # config.toml 原有内容保留；末尾的项目信任条目是真实 codex 在可写沙箱下自行追加的
    _assert_config_preserved(tmp_path / ".codex", config_text)


@requires_real_codex
@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize("subscription", [True, False])
@pytest.mark.parametrize("standalone", [True, False])
async def test_codex_rejects_revoked_stop_on_query_and_preparation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, subscription: bool, standalone: bool
) -> None:
    """A replacement driver finds revoked Codex hook trust and cannot reauthorize it."""
    project = (tmp_path / "project.with-dot").resolve()
    home = tmp_path / "subscription" if subscription else project / ".codex"
    binding = SubscriptionBinding(home) if subscription else None
    env = (
        {}
        if subscription
        else {"ANTHROPIC_API_KEY": "mock", "ANTHROPIC_BASE_URL": "http://127.0.0.1:1"}
    )
    bin_dir = tmp_path / "venv" / "bin"
    bin_dir.mkdir(parents=True)
    for alias in ("python", "python3"):
        (bin_dir / alias).symlink_to(sys.executable)
    monkeypatch.setattr(sys, "executable", str(bin_dir / "python3"))
    CodexHookConfigWriter().prepare(project)
    hooks_file = project / ".codex" / "hooks.json"
    original_hooks = hooks_file.read_bytes()
    hooks = DriverHooks(
        session_id="worker",
        runtime_hook_config_valid=lambda: True,
        hook_server_base_url="http://127.0.0.1:18765",
    )
    options = dict(
        cwd=str(project), model="gpt-test", env=env, hooks=hooks, provider_binding=binding
    )
    if standalone:
        direct = CodexCLIDriver()
        execute = AsyncMock(return_value=(None, []))
        monkeypatch.setattr(direct, "_spawn_codex_proc", execute)
        plain_options = {**options, "hooks": DriverHooks(session_id="worker")}
        initial = [event async for event in direct.prepare_and_query("hello", **plain_options)]
        assert all(event.event_type.value != "error" for event in initial)
        execute.assert_awaited_once()
        execute.reset_mock()
        initial = [event async for event in direct.prepare_and_query("hello", **options)]
        assert all(event.event_type.value != "error" for event in initial)
        execute.assert_awaited_once()
    else:
        await CodexCLIDriver().prepare_execution(
            project, env=env, hooks=hooks, provider_binding=binding
        )
    config = home / "config.toml"
    original = config.read_text()
    monkeypatch.setattr(sys, "executable", str(bin_dir / "python"))
    CodexHookConfigWriter().prepare(project)
    await CodexCLIDriver().prepare_execution(
        project, env=env, hooks=hooks, provider_binding=binding
    )
    assert hooks_file.read_bytes() == original_hooks
    assert config.read_text() == original
    stop = next(
        entry["trusted_hash"]
        for key, entry in tomllib.loads(original)["hooks"]["state"].items()
        if ":stop:" in key
    )
    driver = CodexCLIDriver()
    spawn = AsyncMock()
    monkeypatch.setattr(driver, "_spawn_codex_proc", spawn)
    hash_line = f'trusted_hash = "{stop}"'
    for revoked in (
        original.replace(hash_line, f"{hash_line}\nenabled = false"),
        original.replace(hash_line, ""),
    ):
        config.write_text(revoked)
        events = [event async for event in driver.query("hello", **options)]
        assert events[-1].data["reason"] == "error"
        spawn.assert_not_awaited()
        with pytest.raises(ValueError, match="hook trust"):
            await CodexCLIDriver().prepare_execution(
                project, env=env, hooks=hooks, provider_binding=binding
            )
        assert config.read_text() == revoked


@requires_real_codex
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_restored_session_rejects_revoked_codex_hook(tmp_path, monkeypatch):
    """Restore a persisted worker through a new orchestrator after revoking Stop."""
    home = tmp_path / "codex-home"
    monkeypatch.setenv("CODEX_HOME", str(home))
    monkeypatch.setattr(HookServer, "start", AsyncMock())
    monkeypatch.setattr(SingleLoopEngine, "run", AsyncMock())
    rotator = AuthRotator(tmp_path / "auth_state.json", tmp_path / ".env", runtime="codex_cli")
    rotator.set_keys(
        [{"type": "chatgpt_subscription", "runtime": "codex_cli", "model": "gpt-test"}]
    )
    monkeypatch.setattr(rotator, "ensure_provider_capability", AsyncMock())
    config = AppConfig(
        project_dir=str(tmp_path),
        runtime="codex_cli",
        hook_server=HookServerConfig(enabled=True),
        reviewer=ReviewerConfig(enabled=False),
    )
    original = Orchestrator(config, auth_rotator=rotator)
    await original.start()
    try:
        session = await original.start_session_with_config(
            SessionConfig(
                name="worker",
                cwd=str(tmp_path),
                runtime="codex_cli",
                provider_index=0,
            )
        )
        await original.stop_session(session.id)
    finally:
        await original.shutdown()

    settings_path = home / "config.toml"
    settings = settings_path.read_text()
    stop_hash = next(
        entry["trusted_hash"]
        for key, entry in tomllib.loads(settings)["hooks"]["state"].items()
        if ":stop:" in key
    )
    revoked = settings.replace(f'trusted_hash = "{stop_hash}"', "")
    settings_path.write_text(revoked)

    restarted = Orchestrator(config, auth_rotator=rotator)
    await restarted.start()
    try:
        restored = restarted.pool.get(session.id)
        assert restored is not None and restored is not session
        original_state = restored.state
        with pytest.raises(ValueError, match="hook trust"):
            await restarted.resume_session(session.id)
        assert restored.state is original_state
        assert restored.state is not SessionState.RUNNING
        assert settings_path.read_text() == revoked
    finally:
        await restarted.shutdown()


@requires_real_codex
@pytest.mark.e2e
@pytest.mark.asyncio
async def test_codex_read_allowlist_with_local_model(
    tmp_path: Path, request: pytest.FixtureRequest
):
    """让真实 CLI 完成一次 Read，核对模型可见的工具和读取结果。"""
    import os
    import subprocess

    from aiohttp import web
    from aiohttp.test_utils import TestServer

    catalog = tmp_path / "catalog.json"
    _write_model_catalog(catalog)
    (tmp_path / "notice.txt").write_text("verified-project-content")
    requests = []

    async def respond(incoming: web.Request) -> web.Response:
        """首次请求调用 Read，收到工具结果后结束本轮。"""
        requests.append(await incoming.json())
        response = {"id": f"r{len(requests)}", "model": "gpt-test"}
        events = [dict(type="response.created", response={**response, "status": "in_progress"})]
        if len(requests) == 1:
            item = dict(
                type="function_call",
                id="fc_1",
                name="Read",
                namespace="mcp__project",
                call_id="call_1",
                arguments='{"path":"notice.txt"}',
                status="completed",
            )
            events.extend(
                [
                    dict(type="response.output_item.added", item=item, output_index=0),
                    dict(type="response.output_item.done", item=item, output_index=0),
                ]
            )
        events.append(dict(type="response.completed", response={**response, "status": "completed"}))
        body = "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events)
        return web.Response(text=body, content_type="text/event-stream")

    app = web.Application()
    app.router.add_post("/v1/responses", respond)
    async with TestServer(app) as server:
        env = {
            "HOME": _original_home(request) or str(tmp_path),
            "ANTHROPIC_API_KEY": "mock",
            "ANTHROPIC_BASE_URL": str(server.make_url("/v1")),
            "model_catalog_path": str(catalog),
        }
        events = [
            event
            async for event in CodexCLIDriver().query(
                "Read notice.txt",
                cwd=str(tmp_path),
                env=env,
                model="gpt-test",
                allowed_tools=["Read"],
            )
        ]

    errors = [e.data["error"] for e in events if e.event_type.value == "error"]
    if not requests and any("unexpected argument '--no-subagents'" in e for e in errors):
        version = subprocess.check_output(
            ["codex", "--version"], env={**os.environ, "HOME": env["HOME"]}, text=True
        )
        if version.strip() == "codex-cli 0.146.1":
            pytest.skip("Codex 0.146.1 lacks --no-subagents, run with 0.180.0")
    assert not errors
    assert len(requests) == 2
    tools = {tool["name"]: tool for tool in requests[0]["tools"]}
    assert {tool["name"] for tool in tools["mcp__project"]["tools"]} == {"Read"}
    assert tools.keys() <= {
        "list_mcp_resources",
        "list_mcp_resource_templates",
        "read_mcp_resource",
        "message_user",
        "mcp__project",
    }
    assert "verified-project-content" in json.dumps(requests[1]["input"])
    assert events[-1].event_type.value == "iteration_end"
