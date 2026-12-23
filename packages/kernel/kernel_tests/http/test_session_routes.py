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

"""Session 路由的行为断言（cancel-handoff 改判补发、启动参数映射、409 映射与探针）。"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from httpx import ASGITransport, AsyncClient

import workflow_controller.api.session_api as session_api_module
from workflow_controller.api.event_api import EventAPI
from workflow_controller.api.http.routes import sessions_routes
from workflow_controller.api.http.routes.sessions_routes import cancel_handoff_session
from workflow_controller.api.session_api import SessionAPI, WorkflowSessionOperationError
from workflow_controller.config.settings import AppConfig, SessionConfig
from workflow_controller.driver.claude.transcript import claude_project_key
from workflow_controller.session.manager import SessionPool
from workflow_controller.session.session import SessionState
from workflow_controller.store.event_router import EventStoreRouter


async def _transcript_response(orch, session_id):
    """通过真实 HTTP 路由和 SessionAPI 查询转录。"""
    app = FastAPI()
    app.state.api = SimpleNamespace(session=SessionAPI(orch))
    app.include_router(sessions_routes.router, prefix="/api/v1")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(f"/api/v1/sessions/{session_id}/transcript-source")
    assert response.status_code == 200
    return response.json()


@pytest.mark.parametrize(
    ("runtime", "kind"),
    [
        ("claude_cli", "claude-jsonl"),
        ("codex_cli", "codex-jsonl"),
        ("opencode", "opencode-db"),
    ],
)
async def test_transcript_source_returns_native_file(tmp_path, runtime, kind):
    """三种原生转录使用会话配置定位，并返回原生 ID。"""
    native_id = "native-id"
    cwd = str(tmp_path)
    config = SessionConfig(name="lookup", cwd=cwd, runtime=runtime)
    content = ""
    if runtime == "claude_cli":
        config.env_overrides = {"CLAUDE_CONFIG_DIR": str(tmp_path / "claude")}
        path = tmp_path / "claude" / "projects" / claude_project_key(cwd) / f"{native_id}.jsonl"
    elif runtime == "codex_cli":
        config.codex_subscription_home = str(tmp_path / "subscription")
        path = tmp_path / "subscription" / "sessions" / f"rollout-{native_id}.jsonl"
        content = '{"type":"session_meta","payload":{"id":"native-id"}}\n'
    else:
        path = tmp_path / "opencode.db"
        config.env_overrides = {"OPENCODE_DB_PATH": str(path)}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    pool = SessionPool()
    router = EventStoreRouter(tmp_path)
    pool.set_event_router(router)
    session = await pool.create(config)
    session.native_session_id = native_id
    orch = SimpleNamespace(pool=pool, event_router=router, config=AppConfig())
    expected = {"ok": True, "source": kind, "sessionId": native_id, "filePath": str(path)}

    assert await _transcript_response(orch, session.id) == expected
    if runtime == "codex_cli":
        session.state = SessionState.COMPLETED
        assert await pool.persist(session)
        restarted = SimpleNamespace(
            pool=SessionPool(), event_router=EventStoreRouter(tmp_path), config=AppConfig()
        )
        assert await _transcript_response(restarted, session.id) == expected
        assert restarted.pool.get(session.id) is None
        assert restarted.event_router.get_session_sync(session.id)["state"] == "completed"
    if runtime == "claude_cli":
        path.unlink()
        assert await _transcript_response(orch, session.id) == {
            "ok": False,
            "error": "Transcript file not found for session native-id",
        }


async def test_cpx_capture_takes_precedence_and_reports_missing_capture(tmp_path):
    """Codex cpx 用捕获格式导入，缺失时即使有原生 rollout 也返回业务错误。"""
    native_id = "cpx-native-id"
    capture = tmp_path / "proxy" / f"cpx-{native_id}.jsonl.gz"
    capture.parent.mkdir()
    capture.touch()
    rollout = tmp_path / ".codex" / "sessions" / f"rollout-{native_id}.jsonl"
    rollout.parent.mkdir(parents=True)
    rollout.write_text(
        '{"type":"session_meta","payload":{"id":"cpx-native-id"}}\n', encoding="utf-8"
    )
    pool = SessionPool()
    pool.set_event_router(EventStoreRouter(tmp_path))
    session = await pool.create(
        SessionConfig(
            name="wrapped",
            cwd=str(tmp_path),
            runtime="codex_cli",
            cli_wrapper="cpx",
            env_overrides={"CANNBOT_PROXY_DIR": "proxy", "HOME": str(tmp_path)},
        )
    )
    session.native_session_id = native_id
    assert await pool.persist(session)
    orch = SimpleNamespace(
        pool=SessionPool(), event_router=EventStoreRouter(tmp_path), config=AppConfig()
    )

    assert await _transcript_response(orch, session.id) == {
        "ok": True,
        "source": "claude-jsonl",
        "sessionId": native_id,
        "filePath": str(capture),
    }
    capture.unlink()
    assert await _transcript_response(orch, session.id) == {
        "ok": False,
        "error": "cpx capture file not found for session cpx-native-id",
    }
    assert session.config.runtime == "codex_cli"


def test_transcript_source_reports_corrupt_stored_config():
    """池外会话存储的 env_overrides 非 dict 时返回业务失败而非 HTTP 500。"""
    row = {
        "native_session_id": "dirty-id",
        "name": "dirty",
        "config_json": json.dumps({"runtime": "claude_cli", "cwd": "/work", "env_overrides": 42}),
    }
    orch = SimpleNamespace(
        pool=SimpleNamespace(get=lambda _sid: None),
        event_router=SimpleNamespace(get_session_sync=lambda _sid: row),
        config=AppConfig(),
    )

    assert SessionAPI(orch).locate_transcript_source("ses-dirty") == {
        "ok": False,
        "error": "Invalid stored env_overrides",
    }


class _HandoffSession:
    """最小 session 桩：仅覆盖 cancel-handoff 路径触达的字段与 emit_outcome。"""

    def __init__(self) -> None:
        self.id = "s1"
        self.role = "handoff_agent"
        self.result: str | None = None
        self.loop_status = "yes"
        self.stop_reason: str | None = None
        self.emitted: list[tuple[str, str | None]] = []
        self.order: list[str] = []

    async def emit_outcome(self, kind: str) -> None:
        self.order.append("emit")
        self.emitted.append((kind, self.stop_reason))


def _request_with(orch) -> SimpleNamespace:
    # 真实 SessionAPI：补发经 api 面走，词表映射保持被测
    api = SimpleNamespace(session=SessionAPI(orch))
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(api=api)))


async def test_cancel_handoff_rewrites_outcome_to_failed() -> None:
    session = _HandoffSession()
    order = session.order
    pool = SimpleNamespace(
        get=lambda _sid: session,
        stop=AsyncMock(side_effect=lambda _sid: order.append("stop")),
        persist=AsyncMock(side_effect=lambda _s: order.append("persist")),
    )
    orch = SimpleNamespace(
        pool=pool,
        deactivate_session=AsyncMock(side_effect=lambda _s, **_kw: order.append("deactivate")),
    )

    resp = await cancel_handoff_session("s1", _request_with(orch))

    assert resp == {"ok": True}
    # 停用 → 停止 → 持久化 session → 补发结局：pool.stop 已发 stopped（user_pause），
    # 改判 failed/user_cancel 是新的阶段事实，须在 session 持久化后补发
    assert order == ["deactivate", "stop", "persist", "emit"]
    assert session.emitted == [("failed", "user_cancel")]
    assert session.result == "fail"
    assert session.loop_status == "no"
    assert session.stop_reason == "user_cancel"


async def test_cancel_handoff_rejects_missing_or_non_handoff_session() -> None:
    missing = SimpleNamespace(pool=SimpleNamespace(get=lambda _sid: None))
    assert await cancel_handoff_session("s1", _request_with(missing)) == {
        "ok": False,
        "error": "Session not found",
    }

    plain = _HandoffSession()
    plain.role = "worker"
    orch = SimpleNamespace(pool=SimpleNamespace(get=lambda _sid: plain))
    assert await cancel_handoff_session("s1", _request_with(orch)) == {
        "ok": False,
        "error": "Not a handoff session",
    }


async def test_start_session_null_cli_wrapper_falls_back_to_project_default() -> None:
    """验证 null wrapper 回退项目默认。"""
    session = AsyncMock()
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    await sessions_routes.start_session(
        {"project_dir": "/proj", "prompt": "task", "cli_wrapper": None},
        request,
    )

    assert session.start.await_args.kwargs["cli_wrapper"] is None


async def test_start_session_legacy_thinking_false_maps_to_disabled() -> None:
    session = AsyncMock()
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    await sessions_routes.start_session(
        {"project_dir": "/proj", "reviewer_thinking_enabled": False},
        request,
    )

    reviewer = session.start.await_args.kwargs["reviewer"]
    assert reviewer.thinking_mode == "disabled"


async def test_start_session_passes_reviewer_max_tokens() -> None:
    """验证 reviewer_max_tokens 经路由透传到覆盖项。"""
    session = AsyncMock()
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    await sessions_routes.start_session(
        {"project_dir": "/proj", "reviewer_max_tokens": 8192},
        request,
    )
    assert session.start.await_args.kwargs["reviewer"].max_tokens == 8192


async def test_set_session_reviewer_task_goal_returns_stored_value() -> None:
    """reviewer-task-goal 路由转调 SessionAPI，并回显保存后的值。"""
    session = SimpleNamespace(set_session_reviewer_task_goal=AsyncMock(return_value="新目标"))
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    resp = await sessions_routes.set_session_reviewer_task_goal(
        "s1", {"task_goal": "  新目标 "}, request
    )

    assert resp == {"ok": True, "task_goal": "新目标"}
    session.set_session_reviewer_task_goal.assert_awaited_once_with("s1", "  新目标 ")


async def test_set_session_reviewer_task_goal_rejects_missing_or_non_string_goal() -> None:
    """task_goal 缺失或不是字符串时路由层直接返回 400，不触达 SessionAPI。"""
    session = SimpleNamespace(set_session_reviewer_task_goal=AsyncMock(return_value="新目标"))
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    for body in ({}, {"task_goal": None}, {"task_goal": 3}):
        with pytest.raises(HTTPException) as exc_info:
            await sessions_routes.set_session_reviewer_task_goal("s1", body, request)
        assert exc_info.value.status_code == 400

    session.set_session_reviewer_task_goal.assert_not_awaited()


_SESSION_ROUTES = (
    (sessions_routes.stop_session, "stop"),
    (sessions_routes.pause_session, "pause"),
    (sessions_routes.play_session, "play"),
    (sessions_routes.resume_session, "resume"),
    (sessions_routes.restart_session, "restart"),
    (sessions_routes.inject_prompt, "inject_prompt"),
    (sessions_routes.send_message, "send_message"),
)


async def _call_session_route(route_fn, method: str) -> None:
    exc = WorkflowSessionOperationError("s1", "r9")
    session = SimpleNamespace(**{meth: AsyncMock(side_effect=exc) for _, meth in _SESSION_ROUTES})
    state = SimpleNamespace(api=SimpleNamespace(session=session))
    request = SimpleNamespace(app=SimpleNamespace(state=state))
    if method in ("inject_prompt", "send_message"):
        await route_fn("s1", {"text": "hi"}, request)
    else:
        await route_fn("s1", request)


@pytest.mark.parametrize("route_fn,method", _SESSION_ROUTES)
async def test_workflow_session_rejection_maps_409(route_fn, method) -> None:
    with pytest.raises(HTTPException) as ei:
        await _call_session_route(route_fn, method)

    assert ei.value.status_code == 409
    assert "/api/v1/runs/r9/sessions/s1" in ei.value.detail


@pytest.mark.parametrize("action", ["play", "resume"])
async def test_subscription_hook_trust_error_maps_400(action) -> None:
    hook_error = "Could not verify Codex project hook trust"
    session = SimpleNamespace(**{action: AsyncMock(side_effect=ValueError(hook_error))})
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(session=session))),
    )

    with pytest.raises(HTTPException) as exc:
        await getattr(sessions_routes, f"{action}_session")("s1", request)

    assert exc.value.status_code == 400
    assert exc.value.detail == hook_error


async def test_send_restores_evicted_session_before_inject_and_resume() -> None:
    """A restored idle session receives the message before its query resumes."""

    @asynccontextmanager
    async def guard():
        yield

    session = SimpleNamespace(
        state=SimpleNamespace(value="idle"),
        is_query_active=False,
        manual_prompt_guard=guard,
    )
    current = [None]
    steps: list[str] = []

    def restore(_sid: str):
        steps.append("restore")
        current[0] = session
        return session

    async def inject(_sid: str, _text: str):
        assert current[0] is session
        steps.append("inject")

    async def resume(_sid: str):
        assert current[0] is session
        steps.append("resume")

    orch = SimpleNamespace(
        affiliation=SimpleNamespace(resolve=lambda _sid: None),
        pool=SimpleNamespace(get=lambda _sid: current[0]),
        restore_session_from_store=restore,
        has_running_runtime=lambda _sid: False,
        inject_prompt=inject,
        resume_session=resume,
    )
    assert await SessionAPI(orch).send_message("s1", "hello") is True
    assert steps == ["restore", "inject", "resume"]


# ── 探针（providers / test-model / chain）────────────────────────────────


async def test_providers_prefers_configured_model(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        session_api_module,
        "list_opencode_providers",
        lambda: ([{"provider": "p", "models": ["m"]}], "p/default"),
    )
    orch = SimpleNamespace(config=SimpleNamespace(model="p/custom"))
    assert await sessions_routes.session_providers(_request_with(orch)) == {
        "providers": [{"provider": "p", "models": ["m"]}],
        "current_model": "p/custom",
    }


async def test_providers_falls_back_to_first_default_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        session_api_module,
        "list_opencode_providers",
        lambda: ([{"provider": "p", "models": ["m"]}], "p/default"),
    )
    orch = SimpleNamespace(config=SimpleNamespace(model=""))
    resp = await sessions_routes.session_providers(_request_with(orch))
    assert resp["current_model"] == "p/default"


async def test_test_model_rejects_invalid_model_format() -> None:
    request = _request_with(SimpleNamespace())
    resp = await sessions_routes.session_test_model({"model": "no-slash"}, request)
    assert resp == {"success": False, "error": "Invalid model format, use provider/model"}


async def test_chain_returns_payload_and_folds_errors() -> None:
    store = SimpleNamespace(
        get_handoff_chain=AsyncMock(return_value={"predecessors": ["a"], "successors": []})
    )
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(event=EventAPI(store))))
    )

    assert await sessions_routes.get_session_chain("s1", request) == {
        "predecessors": ["a"],
        "successors": [],
    }

    store.get_handoff_chain = AsyncMock(side_effect=RuntimeError("db busy"))
    assert await sessions_routes.get_session_chain("s1", request) == {
        "error": "RuntimeError: db busy",
    }
