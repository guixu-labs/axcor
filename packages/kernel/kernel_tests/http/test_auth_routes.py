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

"""Auth 路由经 AuthAPI 门面的应答形状断言。"""

from __future__ import annotations

import asyncio
import logging
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from workflow_controller.api.auth_api import AuthAPI, AuthRotatorUnavailableError
from workflow_controller.api.http.routes import auth_routes
from workflow_controller.core.auth_rotator import AuthRotator
from workflow_controller.core.auth_rotator.settings import GlobalSettings
from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient, HttpResult
from workflow_controller.session.session import SessionState


class _RotatorStub:
    """覆盖 auth 路由触达的轮换器方法面。"""

    def __init__(self, provider_count: int = 1) -> None:
        self._provider_count = provider_count
        self.model_catalog_path = None
        self.candidate_args = None
        self.candidate_type = None
        self.saved_keys = None
        self.saved = None

    @staticmethod
    def get_key_status_dict():
        return {
            "mode": "API",
            "reset_at": None,
            "providers": [{"index": 0}],
            "active_provider_index": 0,
        }

    @staticmethod
    def get_api_keys_for_ui():
        return [{"label": "k1"}]

    async def set_keys_validated(self, keys):
        if keys == ["bad"]:
            raise ValueError("invalid key entry")
        self.saved_keys = keys

    @staticmethod
    def activate_provider(index):
        return index == 0

    @staticmethod
    def get_active_provider_index():
        return 0

    def delete_provider(self, index):
        return 0 <= index < self._provider_count

    @staticmethod
    def get_global_settings_dict():
        return {"auto_switch": True}

    @staticmethod
    def find_changed_provider_slots(keys):
        return []

    def get_provider_count(self):
        return self._provider_count

    async def validate_provider(self, index, force):
        return {"success": True, "validated": [index], "force": force}

    async def test_candidate_for_save(self, *args, **kwargs):
        """Delegate to the probe stub used by the route response tests."""
        return await self.validate_candidate(*args, force=True, **kwargs)

    async def validate_candidate(
        self,
        key,
        model,
        base_url,
        runtime,
        *,
        force,
        model_catalog_path=None,
        provider_type=None,
    ):
        self.model_catalog_path = model_catalog_path
        self.candidate_args = (key, model, base_url, runtime, force)
        self.candidate_type = provider_type
        return {"success": True, "runtime": runtime, "provider_kind": None}

    def set_global_settings(self, **kwargs):
        self.saved = kwargs


def _request(rotator, sessions=None) -> SimpleNamespace:
    # 哑桩：路由层只断言应答形状，pool 回写细节由单元层测试负责
    async def persist(session) -> None:
        pass

    pool = SimpleNamespace(list_sessions=lambda: sessions or [], persist=persist)
    api = SimpleNamespace(auth=AuthAPI(SimpleNamespace(auth_rotator=rotator, pool=pool)))
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(api=api)))


def _auth_app(rotator, sessions=()) -> FastAPI:
    """生产装配的 auth 路由挂到真实 FastAPI 应用上，走框架序列化层。"""
    app = FastAPI()
    app.state.api = SimpleNamespace(
        auth=AuthAPI(
            SimpleNamespace(
                auth_rotator=rotator,
                pool=SimpleNamespace(list_sessions=lambda: sessions),
            )
        )
    )
    app.include_router(auth_routes.router, prefix="/api/v1")
    return app


async def test_status_and_keys_passthrough() -> None:
    request = _request(_RotatorStub())
    assert await auth_routes.auth_status(request) == {
        "mode": "API",
        "reset_at": None,
        "providers": [{"index": 0}],
        "active_provider_index": 0,
    }
    assert await auth_routes.auth_get_keys(request) == {"keys": [{"label": "k1"}]}


def test_auth_status_distinguishes_an_unavailable_rotator_from_empty_providers(tmp_path) -> None:
    """Unavailable auth returns 503, while a configured empty rotator returns status."""
    api = AuthAPI(SimpleNamespace(auth_rotator=None))
    with pytest.raises(AuthRotatorUnavailableError, match="auth rotator not available"):
        api.key_status()

    endpoint = "/api/v1/auth/status"
    unavailable = TestClient(_auth_app(None)).get(endpoint)
    assert unavailable.status_code == 503
    assert unavailable.json() == {"detail": "auth rotator not available"}

    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    available = TestClient(_auth_app(rotator)).get(endpoint)
    assert available.status_code == 200
    assert available.json()["providers"] == []


async def test_set_keys_maps_value_error_to_400() -> None:
    request = _request(_RotatorStub())
    assert await auth_routes.auth_set_keys({"keys": ["k"]}, request) == {"ok": True}
    with pytest.raises(HTTPException) as ei:
        await auth_routes.auth_set_keys({"keys": ["bad"]}, request)
    assert ei.value.status_code == 400
    assert ei.value.detail == "invalid key entry"


async def test_delete_key_maps_missing_provider() -> None:
    assert await auth_routes.auth_delete_key(0, _request(_RotatorStub())) == {"ok": True}
    with pytest.raises(HTTPException) as missing:
        await auth_routes.auth_delete_key(1, _request(_RotatorStub()))
    assert missing.value.status_code == 404


async def test_delete_key_returns_conflict_for_running_session() -> None:
    session = SimpleNamespace(
        id="s1",
        state=SessionState.RUNNING,
        config=SimpleNamespace(provider_index=0, reviewer=None),
    )
    with pytest.raises(HTTPException) as conflict:
        await auth_routes.auth_delete_key(0, _request(_RotatorStub(), [session]))
    assert conflict.value.status_code == 409


@pytest.mark.parametrize("state", [SessionState.RUNNING, SessionState.IDLE])
async def test_delete_key_returns_conflict_for_active_session_index_shift(state) -> None:
    """运行中或等待首轮查询的会话都会保护已绑定的索引。"""
    session = SimpleNamespace(
        id="s1",
        state=state,
        loop_status="yes",
        config=SimpleNamespace(provider_index=1, reviewer=None),
    )
    with pytest.raises(HTTPException) as conflict:
        await auth_routes.auth_delete_key(0, _request(_RotatorStub(provider_count=2), [session]))
    assert conflict.value.status_code == 409


async def test_delete_key_allows_running_session_lower_index() -> None:
    """活跃会话引用低于被删索引：不受移位影响，放行。"""
    session = SimpleNamespace(
        id="s1",
        state=SessionState.RUNNING,
        config=SimpleNamespace(provider_index=0, reviewer=None),
    )
    assert await auth_routes.auth_delete_key(
        1, _request(_RotatorStub(provider_count=2), [session])
    ) == {"ok": True}


async def test_delete_key_allows_idle_session_reference() -> None:
    session = SimpleNamespace(
        id="s1",
        state=SessionState.IDLE,
        config=SimpleNamespace(provider_index=0, reviewer=None),
    )
    assert await auth_routes.auth_delete_key(0, _request(_RotatorStub(), [session])) == {"ok": True}


async def test_activate_rejects_invalid_index() -> None:
    request = _request(_RotatorStub())
    assert await auth_routes.auth_activate({"index": -1}, request) == {
        "ok": False,
        "error": "invalid index",
    }
    assert await auth_routes.auth_activate({"index": "x"}, request) == {
        "ok": False,
        "error": "invalid index",
    }
    assert await auth_routes.auth_activate({"index": 0}, request) == {
        "ok": True,
        "active_index": 0,
    }


async def test_test_reports_no_provider_configured() -> None:
    request = _request(_RotatorStub(provider_count=0))
    assert await auth_routes.auth_test(request) == {
        "success": False,
        "error": "No provider configured",
    }


async def test_test_validates_active_provider_with_force() -> None:
    rotator = _RotatorStub()
    assert await auth_routes.auth_test(_request(rotator)) == {
        "success": True,
        "validated": [0],
        "force": True,
    }


async def test_retest_validates_selected_provider_and_rejects_missing_index() -> None:
    request = _request(_RotatorStub(provider_count=2))
    assert await auth_routes.auth_test_provider(1, request) == {
        "success": True,
        "validated": [1],
        "force": True,
    }
    with pytest.raises(HTTPException) as ei:
        await auth_routes.auth_test_provider(2, request)
    assert ei.value.status_code == 404


async def test_test_key_requires_key_and_runtime() -> None:
    request = _request(_RotatorStub())
    result = await auth_routes.auth_test_key(
        auth_routes.AuthTestKeyRequest(model="m", base_url="b", runtime="opencode"),
        request,
    )
    assert result.model_dump(exclude_unset=True) == {"success": False, "error": "Key is required"}
    with pytest.raises(HTTPException) as ei:
        await auth_routes.auth_test_key(
            auth_routes.AuthTestKeyRequest(key="k", model="m", base_url="b", runtime=""),
            request,
        )
    assert ei.value.status_code == 400
    assert ei.value.detail == "runtime is required"


async def test_test_key_delegates_candidate_without_persisting() -> None:
    rotator = _RotatorStub()
    request = _request(rotator)
    result = await auth_routes.auth_test_key(
        auth_routes.AuthTestKeyRequest(
            key=" k ",
            model=" m ",
            base_url=" b ",
            runtime=" opencode ",
            model_catalog_path=" ~/m.json ",
        ),
        request,
    )
    assert result.model_dump(exclude_unset=True) == {
        "success": True,
        "runtime": "opencode",
        "provider_kind": None,
    }
    assert rotator.candidate_args == ("k", "m", "b", "opencode", True)
    assert rotator.candidate_type == "api_key"
    assert rotator.model_catalog_path == "~/m.json"


def test_subscription_can_be_tested_and_saved_over_http_without_a_key() -> None:
    """订阅类型经过真实 HTTP 请求传递到 provider 探测与保存。"""
    rotator = _RotatorStub()
    client = TestClient(_auth_app(rotator))
    subscription = {"type": "chatgpt_subscription", "runtime": "codex_cli", "model": "m"}

    tested = client.post("/api/v1/auth/test-key", json=subscription)
    assert tested.status_code == 200
    assert tested.json()["success"] is True
    assert rotator.candidate_args == ("", "m", "", "codex_cli", True)
    assert rotator.candidate_type == "chatgpt_subscription"
    assert rotator.saved_keys is None

    api_provider = {"type": "api_key", "key": "api-key", "runtime": "claude_sdk"}
    entries = [api_provider, subscription]
    saved = client.post("/api/v1/auth/keys", json={"keys": entries})
    assert saved.status_code == 200
    assert rotator.saved_keys == entries


@pytest.mark.parametrize("token_state", ["valid", "settings_changed", "catalog_changed"])
def test_save_provider_appends_tested_provider_without_probing(
    tmp_path, monkeypatch, token_state
) -> None:
    """The tested configuration can be appended once without running either probe again."""
    calls = {"worker": 0, "reviewer": 0}

    def unavailable_worker(*args, **kwargs):
        """Count Worker probes and simulate an unavailable runtime."""
        calls["worker"] += 1
        raise FileNotFoundError("worker unavailable")

    async def successful_reviewer(*args, **kwargs):
        """Count Reviewer probes and return a successful response."""
        calls["reviewer"] += 1
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr("workflow_controller.driver.factory.create_driver", unavailable_worker)
    monkeypatch.setattr(AnthropicHttpClient, "request", successful_reviewer)
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    rotator.set_keys([{"key": "original", "model": "original-model", "runtime": "claude_sdk"}])
    client = TestClient(_auth_app(rotator))

    draft = {"key": "new", "model": "m", "runtime": "claude_sdk"}
    catalog = tmp_path / "catalog.json"
    if token_state == "catalog_changed":
        catalog.write_text('{"models":[{"slug":"m"}]}')
        draft.update(runtime="codex_cli", model_catalog_path=str(catalog))
    tested = client.post("/api/v1/auth/test-key", json=draft)
    assert tested.status_code == 200
    assert tested.json()["success"] is True
    assert calls == {"worker": 1, "reviewer": 4}
    assert rotator.get_provider_count() == 1

    request = {"save_token": tested.json()["save_token"]}
    endpoint = "/api/v1/auth/save-provider"
    if token_state == "settings_changed":
        rotator.set_global_settings(default_url="https://other.example.test/v1")
    if token_state == "catalog_changed":
        catalog.write_text('{"models":[{"slug":"m","context_window":4096}]}')
    if token_state == "valid":
        clock = Mock(wraps=time)
        clock.monotonic.return_value = time.monotonic() + 3600
        monkeypatch.setattr("workflow_controller.core.auth_rotator.time", clock)
        missing = client.post(endpoint, json={})
        assert missing.status_code == 400
        assert "重新测试" in missing.json()["detail"]
        with monkeypatch.context() as patch:
            patch.setattr(
                GlobalSettings, "save", Mock(side_effect=OSError("settings write failed"))
            )
            with pytest.raises(OSError, match="settings write failed"):
                client.post(endpoint, json=request)
        assert rotator.get_provider_count() == 1
    saved = client.post(endpoint, json=request)
    if token_state != "valid":
        assert saved.status_code == 400
        assert rotator.get_provider_count() == 1
        assert calls == {"worker": 1, "reviewer": 4}
        return
    assert saved.status_code == 200
    assert saved.json() == {"ok": True, "provider_index": 1}
    assert client.post(endpoint, json=request).status_code == 400
    assert calls == {"worker": 1, "reviewer": 4}
    reloaded = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    assert [p.key for p in reloaded.get_providers()] == ["original", "new"]
    assert reloaded.get_provider(1).reviewer_validation.status.value == "valid"


@pytest.mark.parametrize("retest_succeeds", [True, False])
def test_retesting_a_provider_revokes_its_previous_save_token(
    tmp_path, monkeypatch, retest_succeeds
):
    """The same draft can only be saved using the most recent successful test."""
    reviewer = Mock(return_value=HttpResult(text="OK", is_error=False, error=""))

    async def reviewer_probe(*args, **kwargs):
        """Return the configured test outcome without making a model request."""
        return reviewer()

    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    client = TestClient(_auth_app(rotator))
    draft = {"key": "key", "model": "m", "runtime": "claude_sdk"}
    test_endpoint = "/api/v1/auth/test-key"
    save_endpoint = "/api/v1/auth/save-provider"
    first = client.post(test_endpoint, json=draft).json()["save_token"]
    if not retest_succeeds:
        reviewer.return_value = HttpResult(text="", is_error=True, error="HTTP 403")

    latest = client.post(test_endpoint, json=draft).json()

    assert latest["success"] is retest_succeeds
    assert client.post(save_endpoint, json={"save_token": first}).status_code == 400
    if retest_succeeds:
        assert (
            client.post(save_endpoint, json={"save_token": latest["save_token"]}).status_code == 200
        )
    else:
        assert "save_token" not in latest


@pytest.mark.parametrize("older_succeeds", [True, False])
async def test_superseded_provider_test_cannot_replace_latest_result(
    tmp_path, monkeypatch, older_succeeds
):
    """An older probe cannot return an authoritative result after a retest."""
    first_probe_entered = asyncio.Event()
    release_first_probe = asyncio.Event()
    older_reviewer = None

    async def reviewer_probe(*args, **kwargs):
        """Hold the first Reviewer while the second test finishes."""
        nonlocal older_reviewer
        if not first_probe_entered.is_set():
            older_reviewer = asyncio.current_task()
            first_probe_entered.set()
            await release_first_probe.wait()
        if not older_succeeds and asyncio.current_task() is older_reviewer:
            return HttpResult(text="", is_error=True, error="HTTP 403")
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    request = _request(rotator)
    draft = auth_routes.AuthTestKeyRequest(key="key", model="m", runtime="claude_sdk")
    older = asyncio.create_task(auth_routes.auth_test_key(draft, request))
    try:
        await asyncio.wait_for(first_probe_entered.wait(), timeout=5)
        latest = await auth_routes.auth_test_key(draft, request)
    finally:
        release_first_probe.set()

    with pytest.raises(HTTPException) as superseded:
        await older
    assert superseded.value.status_code == 400
    assert latest.save_token
    assert await auth_routes.auth_save_provider(
        auth_routes.AuthSaveProviderRequest(save_token=latest.save_token), request
    ) == {"ok": True, "provider_index": 0}


async def test_cancelled_provider_retest_does_not_restore_previous_token(tmp_path, monkeypatch):
    """Cancelling a retest keeps the old token revoked and allows another test."""
    retest_started = asyncio.Event()
    hold_retest = False

    async def reviewer_probe(*args, **kwargs):
        """Block the retest until the request is cancelled."""
        if hold_retest:
            retest_started.set()
            await asyncio.Future()
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    request = _request(rotator)
    draft = auth_routes.AuthTestKeyRequest(key="key", model="m", runtime="claude_sdk")
    first = await auth_routes.auth_test_key(draft, request)
    assert first.save_token

    hold_retest = True
    retest = asyncio.create_task(auth_routes.auth_test_key(draft, request))
    try:
        await asyncio.wait_for(retest_started.wait(), timeout=5)
    finally:
        retest.cancel()
        with pytest.raises(asyncio.CancelledError):
            await retest

    with pytest.raises(HTTPException) as revoked:
        await auth_routes.auth_save_provider(
            auth_routes.AuthSaveProviderRequest(save_token=first.save_token), request
        )
    assert revoked.value.status_code == 400
    hold_retest = False
    latest = await auth_routes.auth_test_key(draft, request)
    assert latest.save_token
    assert await auth_routes.auth_save_provider(
        auth_routes.AuthSaveProviderRequest(save_token=latest.save_token), request
    ) == {"ok": True, "provider_index": 0}


def test_save_provider_does_not_issue_token_for_invalid_catalog(tmp_path, monkeypatch) -> None:
    """An invalid custom catalog must not mint an unredeemable save token."""

    async def successful_reviewer(*args, **kwargs):
        """Let testing succeed through the Reviewer path."""
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(AnthropicHttpClient, "request", successful_reviewer)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    client = TestClient(_auth_app(rotator))
    draft = {
        "key": "new",
        "model": "m",
        "runtime": "codex_cli",
        "model_catalog_path": str(tmp_path / "missing-catalog.json"),
    }
    tested = client.post("/api/v1/auth/test-key", json=draft)
    assert tested.status_code == 200
    payload = tested.json()
    assert payload["success"] is True
    assert payload["catalog_status"] == "custom_invalid"
    assert "save_token" not in payload
    assert rotator.get_provider_count() == 0


def test_save_provider_rejects_duplicate_after_opencode_protocol_changes(
    tmp_path, monkeypatch, caplog
):
    """Protocol detection results cannot make identical submitted configurations distinct."""
    kinds = iter([None, "@ai-sdk/openai-compatible"])

    async def probe_provider_kind(*args, **kwargs):
        """Simulate a protocol probe recovering after a transient failure."""
        return next(kinds)

    async def reviewer_probe(*args, **kwargs):
        """Allow testing to succeed through the Reviewer path."""
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(AuthRotator, "probe_provider_kind", probe_provider_kind)
    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    client = TestClient(_auth_app(rotator))
    draft = {"key": "key", "model": "m", "base_url": "https://example.test", "runtime": "opencode"}
    endpoint = "/api/v1/auth/save-provider"
    first = client.post("/api/v1/auth/test-key", json=draft).json()["save_token"]
    with caplog.at_level(logging.WARNING, logger="workflow_controller.core.auth_rotator"):
        assert client.post(endpoint, json={"save_token": first}).status_code == 200
    assert "worker validation failed (saved reviewer-only)" in caplog.text
    second = client.post("/api/v1/auth/test-key", json=draft).json()["save_token"]
    assert (
        client.post(endpoint, json={"save_token": second, "custom_name": "other"}).status_code
        == 400
    )
    assert rotator.get_provider_count() == 1


def test_save_provider_rejects_overlong_custom_name(tmp_path, monkeypatch) -> None:
    """The optional display name is bounded before it reaches persisted settings."""

    async def reviewer_probe(*args, **kwargs):
        """Allow testing to succeed through the Reviewer path."""
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    client = TestClient(_auth_app(rotator))
    draft = {"key": "key", "model": "m", "runtime": "claude_sdk"}
    token = client.post("/api/v1/auth/test-key", json=draft).json()["save_token"]
    endpoint = "/api/v1/auth/save-provider"
    overlong = client.post(endpoint, json={"save_token": token, "custom_name": "x" * 129})
    assert overlong.status_code == 422
    assert rotator.get_provider_count() == 0


async def test_bulk_save_cannot_overwrite_a_provider_appended_during_probe(
    tmp_path, monkeypatch
) -> None:
    """An in-flight list replacement fails when a single provider has been appended."""
    entered = asyncio.Event()
    resume = asyncio.Event()

    async def reviewer_probe(*args, model, **kwargs):
        """Pause bulk validation while the single-provider write completes."""
        if model == "bulk":
            entered.set()
            await resume.wait()
        return HttpResult(text="OK", is_error=False, error="")

    monkeypatch.setattr(
        "workflow_controller.driver.factory.create_driver", Mock(side_effect=FileNotFoundError)
    )
    monkeypatch.setattr(AnthropicHttpClient, "request", reviewer_probe)
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    request = _request(rotator)
    probe = await auth_routes.auth_test_key(
        auth_routes.AuthTestKeyRequest(key="single", model="single", runtime="claude_sdk"), request
    )
    assert probe.save_token
    bulk = asyncio.create_task(
        auth_routes.auth_set_keys(
            {"keys": [{"key": "bulk", "model": "bulk", "runtime": "claude_sdk"}]}, request
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        assert await auth_routes.auth_save_provider(
            auth_routes.AuthSaveProviderRequest(save_token=probe.save_token), request
        ) == {"ok": True, "provider_index": 0}
    finally:
        resume.set()
    with pytest.raises(HTTPException) as conflict:
        await bulk
    assert conflict.value.status_code == 409
    assert [p.key for p in rotator.get_providers()] == ["single"]


def test_settings_reject_duplicate_subscription_before_saving(tmp_path) -> None:
    """Keep the current provider configuration when a settings update is invalid."""
    rotator = AuthRotator(
        state_path=tmp_path / "auth_state.json",
        env_path=tmp_path / ".env",
    )
    client = TestClient(_auth_app(rotator))
    subscription = {"type": "chatgpt_subscription", "runtime": "codex_cli", "model": "m"}
    endpoint = "/api/v1/auth/settings"
    assert client.put(endpoint, json={"api_keys": [subscription]}).status_code == 200
    settings_file = tmp_path / "settings.conf"
    before = settings_file.read_text()

    response = client.put(endpoint, json={"api_keys": [subscription, subscription]})

    assert response.status_code == 400
    assert "only one chatgpt_subscription" in response.json()["detail"]
    assert settings_file.read_text() == before
    assert rotator.get_provider_count() == 1


@pytest.mark.parametrize("binding", ["running", "paused_reviewer", "starting"])
def test_settings_reject_reordering_bound_providers(tmp_path, binding) -> None:
    """Starting or active Workers and paused Reviewers protect their slots."""
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    keys = [{"key": "test-first", "model": "m"}, {"key": "test-second", "model": "m"}]
    rotator.set_keys(keys)
    reviewer = binding == "paused_reviewer"
    session = SimpleNamespace(
        id="bound-session",
        state=SessionState.RUNNING if binding == "running" else SessionState.IDLE,
        pause_requested=reviewer,
        loop_status="yes" if binding == "starting" else "no",
        config=SimpleNamespace(
            provider_index=None if reviewer else 0,
            reviewer=SimpleNamespace(provider_index=0) if reviewer else None,
        ),
    )
    client = TestClient(_auth_app(rotator, [session]))
    endpoint = "/api/v1/auth/settings"

    response = client.put(endpoint, json={"api_keys": keys[::-1]})

    assert response.status_code == 409
    assert "bound-session" in response.json()["detail"]
    assert rotator.get_provider(0).key == "test-first"
    assert (
        client.put(endpoint, json={"api_keys": [*keys, {"key": "test-third"}]}).status_code == 200
    )


def test_keys_route_rejects_reordering_bound_providers(tmp_path) -> None:
    """POST /auth/keys 与 PUT /auth/settings 共用槽位 409 保护。"""
    rotator = AuthRotator(state_path=tmp_path / "auth_state.json", env_path=tmp_path / ".env")
    keys = [{"key": "test-first", "model": "m"}, {"key": "test-second", "model": "m"}]
    rotator.set_keys(keys)
    session = SimpleNamespace(
        id="bound-session",
        state=SessionState.RUNNING,
        pause_requested=False,
        loop_status="yes",
        config=SimpleNamespace(provider_index=0, reviewer=None),
    )
    client = TestClient(_auth_app(rotator, [session]))

    response = client.post("/api/v1/auth/keys", json={"keys": keys[::-1]})

    assert response.status_code == 409
    assert "bound-session" in response.json()["detail"]
    assert rotator.get_provider(0).key == "test-first"


async def test_settings_roundtrip() -> None:
    rotator = _RotatorStub()
    request = _request(rotator)
    assert await auth_routes.auth_get_settings(request) == {"auto_switch": True}
    assert await auth_routes.auth_set_settings({"auto_switch": False}, request) == {
        "ok": True,
    }
    assert rotator.saved == {"auto_switch": False}


class _FullPayloadRotatorStub(_RotatorStub):
    """返回与真实 _probe_validations 相同的 payload（可选字段已省略）。"""

    async def validate_candidate(
        self,
        key,
        model,
        base_url,
        runtime,
        *,
        force,
        model_catalog_path=None,
        provider_type=None,
    ):
        return {
            "success": True,
            "runtime": runtime or "claude_sdk",
            "fingerprint": "example-fingerprint",
            "worker": {
                "capability": "worker/claude_sdk",
                "status": "valid",
                "fingerprint": "example-fingerprint",
                "checked_at": "2026-11-18T01:00:00Z",
                "error": "",
                "thinking_mode": "",
                "thinking_modes": [],
            },
            "reviewer": {
                "capability": "reviewer",
                "status": "invalid",
                "fingerprint": "example-fingerprint",
                "checked_at": None,
                "error": "Reviewer probe failed",
                "thinking_mode": "",
                "thinking_modes": [],
            },
            "error": "",
        }


class _SchemaDriftRotatorStub(_RotatorStub):
    """返回偏离响应结构的内部 payload（新增枚举值且缺必填字段）。"""

    async def validate_candidate(
        self,
        key,
        model,
        base_url,
        runtime,
        *,
        force,
        model_catalog_path=None,
        provider_type=None,
    ):
        return {"success": True, "runtime": runtime, "worker": {"status": "unexpected"}}


def test_test_key_http_body_omits_unset_optional_fields() -> None:
    """真实 HTTP 响应经框架序列化：未设置的可选字段省略，能力项显式 null 保留。"""
    response = TestClient(_auth_app(_FullPayloadRotatorStub())).post(
        "/api/v1/auth/test-key",
        json={"key": "k", "model": "m", "base_url": "b", "runtime": "claude_sdk"},
    )
    assert response.status_code == 200
    body = response.json()
    assert "catalog_status" not in body
    assert "model_catalog_name" not in body
    assert "model_catalog_path" not in body
    assert "provider_kind" not in body
    assert body["worker"]["checked_at"] == "2026-11-18T01:00:00Z"
    assert body["reviewer"]["checked_at"] is None


def test_test_key_maps_schema_drift_to_explicit_500() -> None:
    """内部校验结果偏离响应结构时映射为明确 500，而非未处理的异常。"""
    response = TestClient(_auth_app(_SchemaDriftRotatorStub())).post(
        "/api/v1/auth/test-key",
        json={"key": "k", "model": "m", "base_url": "b", "runtime": "claude_sdk"},
    )
    assert response.status_code == 500
    assert "响应结构" in response.json()["detail"]
