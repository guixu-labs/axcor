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

"""E2E: real opencode CLI with a loopback OpenAI-compatible API."""

from __future__ import annotations

import shutil
import os
from typing import TYPE_CHECKING

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.core.auth_rotator import AuthRotator
from workflow_controller.core.auth_rotator.persistence import (
    AuthProvider,
    AuthProviderType,
    KeyStatus,
)
from workflow_controller.session.session import Session

from ._mock_model_api import MockModelAPI

if TYPE_CHECKING:
    from pathlib import Path

requires_real_opencode = pytest.mark.skipif(
    shutil.which("opencode") is None,
    reason="opencode CLI not found in PATH",
)


def _auth_rotator(tmp_path: Path, base_url: str) -> AuthRotator:
    """Build one unused OpenAI-compatible opencode provider for the mock endpoint."""
    rotator = AuthRotator(
        state_path=tmp_path / "auth_state.json",
        env_path=tmp_path / ".env",
        runtime="opencode",
    )
    getattr(rotator, "_providers").append(
        AuthProvider(
            provider_type=AuthProviderType.API_KEY,
            status=KeyStatus.UNUSED,
            key="test-opencode-key",
            model="mock-gateway/mock-model",
            base_url=base_url,
            runtime="opencode",
            provider_kind="@ai-sdk/openai-compatible",
            provider_kind_url=base_url,
            provider_kind_source="explicit",
        )
    )
    return rotator


def _worker_session(tmp_path: Path) -> Session:
    """Build a single opencode worker bound to the isolated workspace."""
    return Session(
        name="opencode-worker",
        role="worker",
        config=SessionConfig(
            name="opencode-worker",
            runtime="opencode",
            cwd=str(tmp_path),
            model="mock-gateway/mock-model",
            provider_index=0,
        ),
    )


@requires_real_opencode
@pytest.mark.e2e
@pytest.mark.live_llm
async def test_real_opencode_with_mock_api_streams_events(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """opencode runs through Session, provider injection, CLI, API, and events."""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / ".local" / "share"))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / ".config"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / ".cache"))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    wrapper = bin_dir / "opencode"
    wrapper.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$OPENCODE_CONFIG_CONTENT\" > /tmp/opencode-config.json\n"
        f"exec {shutil.which('opencode')} \"$@\" --print-logs --log-level DEBUG\n"
    )
    wrapper.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")

    with MockModelAPI() as mock_api:
        session = _worker_session(tmp_path)
        session.set_auth_rotator(_auth_rotator(tmp_path, mock_api.base_url))
        events = [event async for event in session.query("Reply exactly OK")]

    event_types = [event.event_type.value for event in events]
    assert "error" not in event_types
    assert event_types[0] == "user_message"
    assert event_types[-1] == "iteration_end"
    assert "assistant_message" in event_types
    assert "step_finish" in event_types

    assistant_events = [event for event in events if event.event_type.value == "assistant_message"]
    content = assistant_events[0].data["content"]
    assert content[0]["text"] == "OK"

    step_finish_events = [event for event in events if event.event_type.value == "step_finish"]
    assert step_finish_events[0].data["usage"]["input_tokens"] == 3
    assert step_finish_events[0].data["usage"]["output_tokens"] == 2

    requests = [request for request in mock_api.requests if request.path == "/v1/chat/completions"]
    assert requests
    request = requests[0]
    assert request.path == "/v1/chat/completions"
    assert request.headers["authorization"] == "Bearer test-opencode-key"
    assert request.body["model"] == "mock-model"
    assert {"role": "user", "content": "Reply exactly OK"} in request.body["messages"]
