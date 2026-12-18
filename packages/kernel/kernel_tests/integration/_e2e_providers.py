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

"""E2E 用的一次性轮换器：把 loopback mock 端点登记为未使用的 API-key 供应商。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.core.auth_rotator import AuthRotator
from workflow_controller.core.auth_rotator.persistence import (
    AuthProvider,
    AuthProviderType,
    KeyStatus,
)

if TYPE_CHECKING:
    from pathlib import Path


def anthropic_rotator(tmp_path: Path, base_url: str) -> AuthRotator:
    """Build one unused Anthropic API-key provider for the mock endpoint."""
    rotator = AuthRotator(
        state_path=tmp_path / "auth_state.json",
        env_path=tmp_path / ".env",
        runtime="claude_cli",
    )
    getattr(rotator, "_providers").append(
        AuthProvider(
            provider_type=AuthProviderType.API_KEY,
            status=KeyStatus.UNUSED,
            key="sk-ant-api03-mock000000000000000000000000000000000000000000",
            model="claude-sonnet-4-5",
            base_url=base_url,
            runtime="claude_cli",
        )
    )
    return rotator


def openai_compatible_rotator(tmp_path: Path, base_url: str) -> AuthRotator:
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
