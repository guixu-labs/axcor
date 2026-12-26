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

import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from workflow_controller.core.orchestrator import Orchestrator
    from workflow_controller.session.session import Session

# 裸 pytest 直跑（未安装包）时回退包内 src（向上探测内核包根）
_src_root = next(
    (
        p / "src"
        for p in Path(__file__).resolve().parents
        if (p / "src" / "workflow_controller").is_dir()
    ),
    None,
)
if _src_root is not None and str(_src_root) not in sys.path:
    sys.path.insert(0, str(_src_root))


@pytest.fixture
def orch(tmp_path: Path) -> Orchestrator:
    """Attach an AuthRotator with temporary configuration to the orchestrator."""
    from workflow_controller.config.settings import AppConfig
    from workflow_controller.core.auth_rotator import AuthRotator
    from workflow_controller.core.orchestrator import Orchestrator

    config = AppConfig()
    auth_rotator = AuthRotator(
        state_path=tmp_path / "auth_state.json",
        env_path=tmp_path / ".env",
        runtime=config.runtime,
    )
    return Orchestrator(config=config, auth_rotator=auth_rotator)


@pytest.fixture
def tmp_store(tmp_path: Path):
    from workflow_controller.store.event_store import EventStore

    store = EventStore(tmp_path / "test.db")
    yield store


@pytest.fixture
def mock_session():
    from unittest.mock import AsyncMock

    from workflow_controller.session.session import Session

    session = Session(name="test-worker", role="worker")
    session.query = AsyncMock()
    return session


@pytest.fixture
def failing_subscription_session(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Session:
    """模拟订阅 CLI 报错后退出，让真实驱动解析事件并判断查询结果。"""
    import asyncio
    from unittest.mock import AsyncMock, MagicMock

    from workflow_controller.config.settings import SessionConfig
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.session.session import Session

    binding = SubscriptionBinding(tmp_path / "subscription")
    session = Session(
        config=SessionConfig(
            name="worker",
            cwd=str(tmp_path),
            runtime="codex_cli",
            model="gpt-test",
            codex_subscription_home=str(binding.home),
        )
    )
    proc = MagicMock(returncode=1, wait=AsyncMock(return_value=1))
    proc.stdout.read = AsyncMock(
        side_effect=[b'{"type":"error","message":"subscription unavailable"}\n', b""]
    )
    proc.stderr.read = AsyncMock(return_value=b"")
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "codex_cli")
    monkeypatch.setattr(session, "resolve_query_binding", lambda: binding)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc))
    return session


@pytest.fixture
def mock_evaluator():
    from unittest.mock import AsyncMock

    from workflow_controller.core.evaluator import EvaluationResult

    evaluator = AsyncMock()
    evaluator.evaluate = AsyncMock(
        return_value=EvaluationResult(
            is_complete=False,
            progress=0.5,
            summary="Mock evaluation",
            feedback="Keep going",
        )
    )
    return evaluator
