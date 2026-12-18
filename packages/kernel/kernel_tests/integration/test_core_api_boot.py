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

"""CoreAPI boot() 对 Web CLI Hook Server 端口覆盖的集成测试。"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from workflow_controller.api.core_api import boot
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.run_coordinator import RunCoordinator
from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.asyncio
async def test_boot_consumes_hook_port_argument(tmp_path: Path, monkeypatch) -> None:
    """boot() 读取调用方传入的 Hook Server 端口。"""
    from workflow_controller.hooks.server import HookServer

    # boot 按启动目录申请实例锁。让并行测试与本机服务各自使用独立目录。
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        SessionRunAffiliationService,
        "recover_at_boot",
        AsyncMock(),
    )
    monkeypatch.setattr(RunCoordinator, "recover_at_boot", AsyncMock())
    monkeypatch.setattr(Orchestrator, "shutdown", AsyncMock())
    config = AppConfig(
        project_dir=str(tmp_path),
        runtime="claude_cli",
        hook_server=HookServerConfig(enabled=True, host="127.0.0.1"),
        reviewer=ReviewerConfig(enabled=False),
    )
    monkeypatch.setattr(HookServer, "start", AsyncMock())

    orchestrator, _api = await boot(
        config,
        tmp_path / "workflow-controller-config.yaml",
        settings_dir=tmp_path,
        hook_port=18999,
    )
    try:
        assert orchestrator.effective_hook_server_port == 18999
        assert orchestrator.hook_server_base_url == "http://127.0.0.1:18999"
        assert not hasattr(config.hook_server, "port")

        settings_file = tmp_path / ".claude" / "settings.json"
        data = json.loads(settings_file.read_text(encoding="utf-8"))
        hook = data["hooks"]["Stop"][0]["hooks"][0]
        assert hook["url"] == "http://127.0.0.1:18999/hooks/stop"
    finally:
        await orchestrator.shutdown()


@pytest.mark.asyncio
async def test_boot_rolls_back_started_resources_when_recovery_fails(
    tmp_path: Path, monkeypatch
) -> None:
    """start() 之后的恢复阶段失败必须回滚已启动资源（实例锁、bus、Hook Server）。"""
    from workflow_controller.hooks.server import HookServer

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(HookServer, "start", AsyncMock())
    shutdown = AsyncMock()
    monkeypatch.setattr(Orchestrator, "shutdown", shutdown)
    monkeypatch.setattr(
        SessionRunAffiliationService,
        "recover_at_boot",
        AsyncMock(side_effect=RuntimeError("db recovery failed")),
    )
    config = AppConfig(
        project_dir=str(tmp_path),
        runtime="claude_cli",
        hook_server=HookServerConfig(enabled=True, host="127.0.0.1"),
        reviewer=ReviewerConfig(enabled=False),
    )

    with pytest.raises(RuntimeError, match="db recovery failed"):
        await boot(
            config,
            tmp_path / "workflow-controller-config.yaml",
            settings_dir=tmp_path,
            hook_port=18999,
        )

    shutdown.assert_awaited_once()
