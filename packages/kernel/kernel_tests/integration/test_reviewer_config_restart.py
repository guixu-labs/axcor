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

"""update_config -> restart_reviewer：配置更新后 reviewer 用新配置重建。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.api.config_api import ConfigAPI
from workflow_controller.config.settings import AppConfig, HookServerConfig, ReviewerConfig
from workflow_controller.core.orchestrator import Orchestrator

if TYPE_CHECKING:
    from pathlib import Path


def _orch(tmp_path: Path) -> Orchestrator:
    """hook server 关闭、reviewer 初始禁用的编排器（未 start）。"""
    cfg = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    return Orchestrator(cfg, default_project_dir=tmp_path)


async def test_restart_reviewer_picks_up_enabled_config(tmp_path: Path) -> None:
    """update_config(enabled=True) -> restart_reviewer -> reviewer 存在且用新配置。"""
    orch = _orch(tmp_path)
    config_path = tmp_path / "workflow-controller-config.yaml"
    api = ConfigAPI(orch, config_path)

    api.update_config({"reviewer": {"enabled": True, "model": "test-model", "timeout_seconds": 30}})
    await orch.restart_reviewer()

    reviewer = orch.reviewer
    assert reviewer is not None
    config = getattr(reviewer, "_config")
    assert config.model == "test-model"
    assert config.timeout_seconds == 30


async def test_restart_reviewer_disables_when_config_disabled(tmp_path: Path) -> None:
    """先启用再 update_config(enabled=False) -> restart_reviewer -> reviewer 为 None。"""
    orch = _orch(tmp_path)
    config_path = tmp_path / "workflow-controller-config.yaml"
    api = ConfigAPI(orch, config_path)

    api.update_config({"reviewer": {"enabled": True, "model": "m1"}})
    await orch.restart_reviewer()
    assert orch.reviewer is not None

    api.update_config({"reviewer": {"enabled": False}})
    await orch.restart_reviewer()
    assert orch.reviewer is None


async def test_restart_reviewer_uses_updated_model(tmp_path: Path) -> None:
    """同 enabled=True 下更新 model -> restart_reviewer -> 新 reviewer 用新 model。"""
    orch = _orch(tmp_path)
    config_path = tmp_path / "workflow-controller-config.yaml"
    api = ConfigAPI(orch, config_path)

    api.update_config({"reviewer": {"enabled": True, "model": "v1"}})
    await orch.restart_reviewer()
    assert getattr(orch.reviewer, "_config").model == "v1"

    api.update_config({"reviewer": {"enabled": True, "model": "v2"}})
    await orch.restart_reviewer()
    assert orch.reviewer is not None
    assert getattr(orch.reviewer, "_config").model == "v2"
