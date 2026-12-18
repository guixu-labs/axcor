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

"""工作区配置、运行时选择及模型探测的 Driver 边界。"""

import json
import subprocess
from types import SimpleNamespace

import pytest

from workflow_controller.driver import models
from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient, HttpResult
from workflow_controller.driver.opencode.sources import find_opencode_db
from workflow_controller.driver.workspace import list_agent_types
from workflow_controller.plugin.registry import _driver_factories


@pytest.mark.parametrize(
    ("runtime", "root"), [("claude_cli", ".claude"), ("opencode", ".opencode")]
)
def test_graph_uses_selected_driver_to_prepare_agents(tmp_path, monkeypatch, runtime, root):
    """准备命令遵循实际驱动选择，保留已有的本地目录。"""
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", runtime)
    services = _driver_factories(SimpleNamespace(config=SimpleNamespace(runtime="dsh")))
    setup = services["agent_setup_command"]
    target = tmp_path / "agent's files"
    target.mkdir()
    (target / "agent.md").write_text("test")
    cmd = setup(target, "dsh")
    for _ in range(2):
        subprocess.run(["sh", "-c", cmd], cwd=tmp_path, check=True)
    link = tmp_path / root / "agents"
    assert link.is_symlink() and link.resolve() == target
    assert list_agent_types(str(tmp_path), runtime) == ["agent"]
    link.unlink()
    link.mkdir()
    (link / "custom.md").write_text("local")
    subprocess.run(["sh", "-c", cmd], cwd=tmp_path, check=True)
    assert list_agent_types(str(tmp_path), runtime) == ["custom"]
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER")
    assert setup(target, None) is None


def test_bound_history_cannot_fall_back_to_host_db(tmp_path, monkeypatch):
    """恢复已绑定目录时，即使本库缺失也不应误读宿主。"""
    host = tmp_path / "host.db"
    host.touch()
    monkeypatch.setenv("OPENCODE_DB_PATH", str(host))
    private = tmp_path / "private"
    assert find_opencode_db({"XDG_DATA_HOME": str(private)}) == private / "opencode/opencode.db"
    assert find_opencode_db({"WORK_DIR": str(tmp_path)}) == host


async def test_model_catalog_keeps_credentials_inside_driver(tmp_path, monkeypatch):
    """模型清单只暴露展示字段，连接请求沿用供应商自己的地址和凭据。"""
    config = tmp_path / "models.jsonc"
    provider = {
        "options": {"baseURL": "https://example.invalid", "apiKey": "test-secret"},
        "models": {"model": {}},
    }
    config.write_text("// test config\n" + json.dumps({"provider": {"sample": provider}}))
    monkeypatch.setenv("OPENCODE_CONFIG", str(config))

    async def request(self, **kwargs):
        assert kwargs["model"] == "model"
        assert kwargs["env"]["ANTHROPIC_BASE_URL"] == "https://example.invalid"
        assert kwargs["env"]["ANTHROPIC_API_KEY"] == "test-secret"
        return HttpResult("hello", False, "")

    monkeypatch.setattr(AnthropicHttpClient, "request", request)
    catalog, default = models.list_providers()
    assert "test-secret" not in json.dumps(catalog)
    assert default == "sample/model"
    assert (await models.probe_model(default))["response"] == "hello"
