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

"""ProviderEnvBuilder 的模型与环境准备测试。"""

from __future__ import annotations

from workflow_controller.driver.provider_env_builder import (
    ProviderEnvBuilder,
    ProviderSettings,
)


class _LeakyBuilder(ProviderEnvBuilder):
    """模拟未来 builder 产出白名单外的键。"""

    def apply_provider_settings(
        self, env: dict[str, str], settings: ProviderSettings
    ) -> dict[str, str]:
        env = super().apply_provider_settings(env, settings)
        env["UNLISTED_PROBE_VAR"] = "leak"
        return env


def test_provider_probe_env_is_filtered_to_driver_whitelist() -> None:
    """探测路径与普通查询一致经过白名单过滤：builder 新增白名单外键时不会
    静默漏进探测环境（claude_sdk 的探测环境是整体替换环境）。
    """
    settings = ProviderSettings(key="sk", model="m", base_url="https://example.test/v1")

    model, env = _LeakyBuilder().prepare_model_and_env(
        "m", settings=settings, host_env={}, for_provider_probe=True
    )

    assert model == "m"
    assert env == {
        "ANTHROPIC_API_KEY": "sk",
        "ANTHROPIC_BASE_URL": "https://example.test/v1",
        "ANTHROPIC_AUTH_TOKEN": "sk",
        "ANTHROPIC_MODEL": "m",
    }
    assert "UNLISTED_PROBE_VAR" not in env
