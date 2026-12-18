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

"""Driver factory."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from workflow_controller.driver.protocol import Driver
    from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder
    from workflow_controller.plugin.session_history import HistoryWriter

from workflow_controller.driver.defaults import DEFAULT_WORKER

_config_runtime: str = DEFAULT_WORKER


def set_config_runtime(runtime: str) -> None:
    """Set the default runtime from app config (workflow-controller.yaml)."""
    global _config_runtime
    _config_runtime = runtime


def resolve_runtime(runtime: str | None = None, *, default: str | None = None) -> str:
    """Effective runtime: WORKFLOW_CONTROLLER_DRIVER env var > explicit runtime > default/config.

    create_driver 与 session 侧的 runtime 判定共用此规则，否则
    runtime=None（约定用全局 runtime）时两边的结论会不一致。
    default 供调用方带自己的兜底（如 AuthRotator 的 self._runtime），
    缺省回落全局 config runtime。
    """
    resolved = os.environ.get("WORKFLOW_CONTROLLER_DRIVER", runtime or default or _config_runtime)
    return resolved or DEFAULT_WORKER


def canonical_driver_id(runtime: str) -> str:
    """将已选定的运行时别名转为稳定的工厂键，不读取环境或默认配置。"""
    return "claude_sdk" if runtime == "claude_code" else runtime


def get_provider_env_builder(runtime: str) -> ProviderEnvBuilder:
    """Get the driver's policy for an already resolved runtime without creating a driver."""
    if runtime == "codex_cli":
        from workflow_controller.driver.codex import CodexCLIDriver

        return CodexCLIDriver.provider_env_builder
    if runtime == "opencode":
        from workflow_controller.driver.opencode import OpenCodeDriver

        return OpenCodeDriver.provider_env_builder
    if runtime == "dsh":
        from workflow_controller.driver.dsh import DshDriver

        return DshDriver.provider_env_builder
    from workflow_controller.driver.protocol import Driver

    return Driver.provider_env_builder


def create_history_writer() -> HistoryWriter:
    """归档重建固定选择支持完整历史写入的实现，不受 Worker 运行时覆盖影响。"""
    from workflow_controller.driver.opencode import OpenCodeDriver

    return OpenCodeDriver()


def resolve_driver_id(runtime: str | None, *, driver_id: str | None = None) -> str:
    """启动准备和构造共用同一键，已有绑定优先于运行时覆盖。"""
    return canonical_driver_id(driver_id if driver_id is not None else resolve_runtime(runtime))


def create_driver(
    runtime: str | None = None,
    *,
    driver_id: str | None = None,
    for_provider_probe: bool = False,
    **kwargs: Any,
) -> Driver:
    """Create a Driver instance for the given runtime.

    A bound driver_id selects the implementation directly. For new sessions,
    WORKFLOW_CONTROLLER_DRIVER takes precedence over the requested runtime and defaults.

    ``for_provider_probe`` 将 Claude CLI 查询限制为凭证和模型探测。

    Supported runtimes:
    - claude_sdk / claude_code: Claude Agent SDK (in-process)
    - claude_cli: Claude CLI (subprocess, supports OAuth via CLAUDE_CODE_OAUTH_TOKEN)
    - opencode: opencode CLI (subprocess; GLM / third-party endpoints)
    - codex_cli: OpenAI Codex CLI (subprocess `codex exec --json`)
    - dsh: DeepSeek Harness headless CLI (subprocess, optional runtime binary)
    """
    resolved = resolve_driver_id(runtime, driver_id=driver_id)
    cli_wrapper = kwargs.pop("cli_wrapper", "")
    if cli_wrapper not in ("", "cpx"):
        raise ValueError(f"Unsupported CLI wrapper: {cli_wrapper!r}")
    if resolved == "claude_sdk":
        from workflow_controller.driver.claude import ClaudeSDKDriver

        return ClaudeSDKDriver(**kwargs)
    if resolved == "claude_cli":
        from workflow_controller.driver.claude import ClaudeCLIDriver

        if cli_wrapper == "cpx":
            kwargs["command_prefix"] = ["cpx"]
        return ClaudeCLIDriver(for_provider_probe=for_provider_probe, **kwargs)
    if resolved == "opencode":
        from workflow_controller.driver.opencode import OpenCodeDriver

        if cli_wrapper == "cpx":
            kwargs["command_prefix"] = ["cpx"]
        return OpenCodeDriver(**kwargs)
    if resolved == "codex_cli":
        from workflow_controller.driver.codex import CodexCLIDriver

        if cli_wrapper == "cpx":
            kwargs["command_prefix"] = ["cpx"]
        return CodexCLIDriver(**kwargs)
    if resolved == "dsh":
        if cli_wrapper:
            raise ValueError("dsh does not support cli_wrapper")
        from workflow_controller.driver.dsh import DshDriver

        return DshDriver(**kwargs)
    raise ValueError(
        f"Unknown runtime: {resolved!r}. Supported: claude_sdk, claude_code, claude_cli, "
        "opencode, codex_cli, dsh"
    )
