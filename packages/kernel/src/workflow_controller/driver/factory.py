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

_config_runtime: str = "claude_sdk"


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
    return resolved or "claude_sdk"


def get_provider_env_builder(runtime: str) -> ProviderEnvBuilder:
    """Get the driver's policy for an already resolved runtime without creating a driver."""
    if runtime == "codex_cli":
        from workflow_controller.driver.codex_cli import CodexCLIDriver

        return CodexCLIDriver.provider_env_builder
    if runtime == "opencode":
        from workflow_controller.driver.opencode import OpenCodeDriver

        return OpenCodeDriver.provider_env_builder
    if runtime == "dsh":
        from workflow_controller.driver.dsh import DshDriver

        return DshDriver.provider_env_builder
    from workflow_controller.driver.protocol import Driver

    return Driver.provider_env_builder


def create_driver(
    runtime: str | None = None, *, for_provider_probe: bool = False, **kwargs: Any
) -> Driver:
    """Create a Driver instance for the given runtime.

    Priority: WORKFLOW_CONTROLLER_DRIVER env var > config runtime > default.

    ``for_provider_probe`` 仅对 ``claude_cli`` runtime 生效（provider 探测关闭
    workspace 信任预写），其他 runtime 忽略该标志；与显式 ``pre_trust`` kwarg
    同时传入时按冲突报错，避免静默覆盖调用方的取值。

    Supported runtimes:
    - claude_sdk / claude_code: Claude Agent SDK (in-process)
    - claude_cli: Claude CLI (subprocess, supports OAuth via CLAUDE_CODE_OAUTH_TOKEN)
    - opencode: opencode CLI (subprocess; GLM / third-party endpoints)
    - codex_cli: OpenAI Codex CLI (subprocess `codex exec --json`)
    - dsh: DeepSeek Harness headless CLI (subprocess, optional runtime binary)
    """
    resolved = resolve_runtime(runtime)
    cli_wrapper = kwargs.pop("cli_wrapper", "")
    if cli_wrapper not in ("", "cpx"):
        raise ValueError(f"Unsupported CLI wrapper: {cli_wrapper!r}")
    if for_provider_probe and "pre_trust" in kwargs:
        raise ValueError("for_provider_probe conflicts with an explicit pre_trust kwarg")
    if resolved in ("claude_sdk", "claude_code"):
        from workflow_controller.driver.claude_sdk import ClaudeSDKDriver

        return ClaudeSDKDriver(**kwargs)
    if resolved == "claude_cli":
        from workflow_controller.driver.claude_cli import ClaudeCLIDriver

        if cli_wrapper == "cpx":
            kwargs["command_prefix"] = ["cpx"]
        if for_provider_probe:
            kwargs["pre_trust"] = False
        return ClaudeCLIDriver(**kwargs)
    if resolved == "opencode":
        from workflow_controller.driver.opencode import OpenCodeDriver

        if cli_wrapper == "cpx":
            kwargs["command_prefix"] = ["cpx"]
        return OpenCodeDriver(**kwargs)
    if resolved == "codex_cli":
        from workflow_controller.driver.codex_cli import CodexCLIDriver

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
