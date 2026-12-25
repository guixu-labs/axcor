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
    from workflow_controller.driver.protocol import Driver, SubscriptionBinding
    from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder

SUPPORTED_CLI_WRAPPERS = ("", "cpx")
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


def canonical_driver_id(runtime: str) -> str:
    """将已选定的运行时别名转成稳定的工厂键，不读取环境。"""
    return "claude_sdk" if runtime == "claude_code" else runtime


def resolve_driver_id(runtime: str | None, *, driver_id: str | None = None) -> str:
    """恢复沿用已保存的驱动键，只有新选择才读取运行时覆盖。"""
    return canonical_driver_id(driver_id if driver_id is not None else resolve_runtime(runtime))


def get_driver_class(driver_id: str) -> type[Driver]:
    """按已选定的绑定加载驱动类，查询历史时不读取执行环境覆盖。"""
    resolved = canonical_driver_id(driver_id)
    if resolved == "claude_sdk":
        from workflow_controller.driver.claude import ClaudeSDKDriver

        return ClaudeSDKDriver
    if resolved == "claude_cli":
        from workflow_controller.driver.claude import ClaudeCLIDriver

        return ClaudeCLIDriver
    if resolved == "codex_cli":
        from workflow_controller.driver.codex import CodexCLIDriver

        return CodexCLIDriver
    if resolved == "opencode":
        from workflow_controller.driver.opencode import OpenCodeDriver

        return OpenCodeDriver
    if resolved == "dsh":
        from workflow_controller.driver.dsh import DshDriver

        return DshDriver
    raise ValueError(
        f"Unknown runtime: {resolved!r}. Supported: claude_sdk, claude_code, claude_cli, "
        "opencode, codex_cli, dsh"
    )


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


def get_session_policy(driver_id: str) -> type[Driver]:
    """仅读取会话控制规则，未知运行时沿用默认规则，仍由创建驱动时报错。"""
    try:
        return get_driver_class(driver_id)
    except ValueError:
        from workflow_controller.driver.protocol import Driver

        return Driver


def validate_resume(driver_id: str, recorded_home: str | None) -> None:
    """已持久化的 codex_subscription_home 只能由原驱动恢复。"""
    if recorded_home and canonical_driver_id(driver_id) != "codex_cli":
        raise ValueError("Codex subscription session requires the Codex CLI runtime")


def subscription_binding_error(
    binding: SubscriptionBinding | None, recorded_home: str | None
) -> str | None:
    """即使当前供应商已被替换，也按原订阅目录的归属校验身份。"""
    if binding is None and recorded_home is None:
        return None
    from workflow_controller.driver.codex import CodexCLIDriver

    return CodexCLIDriver.subscription_binding_error(binding, recorded_home)


def create_session_driver(
    driver_id: str, *, native_session_id: str | None, cli_wrapper: str, permission_mode: str
) -> Driver:
    """为本轮消息新建驱动，有原生 ID 时接续已绑定的会话。"""
    return create_driver(
        driver_id,
        driver_id=driver_id,
        resume=native_session_id,
        cli_wrapper=cli_wrapper,
        permission_mode=permission_mode,
    )


def create_driver(
    runtime: str | None = None,
    *,
    driver_id: str | None = None,
    for_provider_probe: bool = False,
    **kwargs: Any,
) -> Driver:
    """Create a Driver instance for the given runtime.

    Priority: bound driver_id > WORKFLOW_CONTROLLER_DRIVER > requested runtime > default.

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
    if cli_wrapper not in SUPPORTED_CLI_WRAPPERS:
        raise ValueError(f"Unsupported CLI wrapper: {cli_wrapper!r}")
    if resolved == "dsh" and cli_wrapper:
        raise ValueError("dsh does not support cli_wrapper")
    if cli_wrapper == "cpx" and resolved in {"claude_cli", "codex_cli", "opencode"}:
        kwargs["command_prefix"] = ["cpx"]
    if resolved == "claude_cli":
        kwargs["for_provider_probe"] = for_provider_probe
    return get_driver_class(resolved)(**kwargs)
