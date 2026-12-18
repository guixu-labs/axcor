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

"""驱动选择供应商、校验认证绑定并解释查询中的错误。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from workflow_controller.config.settings import SessionConfig
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.session.events import Event


class ProviderDirectory(Protocol):
    """准备与执行阶段所需的只读供应商查询。"""

    def get_provider_count(self) -> int:
        """返回已配置的供应商数量。"""
        ...

    def get_default_provider_index(self, runtime: str) -> int | None:
        """按运行时选取默认供应商。"""
        ...

    def resolve_provider_binding(
        self, provider_index: int | None, *, recorded_home: str | None = None
    ) -> SubscriptionBinding | None:
        """读取指定供应商的本地订阅绑定。"""
        ...


def default_worker_index(runtime: str, providers: ProviderDirectory | None) -> int | None:
    """仅允许自动选源的运行时继承默认供应商。"""
    if providers is None or runtime == "codex_cli":
        return None
    return providers.get_default_provider_index(runtime)


def check_session_binding(runtime: str, config: SessionConfig, *, fresh: bool) -> None:
    """已绑定订阅的原生会话不得切换到不支持该订阅的驱动。"""
    if not fresh and config.subscription_home and runtime != "codex_cli":
        raise ValueError("Codex subscription session requires the Codex CLI runtime")


def activation_binding(
    runtime: str,
    providers: ProviderDirectory | None,
    config: SessionConfig,
    *,
    native_session_id: str | None,
    fresh: bool,
) -> SubscriptionBinding | None:
    """验证启动或恢复时的供应商选择并返回本次准备所用的绑定。"""
    if runtime == "codex_cli":
        from workflow_controller.driver.codex.providers import worker_binding

        return worker_binding(providers, config, native_session_id=native_session_id, fresh=fresh)
    if providers is not None and config.provider_index is None and providers.get_provider_count():
        raise ValueError(f"no provider matches worker runtime {runtime}")
    return None


def _recorded_binding(
    providers: ProviderDirectory | None, config: SessionConfig
) -> tuple[SubscriptionBinding | None, str | None]:
    """查询当前认证身份，附带和已登记身份不一致时的错误。"""
    binding = None
    if providers is not None and config.provider_index is not None:
        binding = providers.resolve_provider_binding(
            config.provider_index, recorded_home=config.subscription_home
        )
    if (str(binding.home) if binding is not None else None) != config.subscription_home:
        from workflow_controller.driver.codex.providers import AUTH_CHANGED

        return None, AUTH_CHANGED
    return binding, None


def query_binding(
    providers: ProviderDirectory | None, config: SessionConfig
) -> SubscriptionBinding | None:
    """每轮复查所选供应商的认证身份，避免 API 与订阅在续跑间相互切换。"""
    binding, error = _recorded_binding(providers, config)
    if error:
        raise ValueError(error)
    return binding


def limit_policy(
    providers: ProviderDirectory, config: SessionConfig, event: Event, scope: str
) -> tuple[bool, str]:
    """返回当前绑定能否轮换，以及找不到替代供应商时的失败说明。"""
    binding, error = _recorded_binding(providers, config)
    if error:
        return False, error
    if binding is None:
        return True, "No available provider after rate limit"
    from workflow_controller.driver.codex.providers import subscription_limit_error

    can_rotate = binding == providers.resolve_provider_binding(config.provider_index)
    return can_rotate, subscription_limit_error(event, scope)


def replacement_model(
    runtime: str, config: SessionConfig, provider_index: int, provider_model: str | None
) -> str | None:
    """返回应写回会话的新模型，None 表示沿用原值，空串表示清除继承值。"""
    changed = config.provider_index != provider_index
    if not changed and config.model_pinned:
        return None
    if provider_model:
        return provider_model if changed or provider_model != config.model else None
    if runtime == "codex_cli" and not config.model_pinned and (changed or config.model):
        return ""
    return None


def query_status(
    event: Event, previous_error: str, *, subscription_home: str | None, interrupted: bool
) -> tuple[str, str | None]:
    """从事件提取仍有效的错误，以及本轮应当报告的失败原因。"""
    error = previous_error
    if event.event_type == EventType.ERROR:
        error = str(event.data.get("error", ""))
    reason = event.data.get("reason") if event.event_type == EventType.ITERATION_END else None
    if subscription_home:
        from workflow_controller.driver.codex.providers import subscription_query_status

        error, reason = subscription_query_status(event, error, reason, interrupted=interrupted)
    return error, reason if reason in ("error", "gate_failed") else None
