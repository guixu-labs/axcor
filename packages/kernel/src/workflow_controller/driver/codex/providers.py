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

"""Codex 订阅与 API 认证隔离、限额提示和子进程退出判定。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from workflow_controller.config.settings import SessionConfig
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.driver.providers import ProviderDirectory
    from workflow_controller.session.events import Event


AUTH_CHANGED = "Codex session belongs to a different authentication configuration"


def worker_binding(
    providers: ProviderDirectory | None,
    config: SessionConfig,
    *,
    native_session_id: str | None,
    fresh: bool,
) -> SubscriptionBinding | None:
    """要求明确指定供应商，恢复时沿用原认证目录。"""
    index = config.provider_index
    if index is None:
        raise ValueError("worker runtime codex_cli requires a provider")
    recorded_home = None if fresh else config.subscription_home
    if providers is None:
        if recorded_home:
            raise ValueError("Codex subscription requires an auth rotator")
        return None
    if not 0 <= index < providers.get_provider_count():
        raise ValueError(f"invalid Codex provider index: {index}")
    binding = providers.resolve_provider_binding(index, recorded_home=recorded_home)
    home = str(binding.home) if binding is not None else None
    if not fresh and (native_session_id or recorded_home) and home != recorded_home:
        raise ValueError(AUTH_CHANGED)
    if home and config.cli_wrapper:
        raise ValueError("Codex ChatGPT subscription does not support CLI wrappers")
    return binding


def subscription_limit_error(event: Event, scope: str) -> str:
    """订阅会话优先展示驱动返回的原始限额错误。"""
    raw_error = event.data.get("raw")
    if isinstance(raw_error, str) and raw_error:
        return raw_error
    if scope == "auth_error":
        return "Run codex login for the configured ChatGPT subscription"
    return "ChatGPT subscription usage limit reached"


def subscription_query_status(
    event: Event, error: str, reason: str | None, *, interrupted: bool
) -> tuple[str, str | None]:
    """成功步骤抵消此前错误，主动中断产生的进程退出保留原会话结局。"""
    if event.event_type == EventType.STEP_FINISH and not event.data.get("is_error"):
        return "", None
    if reason == "proc_exit" and error and not interrupted:
        return error, "error"
    return error, reason
