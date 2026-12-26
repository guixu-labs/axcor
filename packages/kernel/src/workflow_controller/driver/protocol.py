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

"""Driver protocol — abstract interface for AI agent runtimes."""

from __future__ import annotations

import os
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Protocol

from workflow_controller.driver.provider_env_builder import DEFAULT_PROVIDER_ENV_BUILDER
from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from workflow_controller.driver.hooks import DriverHooks, HookTarget
    from workflow_controller.driver.provider_env_builder import ProviderSettings
    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext
    from workflow_controller.session.events import Event


type InterruptReason = Literal["pause", "stop", "auth_switch", "registration_failed"]


# 只读评估/探测禁用的工具基表：驱动默认评估查询与 auth 探测共用。
READ_ONLY_BASE_DISALLOWED_TOOLS = [
    "Bash",
    "Write",
    "Edit",
    "Skill",
    "Task",
    "TodoWrite",
    "AskUserQuestion",
    "WebFetch",
    "WebSearch",
    "NotebookEdit",
    "Glob",
    "Grep",
]


@dataclass(frozen=True)
class SubscriptionBinding:
    """Bind a driver query to the local subscription directory."""

    home: Path


class ProviderBindings(Protocol):
    """驱动校验会话身份需要的只读供应商接口。"""

    def get_provider_count(self) -> int:
        """返回可选的供应商数量。"""
        ...

    def resolve_provider_binding(
        self, provider_index: int | None, *, recorded_home: str | None = None
    ) -> SubscriptionBinding | None:
        """按已记录的身份查询供应商绑定。"""
        ...


class Driver(ABC):
    """Abstract driver for running an AI coding agent."""

    #: 反馈评估的默认模型；基类保持运行时中立（空串交各驱动自决），
    #: Claude 驱动覆写为各自默认模型，opencode 走其配置默认。
    evaluation_default_model: str = ""
    provider_env_builder = DEFAULT_PROVIDER_ENV_BUILDER
    requires_explicit_provider = False
    clear_model_if_provider_omits_it = False

    #: Stop 判 block 时 worker 是否在当前这一轮内继续。丢弃 Stop 返回值的运行时保持 False，
    #: reviewer 的反馈改由下一轮 prompt 送达。
    continues_turn_on_stop_block: bool = False

    _supports_subscription_binding = False

    @classmethod
    def read_session(cls, ctx: TranscriptContext) -> list[RawInteraction]:
        """离线读取单个原生会话；未实现读取的驱动（如 DSH）显式报错。"""
        raise NotImplementedError(f"{cls.__name__} does not support reading sessions")

    def __init__(self, *, permission_mode: str = "bypassPermissions") -> None:
        self._permission_mode = permission_mode
        self._prepared_execution: (
            tuple[Path | None, SubscriptionBinding | None, dict[str, str], str | None, bool] | None
        ) = None

    @property
    @abstractmethod
    def is_running(self) -> bool:
        """True while agent is active."""
        ...

    @classmethod
    def limit_error(
        cls, event: Event, scope: str, provider_binding: SubscriptionBinding | None
    ) -> str:
        """供应商无法轮换时返回会话的失败原因。"""
        return "No available provider after rate limit"

    @classmethod
    def session_binding(
        cls,
        providers: ProviderBindings | None,
        provider_index: int | None,
        *,
        recorded_home: str | None,
        resuming: bool,
        cli_wrapper: str,
    ) -> SubscriptionBinding | None:
        """在启动和恢复前检查供应商，默认不需要额外的认证绑定。"""
        return None

    def prepare_model_and_env(
        self,
        requested_model: str,
        *,
        settings: ProviderSettings | None,
        host_env: dict[str, str],
        env_overrides: dict[str, str] | None = None,
        for_provider_probe: bool = False,
    ) -> tuple[str, dict[str, str]]:
        """Prepare this driver's model and provider environment for one query."""
        return self.provider_env_builder.prepare_model_and_env(
            requested_model,
            settings=settings,
            host_env=host_env,
            env_overrides=env_overrides,
            for_provider_probe=for_provider_probe,
        )

    @abstractmethod
    def query(
        self,
        prompt: str,
        *,
        iteration: int = 1,
        session_id: str = "",
        model: str = "",
        cwd: str | None = None,
        max_turns: int | None = None,
        allowed_tools: list[str] | None = None,
        disallowed_tools: list[str] | None = None,
        permission_mode: str = "",
        env: dict[str, str] | None = None,
        provider_binding: SubscriptionBinding | None = None,
        hooks: DriverHooks | None = None,
        system_prompt: str = "",
        agent_name: str = "",
    ) -> AsyncIterator[Event]:
        """Run the agent and stream Event objects.

        Each query must end with ``ITERATION_END`` on normal, error, and stop
        paths so consumers can use it as the query boundary.

        ``hooks`` supplies runtime callbacks and managed hook validation, including
        the HTTP hook configuration required by CLI runtimes.
        Drivers must reject a subscription binding unless they support it.
        """
        ...

    async def prepare_and_query(
        self,
        prompt: str,
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        provider_binding: SubscriptionBinding | None = None,
        hooks: DriverHooks | None = None,
        iteration: int = 1,
        session_id: str = "",
        model: str = "",
        max_turns: int | None = None,
        allowed_tools: list[str] | None = None,
        disallowed_tools: list[str] | None = None,
        permission_mode: str = "",
        system_prompt: str = "",
        agent_name: str = "",
    ) -> AsyncIterator[Event]:
        """Prepare this execution context once, then use the ordinary query path."""
        from workflow_controller.session.events import Event, EventType

        project = Path(cwd).expanduser().resolve() if cwd else None
        preparation_env = env or {}
        scope = (
            project,
            provider_binding,
            os.environ | preparation_env,
            hooks.hook_server_base_url if hooks else None,
            hooks is not None and hooks.runtime_hook_config_valid is not None,
        )
        if scope != self._prepared_execution:
            try:
                await self.prepare_execution(
                    project, provider_binding=provider_binding, env=preparation_env, hooks=hooks
                )
            except ValueError as exc:
                yield Event.create(
                    session_id=session_id,
                    iteration=iteration,
                    event_type=EventType.ERROR,
                    data={"error": str(exc)},
                )
                yield Event.create(
                    session_id=session_id,
                    iteration=iteration,
                    event_type=EventType.ITERATION_END,
                    data={"reason": "error"},
                )
                return
            self._prepared_execution = scope
        async for event in self.query(
            prompt,
            iteration=iteration,
            session_id=session_id,
            model=model,
            cwd=cwd,
            max_turns=max_turns,
            allowed_tools=allowed_tools,
            disallowed_tools=disallowed_tools,
            permission_mode=permission_mode,
            env=env,
            provider_binding=provider_binding,
            hooks=hooks,
            system_prompt=system_prompt,
            agent_name=agent_name,
        ):
            yield event

    def query_for_evaluation(
        self,
        prompt: str,
        *,
        model: str | None,
        env: dict[str, str],
        provider_binding: SubscriptionBinding | None = None,
    ) -> AsyncIterator[Event]:
        """Query once for a feedback evaluation with the evaluation tool restrictions.

        模型缺省时回退到各驱动自带的 ``evaluation_default_model``，
        基类不声明 Claude 专属默认。
        """
        return self.query(
            prompt,
            model=model or self.evaluation_default_model,
            max_turns=1,
            allowed_tools=[],
            disallowed_tools=[*READ_ONLY_BASE_DISALLOWED_TOOLS, "NotebookRead", "Read"],
            env=env,
            **({"provider_binding": provider_binding} if provider_binding is not None else {}),
        )

    async def query_for_worker_probe(
        self,
        prompt: str,
        *,
        model: str,
        cwd: str,
        env: dict[str, str],
        provider_binding: SubscriptionBinding | None = None,
    ) -> AsyncIterator[Event]:
        """Run a restricted probe through its first successful response."""
        from workflow_controller.session.events import EventType

        async for event in self.query(
            prompt,
            model=model,
            cwd=cwd,
            max_turns=1,
            allowed_tools=["Read"],
            disallowed_tools=list(READ_ONLY_BASE_DISALLOWED_TOOLS),
            permission_mode="",
            env=env,
            **({"provider_binding": provider_binding} if provider_binding is not None else {}),
        ):
            yield event
            if event.event_type == EventType.ASSISTANT_MESSAGE or (
                event.event_type == EventType.STEP_FINISH and not event.data.get("is_error")
            ):
                return

    def query_status(
        self, event: Event, error: str, *, interrupted: bool
    ) -> tuple[str, str | None]:
        """解释本轮错误和结束原因，保留原始事件供调用方转发。"""
        if event.event_type == EventType.ERROR:
            error = str(event.data.get("error", ""))
        return error, event.data.get("reason")

    async def interrupt(self, reason: InterruptReason) -> None:
        """按会话控制意图结束本轮查询，保留各路径的清理顺序。"""
        if reason == "registration_failed":
            # 登记失败由查询任务自身处理，SDK 的 stop() 会等待该任务。
            await self.kill()
        elif reason == "auth_switch":
            try:
                await self.stop()
            finally:
                await self.kill()
        else:
            await self.stop()
            await self.kill()

    @abstractmethod
    async def stop(self) -> None:
        """Kill the running agent."""
        ...

    async def kill(self) -> None:  # noqa: B027
        """Force-reap the agent's process tree after ``stop()``.

        ``stop()`` asks the runtime to shut down gracefully (lets the SDK
        flush session files etc). ``kill()`` is the backstop: ensure the
        whole process group — including grandchildren the SDK's SIGTERM may
        miss (claude_agent_sdk 的 SubprocessCLITransport 没 setsid,close 的
        SIGTERM 打不到 fork 出来的孙进程 → 孤儿) — is reaped. Default is a
        no-op; runtimes that spawn subprocesses (claude_sdk / claude_cli)
        override.
        """
        ...

    def update_session_title(self, native_session_id: str, name: str) -> bool:
        """Driver-agnostic title seam: opencode overrides (sqlite UPDATE), SDK/CLI
        inherit this noop. Orchestrator delegates here (no direct runtime-DB
        access). Returns False if no row was renamed (no DB / not written yet).
        """
        return False

    @staticmethod
    def prepare_hook_validator(
        current: Callable[[], HookTarget | None],
    ) -> Callable[[], bool] | None:
        """按需准备托管配置并返回只读校验回调。无需校验的驱动返回 None。"""
        return None

    def refresh_hooks(  # noqa: B027
        self,
        project_dir: Path,
        *,
        hook_server_active: bool,
        hook_server_host: str,
        hook_server_port: int,
    ) -> None:
        """Prepare runtime-local hook configuration before activation."""

    async def prepare_execution(
        self,
        project_dir: Path | None,
        *,
        provider_binding: SubscriptionBinding | None,
        env: dict[str, str],
        hooks: DriverHooks | None,
    ) -> None:
        """Prepare runtime prerequisites before activation or a standalone query."""
        if provider_binding is not None and not self._supports_subscription_binding:
            raise ValueError("This driver does not support subscription bindings")
