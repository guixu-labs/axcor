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
from typing import TYPE_CHECKING, ClassVar

from workflow_controller.driver.provider_env_builder import DEFAULT_PROVIDER_ENV_BUILDER

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.provider_env_builder import ProviderSettings
    from workflow_controller.driver.transcript.replay import ForkRequest, ForkResult
    from workflow_controller.session.events import Event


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


class Driver(ABC):
    """Abstract driver for running an AI coding agent."""

    #: 实际运行时的稳定工厂键，与原生会话 ID 一同持久化。
    driver_id: ClassVar[str]

    #: 反馈评估的默认模型；基类保持运行时中立（空串交各驱动自决），
    #: Claude 驱动覆写为各自默认模型，opencode 走其配置默认。
    evaluation_default_model: str = ""
    provider_env_builder = DEFAULT_PROVIDER_ENV_BUILDER

    #: Stop 判 block 时 worker 是否在当前这一轮内继续。丢弃 Stop 返回值的运行时保持 False，
    #: reviewer 的反馈改由下一轮 prompt 送达。
    continues_turn_on_stop_block: bool = False

    _supports_subscription_binding = False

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

    def fork_history(self, request: ForkRequest) -> ForkResult:
        """支持原生分支的驱动按检查点创建独立会话；其他驱动明确拒绝。"""
        raise NotImplementedError(f"History replay unavailable for {self.driver_id}")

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

    def query_for_context(
        self,
        *,
        model: str,
        cwd: str,
        env: dict[str, str],
        provider_binding: SubscriptionBinding | None = None,
    ) -> AsyncIterator[Event]:
        """在分支会话中探测上下文，保留完整的结束事件。"""
        if provider_binding is not None:
            return self.query_for_worker_probe(
                "hi", model=model, cwd=cwd, env=env, provider_binding=provider_binding
            )
        return self.query(prompt="hi", max_turns=1, model=model, cwd=cwd, env=env)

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
