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

"""CodexCLIDriver — spawns `codex exec --json` and parses JSONL events."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import sqlite3
from collections import deque
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, override
from urllib.parse import urlsplit, urlunsplit

from workflow_controller.driver.cli_base import (
    CLIDriverBase,
    QueryOptions,
    drain_proc_stderr,
    error_end_events,
    is_stderr_error_line,
    iter_proc_line_batches,
    kill_proc_group,
    spawn_failure_events,
)
from workflow_controller.driver.codex.catalog import (
    INVALID_MODEL_CATALOG_ERROR,
    validate_provider_catalog,
)
from workflow_controller.driver.codex.hook_trust import (
    CodexHookResponseIncompleteError,
    CodexHookResponseTooLargeError,
    CodexHookVersionConflictError,
    check_codex_hook_trust,
)
from workflow_controller.driver.codex.hooks import CodexHookConfigWriter
from workflow_controller.driver.codex.store import SubagentProgressMonitor
from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder
from workflow_controller.hooks.server import HookServerStartupError
from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    from workflow_controller.driver.hooks import DriverHooks, HookTarget
    from workflow_controller.driver.protocol import ProviderBindings, SubscriptionBinding
    from workflow_controller.driver.provider_env_builder import ProviderSettings
    from workflow_controller.driver.runtime_gate import PerQueryGate
    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext
    from workflow_controller.session.events import Event

logger = logging.getLogger(__name__)

_KNOWN_SANDBOX_MODES = {"read-only", "workspace-write", "danger-full-access"}
_STDERR_LINE_LOG_CHARS = 300
_STDERR_TAIL_LINES = 20
_STDERR_ERROR_TAIL_LINES = 20
_CODEX_SECRET_PREFIXES = (
    "ANTHROPIC_",
    "OPENCODE_",
    "CLAUDE_CODE_",
)
_CODEX_PROVIDER_SECRET_PREFIXES = ("WORKFLOW_CONTROLLER_CODEX_",)
_CODEX_PROVIDER_SECRET_KEYS = {"OPENAI_API_KEY"}
_HOOK_TRUST_TIMEOUT = 5.0
_HOOK_TRUST_DRAIN_TIMEOUT = 1.0
_CODEX_INTERNAL_PROVIDER_FIELDS = {"model_catalog_path"}
_CODEX_HOOK_ENV_KEYS = {
    "WORKFLOW_CONTROLLER_HOOK_SERVER_URL",
}
_RATE_LIMIT_ERROR_MARKERS = ("rate limit", "too many requests", "hit your usage limit")
_OPENAI_RESPONSES_PROTOCOL_MARKERS = (
    "body.messages: field required",
    "body.tool_choice: input should be a valid dict",
    "missing `messages` parameter",
)
_GATEWAY_RESPONSES_MODEL_UNSUPPORTED_ERROR = (
    "gateway does not support this model with OpenAI Responses format"
)
_AUTH_STATUS_RE = re.compile(r"\b(?:401|403)\b")
_RATE_LIMIT_STATUS_RE = re.compile(r"\b429\b")
_RATE_LIMIT_RESET_RE = re.compile(
    r"\b(?:resets?|try again)\s+at\s+"
    r"(?:(?P<month_day>[a-z]{3} \d{1,2})(?:st|nd|rd|th)?, (?P<year>\d{4}) )?"
    r"(?P<time>\d{1,2}:\d{2})(?P<period> [ap]m)?\b",
    re.IGNORECASE,
)
_RATE_LIMIT_FALLBACK = timedelta(hours=5)
GATE_TOOL_TIMEOUT_SECONDS = 24 * 60 * 60


def _responses_base_url(base_url: str) -> str:
    """Normalize a gateway root URL to Codex's versioned Responses root."""
    parts = urlsplit(base_url)
    if parts.path in {"", "/"}:
        return urlunsplit((parts.scheme, parts.netloc, "/v1", parts.query, parts.fragment))
    return base_url


def _codex_config_overrides(
    base_url: str,
    model_catalog: Path | None = None,
    gate_url: str | None = None,
    *,
    subscription: bool = False,
) -> list[str]:
    """Build invocation-local provider and gate overrides."""
    if not base_url and not subscription:
        raise ValueError("codex_cli requires an explicit provider base_url")

    if subscription:
        overrides = [
            "-c",
            'model_provider="openai"',
            "-c",
            'forced_login_method="chatgpt"',
            "-c",
            'chatgpt_base_url="https://chatgpt.com/backend-api"',
        ]
    else:
        overrides = [
            "-c",
            'model_provider="workflow_controller"',
            "-c",
            f"model_providers.workflow_controller.name={json.dumps('Workflow Controller provider')}",
            "-c",
            f"model_providers.workflow_controller.base_url={json.dumps(_responses_base_url(base_url))}",
            "-c",
            'model_providers.workflow_controller.env_key="WORKFLOW_CONTROLLER_CODEX_API_KEY"',
            "-c",
            'model_providers.workflow_controller.wire_api="responses"',
        ]
    if model_catalog is not None:
        overrides.extend(
            [
                "-c",
                f"model_catalog_json={json.dumps(str(model_catalog))}",
                "-c",
                'web_search="disabled"',
            ]
        )
    if gate_url:
        overrides.extend(
            [
                "-c",
                f"mcp_servers.workflow_controller_gate.url={json.dumps(gate_url)}",
                "-c",
                "mcp_servers.workflow_controller_gate.required=true",
                "-c",
                "mcp_servers.workflow_controller_gate.tool_timeout_sec="
                f"{GATE_TOOL_TIMEOUT_SECONDS}",
                "-c",
                "mcp_servers.workflow_controller_gate.tools."
                'workflow_controller_ask.approval_mode="approve"',
            ]
        )
    return overrides


def _resolve_model_catalog(
    provider_env: dict[str, str] | None,
    model: str,
) -> Path | None:
    """Resolve the provider-bound Codex model catalog."""
    model_catalog_path = str(
        (provider_env or {}).get(
            "model_catalog_path",
            "",
        )
    ).strip()
    if not model_catalog_path:
        return None

    path = validate_provider_catalog(model_catalog_path, model)
    if path is None:
        raise ValueError(INVALID_MODEL_CATALOG_ERROR)
    return path


def _codex_proc_env(
    env: dict[str, str] | None,
    cwd: str | None = None,
    *,
    provider_binding: SubscriptionBinding | None = None,
) -> dict[str, str]:
    """Build a process-private Codex environment over a shared config home."""
    provider_env = env or {}
    if provider_binding is None:
        api_key = str(provider_env.get("ANTHROPIC_API_KEY", "")).strip()
        if not api_key:
            raise ValueError("codex_cli requires a provider API key")

    merged = {**os.environ, **provider_env}
    projected = {}
    for key, value in merged.items():
        if (
            provider_binding is not None
            and key.startswith(("CODEX_", "OPENAI_"))
            and key != "CODEX_CA_CERTIFICATE"
        ):
            continue
        is_secret_key = key.startswith(_CODEX_SECRET_PREFIXES) or key.startswith(
            _CODEX_PROVIDER_SECRET_PREFIXES
        )
        is_internal_key = (
            key in _CODEX_PROVIDER_SECRET_KEYS
            or key in _CODEX_INTERNAL_PROVIDER_FIELDS
            or key in _CODEX_HOOK_ENV_KEYS
        )
        if not is_secret_key and not is_internal_key:
            projected[key] = value

    if provider_binding is not None:
        for key in ("ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "model_catalog_path"):
            if provider_env.get(key, "").strip():
                raise ValueError("Codex ChatGPT subscription does not accept API gateway settings")
        codex_home = provider_binding.home
        if not codex_home.is_absolute():
            raise ValueError("Codex ChatGPT subscription requires an absolute CODEX_HOME")
        try:
            codex_home.mkdir(mode=0o700, parents=True, exist_ok=True)
        except OSError as exc:
            raise ValueError("Codex ChatGPT subscription CODEX_HOME is unavailable") from exc
    else:
        base_url = str(provider_env.get("ANTHROPIC_BASE_URL", "")).strip()
        if not base_url:
            raise ValueError("codex_cli requires an explicit provider base_url")
        codex_home = (Path(cwd) if cwd else Path.cwd()).expanduser().resolve() / ".codex"
        codex_home.mkdir(parents=True, exist_ok=True)
        projected["WORKFLOW_CONTROLLER_CODEX_API_KEY"] = api_key

    projected["CODEX_HOME"] = str(codex_home)
    return projected


def _codex_hook_invocation(
    hooks: DriverHooks | None,
) -> dict[str, str]:
    """构造受控 Codex hook 环境。"""
    validator = hooks.runtime_hook_config_valid if hooks else None
    if validator is None:
        return {}
    if not validator():
        raise ValueError("codex_cli hooks must stay managed")
    server_url = hooks.hook_server_base_url if hooks else None
    if not server_url:
        raise ValueError("codex_cli hooks require HookServer url")
    _validate_hook_server_url(server_url)
    return {
        "WORKFLOW_CONTROLLER_HOOK_SERVER_URL": server_url,
    }


def _validate_hook_server_url(
    server_url: str,
) -> None:
    """校验 Codex hook URL 是带 host/port 的 HTTP URL。"""
    parsed = urlsplit(server_url)
    if parsed.scheme != "http" or not parsed.hostname or parsed.port is None:
        raise ValueError("codex_cli hook URL must be an HTTP URL with host and port")


class _CodexRun(NamedTuple):
    """Validated values used to start Codex execution."""

    base_url: str
    model_catalog: Path | None
    proc_env: dict[str, str]
    managed_hooks: bool
    subscription: bool


class _HookTrustFailure(Enum):
    """Why the subscription hook-trust probe could not confirm the project hooks."""

    CLI_UNAVAILABLE = "cli_unavailable"
    TIMED_OUT = "timed_out"
    UNSUPPORTED = "unsupported"
    RESPONSE_TOO_LARGE = "response_too_large"
    VERSION_CONFLICT = "version_conflict"
    UNTRUSTED = "untrusted"
    PREPARATION_FAILED = "preparation_failed"


def _validate_codex_run(opts: QueryOptions) -> _CodexRun:
    """校验调用参数并返回 provider 与子进程环境。"""
    # 当前稳定版 Codex 无 --system-prompt，暂显式拒绝非空 system_prompt；
    # 待官方提供该 flag 或验证 instructions 注入语义后再支持转发（届时再进入 _build_args）。
    if opts.system_prompt:
        raise ValueError("codex_cli does not yet support system_prompt")
    # Codex 无稳定 turn-cap flag，也没有通用工具名 allow/deny 等价物，
    # 非空即显式拒绝（fail-closed），避免悄悄放宽；待目标版本提供可映射 flag 再透传。
    if opts.max_turns:
        raise ValueError("codex_cli does not yet support max_turns")
    if opts.allowed_tools:
        raise ValueError("codex_cli does not yet support allowed_tools")
    if opts.disallowed_tools:
        raise ValueError("codex_cli does not yet support disallowed_tools")
    if not opts.model:
        raise ValueError("codex_cli requires an explicit model")
    provider_env = opts.env or {}
    subscription = opts.provider_binding is not None
    base_url = str(provider_env.get("ANTHROPIC_BASE_URL", "")).strip()
    model_catalog = _resolve_model_catalog(provider_env, opts.model) if not subscription else None
    proc_env = _codex_proc_env(provider_env, opts.cwd, provider_binding=opts.provider_binding)
    hook_env = _codex_hook_invocation(opts.hooks)
    proc_env.update(hook_env)
    return _CodexRun(
        base_url,
        model_catalog,
        proc_env,
        bool(hook_env),
        subscription,
    )


def _validated_codex_run(
    opts: QueryOptions,
    session_id: str,
    iteration: int,
) -> _CodexRun | list[Event]:
    try:
        return _validate_codex_run(opts)
    except ValueError as e:
        return error_end_events(
            str(e),
            session_id=session_id,
            iteration=iteration,
            end_reason="rejected_params",
        )


def _create_codex_gate(opts: QueryOptions, session_id: str) -> PerQueryGate | None:
    hooks = opts.hooks
    if hooks is None or hooks.on_gate_question is None:
        return None

    from workflow_controller.driver.runtime_gate import PerQueryGate

    return PerQueryGate(
        hooks=hooks,
        session_id=session_id,
        require_callback=True,
    )


async def _start_codex_gate(
    gate: PerQueryGate | None,
    session_id: str,
    iteration: int,
) -> list[Event]:
    if gate is None:
        return []
    try:
        await gate.start()
    except Exception as exc:
        logger.exception("Codex gate failed to start session=%s", session_id)
        return error_end_events(
            str(exc),
            session_id=session_id,
            iteration=iteration,
            end_reason="gate_failed",
        )
    return []


def _user_message_event(prompt: str, session_id: str, iteration: int) -> Event:
    """提示词回显为查询起点的 USER_MESSAGE 事件。"""
    from workflow_controller.session.events import Event, EventType

    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.USER_MESSAGE,
        data={"content": [{"type": "text", "text": prompt}]},
    )


def _proc_exit_event(session_id: str, iteration: int) -> Event:
    """子进程退出后的收尾事件（query 边界）。"""
    from workflow_controller.session.events import Event, EventType

    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.ITERATION_END,
        data={"reason": "proc_exit"},
    )


def _prepare_codex_run(
    prompt: str,
    opts: QueryOptions,
    driver: CodexCLIDriver,
    prepared: _CodexRun,
    gate_url: str | None = None,
) -> list[str]:
    """装配 Codex CLI argv。"""
    config_overrides = _codex_config_overrides(
        prepared.base_url, prepared.model_catalog, gate_url, subscription=prepared.subscription
    )
    return _build_args(
        bin_path=driver.codex_bin,
        prompt=prompt,
        model=opts.model,
        cwd=opts.cwd,
        permission_mode=opts.permission_mode or driver.permission_mode,
        add_dirs=driver.add_dirs,
        resume=driver.resume_ref,
        fork_session=driver.fork_session,
        config_overrides=config_overrides,
        command_prefix=driver.command_prefix,
    )


class _CodexProviderEnvBuilder(ProviderEnvBuilder):
    """Build Codex provider settings from the explicit entry."""

    def apply_provider_settings(
        self, env: dict[str, str], settings: ProviderSettings
    ) -> dict[str, str]:
        """Replace inherited URL, credentials and model with explicit values."""
        if settings.is_subscription:
            for name in (
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_BASE_URL",
                "model_catalog_path",
            ):
                env.pop(name, None)
            env["ANTHROPIC_MODEL"] = settings.model or ""
            return env
        if not settings.key:
            return env

        env["ANTHROPIC_API_KEY"] = settings.key
        if settings.base_url:
            env["ANTHROPIC_BASE_URL"] = settings.base_url
            env["ANTHROPIC_AUTH_TOKEN"] = settings.key
        else:
            env.pop("ANTHROPIC_BASE_URL", None)
            env.pop("ANTHROPIC_AUTH_TOKEN", None)
        if settings.model:
            env["ANTHROPIC_MODEL"] = settings.model
        else:
            env.pop("ANTHROPIC_MODEL", None)
        if settings.model_catalog_path:
            env["model_catalog_path"] = settings.model_catalog_path
        return env

    def _select_model(self, model: str, env: dict[str, str], host_env: dict[str, str]) -> str:
        """Use the bound provider model when no query model is specified."""
        return model or env.get("ANTHROPIC_MODEL", "")


class CodexCLIDriver(CLIDriverBase):
    """Runs Codex via the `codex exec` CLI (subprocess)."""

    provider_env_builder = _CodexProviderEnvBuilder()
    requires_explicit_provider = True
    clear_model_if_provider_omits_it = True
    continues_turn_on_stop_block = True
    _supports_subscription_binding = True

    @classmethod
    @override
    def read_session(cls, ctx: TranscriptContext) -> list[RawInteraction]:
        """只读解析 Codex 主线程 rollout。"""
        from workflow_controller.driver.codex.rollout import read_rollout
        from workflow_controller.driver.codex.transcript import find_codex_rollout

        path = ctx.source_path or find_codex_rollout(
            ctx.native_session_id, ctx.cwd, ctx.codex_subscription_home
        )
        return read_rollout(path)

    def __init__(
        self,
        *,
        permission_mode: str = "bypassPermissions",
        add_dirs: list[str] | None = None,
        resume: str | None = None,
        fork_session: bool = False,
        codex_bin: str = "codex",
        command_prefix: list[str] | None = None,
    ) -> None:
        super().__init__(permission_mode=permission_mode)
        self._add_dirs: list[str] = add_dirs or []
        self._resume: str | None = resume
        self._fork_session: bool = fork_session
        self._codex_bin: str = codex_bin
        self._command_prefix: list[str] = command_prefix or []
        self._subscription_query = False

    @property
    def codex_bin(self) -> str:
        """本 driver 启动的 codex 可执行文件。"""
        return self._codex_bin

    @property
    def add_dirs(self) -> list[str]:
        """codex 查询可访问的附加目录。"""
        return self._add_dirs

    @property
    def command_prefix(self) -> list[str]:
        """codex 子进程的命令前缀（如包装器/容器）。"""
        return self._command_prefix

    @property
    def fork_session(self) -> bool:
        """续接时是否派生新会话而非原会话。"""
        return self._fork_session

    @property
    def resume_ref(self) -> str | None:
        """默认续接的 codex 会话 id。"""
        return self._resume

    @property
    def permission_mode(self) -> str:
        """构造时给定的默认权限模式（沙箱模式）。"""
        return self._permission_mode

    @staticmethod
    async def _notify_subagent_starts(
        data: dict[str, Any] | None,
        agent_by_thread: dict[str, str],
        session_id: str,
        hooks: DriverHooks | None,
    ) -> None:
        """通知原生子代理启动事件。"""
        if hooks is None or hooks.on_subagent_start is None:
            return
        for start in _codex_subagent_starts(data, agent_by_thread):
            await hooks.on_subagent_start(session_id, start)

    @staticmethod
    def subscription_binding_error(
        binding: SubscriptionBinding | None, recorded_home: str | None
    ) -> str | None:
        """原生会话续跑时不能更换订阅目录或认证方式。"""
        if (str(binding.home) if binding is not None else None) != recorded_home:
            return "Codex session belongs to a different authentication configuration"
        return None

    @classmethod
    @override
    def limit_error(
        cls, event: Event, scope: str, provider_binding: SubscriptionBinding | None
    ) -> str:
        """订阅耗尽时优先使用驱动带回的原始错误。"""
        if provider_binding is None:
            return super().limit_error(event, scope, provider_binding)
        raw_error = event.data.get("raw")
        if isinstance(raw_error, str) and raw_error:
            return raw_error
        if scope == "auth_error":
            return "Run codex login for the configured ChatGPT subscription"
        return "ChatGPT subscription usage limit reached"

    @classmethod
    @override
    def session_binding(
        cls,
        providers: ProviderBindings | None,
        provider_index: int | None,
        *,
        recorded_home: str | None,
        resuming: bool,
        cli_wrapper: str,
    ) -> SubscriptionBinding | None:
        """要求显式选择供应商，续跑时校验原生会话的认证身份。"""
        if provider_index is None:
            raise ValueError("worker runtime codex_cli requires a provider")
        if providers is None:
            if recorded_home:
                raise ValueError("Codex subscription requires an auth rotator")
            return None
        if not 0 <= provider_index < providers.get_provider_count():
            raise ValueError(f"invalid Codex provider index: {provider_index}")
        binding = providers.resolve_provider_binding(provider_index, recorded_home=recorded_home)
        if (resuming or recorded_home) and (
            error := cls.subscription_binding_error(binding, recorded_home)
        ):
            raise ValueError(error)
        if binding is not None and cli_wrapper:
            raise ValueError("Codex ChatGPT subscription does not support CLI wrappers")
        return binding

    async def prepare_execution(
        self,
        project_dir: Path | None,
        *,
        provider_binding: SubscriptionBinding | None,
        env: dict[str, str],
        hooks: DriverHooks | None,
    ) -> None:
        """Prepare managed Codex hooks in the effective environment."""
        hook_env = _codex_hook_invocation(hooks)
        if not hook_env:
            return
        if project_dir is None:
            raise ValueError("Codex managed hooks require an explicit project directory")
        project = project_dir.resolve()
        proc_env = _codex_proc_env(env, str(project), provider_binding=provider_binding)
        proc_env.update(hook_env)
        await self._ensure_hook_trust(proc_env, project, prepare=True)

    @override
    def query_status(
        self, event: Event, error: str, *, interrupted: bool
    ) -> tuple[str, str | None]:
        """订阅查询成功一步后清除旧错误，主动中断后的退出不改写会话结局。"""
        error, reason = super().query_status(event, error, interrupted=interrupted)
        if self._subscription_query:
            if event.event_type == EventType.STEP_FINISH and not event.data.get("is_error"):
                error = ""
            if reason == "proc_exit" and error and not interrupted:
                reason = "error"
        return error, reason

    def query_for_evaluation(
        self,
        prompt: str,
        *,
        model: str | None,
        env: dict[str, str],
        provider_binding: SubscriptionBinding | None = None,
    ) -> AsyncIterator[Event]:
        """Run a feedback evaluation in the read-only sandbox."""
        resolved_model = model or env.get("ANTHROPIC_MODEL", "")
        return self.query(
            prompt,
            model=resolved_model,
            permission_mode="read-only",
            env=env,
            **({"provider_binding": provider_binding} if provider_binding is not None else {}),
        )

    def query_for_worker_probe(
        self,
        prompt: str,
        *,
        model: str,
        cwd: str,
        env: dict[str, str],
        provider_binding: SubscriptionBinding | None = None,
    ) -> AsyncIterator[Event]:
        """Probe in a read-only sandbox and let Codex finish writing its session."""
        return self.query(
            prompt,
            model=model,
            cwd=cwd,
            allowed_tools=[],
            disallowed_tools=[],
            permission_mode="read-only",
            env=env,
            **({"provider_binding": provider_binding} if provider_binding is not None else {}),
        )

    @staticmethod
    @override
    def prepare_hook_validator(current: Callable[[], HookTarget | None]) -> Callable[[], bool]:
        """装配时准备命令 hooks，执行时只读检查。"""
        target = current()
        if target is not None:
            CodexHookConfigWriter().prepare(target.project_dir)

        def validate() -> bool:
            """检查当前工作区是否仍使用托管配置。"""
            active = current()
            return active is not None and CodexHookConfigWriter().is_managed(active.project_dir)

        return validate

    def refresh_hooks(
        self,
        project_dir: Path,
        *,
        hook_server_active: bool,
        hook_server_host: str,
        hook_server_port: int,
    ) -> None:
        """Refresh managed hooks and require a live Hook Server."""
        if not hook_server_active:
            raise HookServerStartupError("Codex CLI session requires an active Hook Server")
        CodexHookConfigWriter().prepare(project_dir)

    async def _ensure_hook_trust(
        self, env: dict[str, str], project: Path, *, prepare: bool
    ) -> None:
        """Report actionable permission or app-server failures to the caller."""
        failure = await self._check_hook_trust(env, project, prepare=prepare)
        if failure is _HookTrustFailure.CLI_UNAVAILABLE:
            raise ValueError(
                f"Could not run the Codex CLI ({self.codex_bin}) to verify project hook trust. "
                "Install the Codex CLI or check the configured binary path."
            )
        if failure is _HookTrustFailure.UNSUPPORTED:
            raise ValueError(
                "The Codex CLI does not support the experimental hooks/list API "
                "or its required configuration interface. Upgrade the Codex CLI."
            )
        if failure is _HookTrustFailure.RESPONSE_TOO_LARGE:
            raise ValueError(
                "Codex app-server returned a response larger than 8 MiB while verifying project hook trust."
            )
        if failure is _HookTrustFailure.VERSION_CONFLICT:
            raise ValueError(
                "Codex rejected the versioned trust write because another activation "
                "updated the same configuration. Retry activation."
            )
        if failure is _HookTrustFailure.TIMED_OUT:
            raise ValueError(
                f"The Codex CLI did not respond within {_HOOK_TRUST_TIMEOUT:g} seconds "
                "while verifying project hook trust. Retry when Codex is responsive."
            )
        if failure is _HookTrustFailure.PREPARATION_FAILED:
            raise ValueError(
                "Could not prepare Codex project hook trust. Check the effective Codex "
                "configuration and authorization history, then retry."
            )
        if failure is _HookTrustFailure.UNTRUSTED:
            raise ValueError(
                "Could not verify Codex project hook trust. Check for project distrust, "
                "disabled hooks, or expired or removed authorization."
            )

    @override
    async def _query_events(self, prompt: str, opts: QueryOptions) -> AsyncIterator[Event]:
        """执行一次 codex exec 查询（JSONL 行解析见模块级函数）。"""
        self._subscription_query = opts.provider_binding is not None
        iteration = opts.iteration
        session_id = opts.session_id
        if prompt:
            yield _user_message_event(prompt, session_id, iteration)

        prepared, early_events = await self._admit_codex_run(opts)
        for event in early_events:
            yield event
        if prepared is None:
            return

        gate = _create_codex_gate(opts, session_id)
        try:
            gate_events = await _start_codex_gate(gate, session_id, iteration)
            for event in gate_events:
                yield event
            if gate_events:
                return

            args = _prepare_codex_run(
                prompt, opts, self, prepared, gate.url if gate is not None else None
            )
            proc, spawn_events = await self._spawn_codex_proc(args, prepared.proc_env, opts)
            for event in spawn_events:
                yield event
            if proc is None:
                return

            self._proc = proc
            self._arm_cleanup(proc)

            async for event in self._run_proc(
                proc, session_id, iteration, opts.hooks, prepared.proc_env
            ):
                yield event
        finally:
            if gate is not None:
                await gate.stop()

    async def _admit_codex_run(self, opts: QueryOptions) -> tuple[_CodexRun | None, list[Event]]:
        """查询受理：拒绝订阅绑定下的包装器、校验参数、核对受控 hook 信任；不受理时返回 (None, 终止事件)。"""
        session_id, iteration = opts.session_id, opts.iteration
        if opts.provider_binding is not None and self.command_prefix:
            return None, error_end_events(
                "Codex ChatGPT subscription does not support CLI wrappers",
                session_id=session_id,
                iteration=iteration,
                end_reason="rejected_params",
            )
        prepared = _validated_codex_run(opts, session_id, iteration)
        if isinstance(prepared, list):
            return None, prepared
        if not prepared.managed_hooks:
            return prepared, []
        trust_error = await self._hook_trust_error(opts, prepared)
        if self._stop_event.is_set():
            return None, [_proc_exit_event(session_id, iteration)]
        if trust_error is not None:
            return None, error_end_events(
                trust_error, session_id=session_id, iteration=iteration, end_reason="error"
            )
        return prepared, []

    async def _hook_trust_error(self, opts: QueryOptions, prepared: _CodexRun) -> str | None:
        """受控 hook 的信任核对：缺少项目目录或核对失败返回错误文本，通过返回 None。"""
        try:
            if not opts.cwd:
                raise ValueError("Codex managed hooks require an explicit project directory")
            await self._ensure_hook_trust(
                prepared.proc_env, Path(opts.cwd).resolve(), prepare=False
            )
        except ValueError as exc:
            return str(exc)
        return None

    async def _check_hook_trust(
        self, env: dict[str, str], project: Path, *, prepare: bool
    ) -> _HookTrustFailure | None:
        """Ask Codex to verify the project's hook trust; None = trusted."""
        try:
            proc = await self._spawn_proc(
                [self.codex_bin, "app-server", "--listen", "stdio://"],
                env=env,
                cwd=str(project),
            )
        except OSError:
            return _HookTrustFailure.CLI_UNAVAILABLE
        self._proc = proc
        if proc.stderr is None:
            raise RuntimeError("codex app-server 子进程 stderr 未创建")
        drain = asyncio.create_task(proc.stderr.read())
        try:
            async with asyncio.timeout(_HOOK_TRUST_TIMEOUT):
                trusted = await check_codex_hook_trust(
                    proc, project, prepare_in=Path(env["CODEX_HOME"]) if prepare else None
                )
                return None if trusted else _HookTrustFailure.UNTRUSTED
        except TimeoutError:
            return _HookTrustFailure.TIMED_OUT
        except (OSError, sqlite3.Error):
            return _HookTrustFailure.PREPARATION_FAILED
        except CodexHookResponseIncompleteError:
            return _HookTrustFailure.PREPARATION_FAILED
        except CodexHookResponseTooLargeError:
            return _HookTrustFailure.RESPONSE_TOO_LARGE
        except CodexHookVersionConflictError:
            return _HookTrustFailure.VERSION_CONFLICT
        except (ValueError, TypeError, KeyError):
            return _HookTrustFailure.UNSUPPORTED
        finally:
            kill_proc_group(proc)
            try:
                async with asyncio.timeout(_HOOK_TRUST_DRAIN_TIMEOUT):
                    await drain
            except TimeoutError:
                logger.warning(
                    "codex hook-trust probe stderr did not drain within %ss; abandoning",
                    _HOOK_TRUST_DRAIN_TIMEOUT,
                )
                drain.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await drain
            await proc.wait()
            self._proc = None

    async def _spawn_codex_proc(
        self,
        args: list[str],
        proc_env: dict[str, str],
        opts: QueryOptions,
    ) -> tuple[asyncio.subprocess.Process | None, list[Event]]:
        try:
            proc = await self._spawn_proc(args, env=proc_env, cwd=opts.cwd)
        except OSError as e:
            return None, spawn_failure_events(
                e,
                args=args,
                default_command=self._codex_bin,
                command_prefix=self._command_prefix,
                log_label="codex CLI",
                session_id=opts.session_id,
                iteration=opts.iteration,
                end_reason="spawn_failed",
            )
        # Codex reads piped stdin for additional input even with a prompt in argv.
        if proc.stdin is not None:
            proc.stdin.close()
        return proc, []

    async def _run_proc(
        self,
        proc: asyncio.subprocess.Process,
        session_id: str,
        iteration: int,
        hooks: DriverHooks | None,
        proc_env: dict[str, str],
    ) -> AsyncIterator[Event]:
        """流式消费 codex stdout 事件流并收尾（异常退出补 ERROR、清理进程）。"""
        from workflow_controller.session.events import Event, EventType

        subagent_monitor = None
        subagent_bridge = None
        try:
            subagent_monitor = self._start_subagent_monitor(hooks, proc_env)
            if subagent_monitor is not None and hooks is not None:
                subagent_bridge = hooks.subagent_progress_bridge
                if subagent_bridge is not None:
                    subagent_bridge.register(subagent_monitor)
            async for event in self._stream_proc_events(
                proc, session_id, iteration, hooks, subagent_monitor
            ):
                yield event
        except asyncio.CancelledError:
            kill_proc_group(proc)
            raise
        except Exception:
            logger.exception("codex driver query error session=%s", session_id)
            kill_proc_group(proc)
            yield Event.create(
                session_id=session_id,
                iteration=iteration,
                event_type=EventType.ERROR,
                data={"error": "codex driver internal error"},
            )
            yield Event.create(
                session_id=session_id,
                iteration=iteration,
                event_type=EventType.ITERATION_END,
                data={"reason": "internal_error"},
            )
        finally:
            if subagent_monitor is not None:
                await subagent_monitor.finish()
            if subagent_bridge is not None:
                subagent_bridge.unregister(subagent_monitor)
            await self._teardown_proc(proc)

    async def _stream_proc_events(
        self,
        proc: asyncio.subprocess.Process,
        session_id: str,
        iteration: int,
        hooks: DriverHooks | None,
        subagent_monitor: Any | None,
    ) -> AsyncIterator[Event]:
        """关闭 stdin、起 stderr 抽取任务，驱动 stdout 事件流至进程退出收尾。"""
        if proc.stdin is None:
            raise RuntimeError("codex 子进程 stdin 未创建")
        proc.stdin.close()
        stderr_tail: deque[str] = deque(maxlen=_STDERR_TAIL_LINES)
        stderr_error_tail: deque[str] = deque(maxlen=_STDERR_ERROR_TAIL_LINES)
        self._stderr_task = asyncio.ensure_future(
            _drain_stderr(proc, stderr_tail, stderr_error_tail)
        )

        flags: dict[str, bool] = {"saw_error": False, "turn_completed": False}
        async for event in self._stream_line_events(
            proc,
            session_id,
            iteration,
            flags,
            hooks,
            subagent_monitor,
        ):
            yield event
        async for event in self._proc_exit_events(
            proc, stderr_tail, stderr_error_tail, flags, session_id, iteration
        ):
            yield event

    async def _stream_line_events(
        self,
        proc: asyncio.subprocess.Process,
        session_id: str,
        iteration: int,
        flags: dict[str, bool],
        hooks: DriverHooks | None,
        subagent_monitor: Any | None = None,
    ) -> AsyncIterator[Event]:
        """逐行产出 stdout 事件并登记原生子代理线程。"""
        agent_by_thread: dict[str, str] = {}
        async for lines in iter_proc_line_batches(proc):
            for line in lines:
                data = _parse_codex_json_object(line)
                await self._notify_subagent_starts(data, agent_by_thread, session_id, hooks)
                await _handle_subagent_fact(data, subagent_monitor)
                for event in _codex_data_events(data, session_id, iteration, flags):
                    yield event
            if flags["turn_completed"] or self._stop_event.is_set():
                return

    async def _proc_exit_events(
        self,
        proc: asyncio.subprocess.Process,
        stderr_tail: deque[str],
        stderr_error_tail: deque[str],
        flags: dict[str, bool],
        session_id: str,
        iteration: int,
    ) -> AsyncIterator[Event]:
        """等 codex 退出并排空 stderr；异常退出（无 turn 完成、无已报错）补 ERROR。"""
        from workflow_controller.session.events import Event, EventType

        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except TimeoutError:
            kill_proc_group(proc)
            await proc.wait()
        if self._stderr_task is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._stderr_task, timeout=2.0)

        is_abnormal_exit = (
            proc.returncode != 0
            and not flags["turn_completed"]
            and not self._stop_event.is_set()
            and not flags["saw_error"]
        )
        if is_abnormal_exit:
            tail_text = _stderr_tail_text(stderr_tail, stderr_error_tail)
            error = f"codex exited with code {proc.returncode}"
            if tail_text:
                error += f": {tail_text}"
            yield Event.create(
                session_id=session_id,
                iteration=iteration,
                event_type=EventType.ERROR,
                data={"error": error},
            )
        yield _proc_exit_event(session_id, iteration)

    async def _teardown_proc(self, proc: asyncio.subprocess.Process) -> None:
        """query 收尾：停 stderr 泵，击杀进程组并解除清理钩子。"""
        stderr_task = self._stderr_task
        self._stderr_task = None
        if stderr_task is not None:
            stderr_task.cancel()
            with contextlib.suppress(BaseException):
                await stderr_task
        kill_proc_group(proc)
        self._disarm_cleanup()
        self._proc = None

    def _start_subagent_monitor(
        self,
        hooks: DriverHooks | None,
        proc_env: dict[str, str],
    ) -> Any | None:
        """启动子代理进度监视器。"""
        if hooks is None or hooks.on_subagent_progress is None:
            return None
        try:
            return SubagentProgressMonitor(
                hooks=hooks,
                session_id=hooks.session_id,
                codex_home=Path(str(proc_env.get("CODEX_HOME", ""))),
            )
        except Exception:
            logger.debug("子代理进度监视器启动失败", exc_info=True)
            return None


def _build_args(
    *,
    bin_path: str,
    prompt: str,
    model: str,
    cwd: str | None,
    permission_mode: str,
    add_dirs: list[str],
    resume: str | None,
    fork_session: bool = False,
    config_overrides: list[str] | None = None,
    command_prefix: list[str] | None = None,
) -> list[str]:
    args = [*(command_prefix or []), bin_path, "exec", "--json", "--skip-git-repo-check"]
    if cwd:
        args.extend(["--cd", cwd])
    args.extend(config_overrides or [])
    for d in add_dirs:
        if d and d != cwd:
            args.extend(["--add-dir", d])
    if model:
        args.extend(["--model", model])
    args.extend(_sandbox_args(permission_mode))

    if resume:
        if fork_session:
            args.extend(["fork", resume])
        else:
            args.extend(["resume", resume])
    elif fork_session:
        logger.warning("codex fork requested without a session id; ignoring fork")
    args.extend(["--", prompt])
    return args


def _sandbox_args(permission_mode: str) -> list[str]:
    """Translate Claude-style permission modes into Codex sandbox flags.

    Unknown modes intentionally fall back to read-only instead of widening
    permissions. Workflow Controller runs Codex non-interactively, so approval-gated actions
    fail closed rather than waiting for a human or an unavailable reviewer.
    """
    mode = (permission_mode or "").strip()
    if mode == "bypassPermissions":
        return ["--sandbox", "danger-full-access"]
    if mode == "acceptEdits":
        return ["--sandbox", "workspace-write"]
    if mode in ("", "default", "read-only"):
        return ["--sandbox", "read-only"]
    if mode in _KNOWN_SANDBOX_MODES:
        return ["--sandbox", mode]
    if mode == "plan":
        return ["--sandbox", "read-only"]
    logger.warning("unknown codex permission_mode %r; using read-only", permission_mode)
    return ["--sandbox", "read-only"]


async def _drain_stderr(
    proc: asyncio.subprocess.Process,
    tail: deque[str],
    error_tail: deque[str],
) -> None:
    """泵干 codex stderr：状态/普通行降 debug，错误行记错误日志并优先保留。"""

    def _handle(line: str) -> None:
        bounded_line = line[:_STDERR_LINE_LOG_CHARS]
        if is_stderr_error_line(line):
            error_tail.append(bounded_line)
            logger.error("codex stderr: %s", bounded_line)
        else:
            tail.append(bounded_line)
            logger.debug("codex stderr: %s", bounded_line)

    await drain_proc_stderr(proc, _handle)


def _stderr_tail_text(tail: deque[str], error_tail: deque[str]) -> str:
    """错误行优先，普通行限量；异常退出时避免长段噪声挤掉真实诊断。"""
    return "\n".join([*error_tail, *tail]).strip()


# ── JSONL line → Event conversion (module-level, driver-internal) ──────────


def _codex_subagent_starts(
    data: dict[str, Any] | None,
    agent_by_thread: dict[str, str],
) -> list[dict[str, str]]:
    """从已解析线程事件提取子代理启动信息和直接派发者。"""
    if data is None:
        return []
    if data.get("type") == "thread.started":
        agent_by_thread.setdefault(str(data.get("thread_id") or ""), "")
        return []
    if data.get("type") != "item.completed":
        return []
    item = data.get("item") or {}
    if not isinstance(item, dict) or item.get("type") != "collab_tool_call":
        return []
    if item.get("tool") != "spawn_agent":
        return []
    sender_id = str(item.get("sender_thread_id") or "")
    parent_id = agent_by_thread.get(sender_id, "")
    starts = []
    for receiver_id in item.get("receiver_thread_ids") or []:
        agent_id = str(receiver_id or "")
        if not agent_id:
            continue
        agent_by_thread[agent_id] = agent_id
        starts.append(
            {
                "agent_id": agent_id,
                "agent_type": str(item.get("agent_type") or "general-purpose"),
                "parent_agent_id": parent_id,
                "session_id": sender_id,
            }
        )
    return starts


def _codex_line_to_events(line: str, session_id: str, iteration: int) -> list[Event]:
    data = _parse_codex_json_object(line)
    if data is None:
        return []
    return _codex_data_to_events(data, session_id, iteration)


def _parse_codex_json_object(line: str) -> dict[str, Any] | None:
    """解析单行 JSON 对象，失败返回 None。"""
    try:
        data = json.loads(line)
    except json.JSONDecodeError:
        logger.debug("codex driver: failed to parse JSON line: %s", line[:200])
        return None
    return data if isinstance(data, dict) else None


def _codex_data_to_events(
    data: dict[str, Any] | None,
    session_id: str,
    iteration: int,
) -> list[Event]:
    """把已解析的 JSON 对象翻译为事件。"""
    if data is None:
        return []

    msg_type = data.get("type", "")
    if msg_type == "thread.started":
        return [_parse_thread_started(data, session_id, iteration)]
    if msg_type == "turn.completed":
        return [_parse_turn_completed(data, session_id, iteration)]
    if msg_type == "turn.failed":
        return _parse_turn_failed(data, session_id, iteration)
    if msg_type == "item.completed":
        return _parse_item_completed(data, session_id, iteration)
    if msg_type == "error":
        return _parse_top_level_error(data, session_id, iteration)
    # turn.started / item.started / item.updated / unknown are intentionally ignored.
    return []


def _codex_data_events(
    data: dict[str, Any] | None,
    session_id: str,
    iteration: int,
    flags: dict[str, bool],
) -> Iterator[Event]:
    """单行事件的产出与 flags 维护；STEP_FINISH 后不再产出该行剩余事件。"""
    from workflow_controller.session.events import EventType

    for event in _codex_data_to_events(data, session_id, iteration):
        if event.event_type == EventType.ERROR:
            flags["saw_error"] = True
        yield event
        if event.event_type == EventType.STEP_FINISH:
            flags["turn_completed"] = True
            return


_COLLAB_ITEM_TYPES = ("CollabAgentToolCall", "collab_agent_tool_call", "collab_tool_call")


def _collab_state_text(value: Any) -> str:
    """归一协作状态：stdout 为 status 字段，rollout 为状态名作键。"""
    if isinstance(value, dict):
        status = value.get("status")
        if isinstance(status, str):
            return status
        return next((key for key in value if isinstance(key, str)), "")
    return str(value)


def _codex_subagent_fact(data: dict[str, Any]) -> dict[str, Any] | None:
    """从父 stdout 行提取子代理协作事实。"""
    msg_type = data.get("type", "")
    if msg_type == "thread.started":
        parent_id = str(data.get("thread_id") or "")
        return {"kind": "parent_started", "parent_id": parent_id} if parent_id else None
    if msg_type != "item.completed":
        return None
    item = data.get("item")
    if not isinstance(item, dict) or item.get("type") not in _COLLAB_ITEM_TYPES:
        return None
    child_ids = [str(value) for value in item.get("receiver_thread_ids") or [] if value]
    states = item.get("agents_states")
    return {
        "kind": "collab",
        "tool": str(item.get("tool") or ""),
        "child_ids": child_ids,
        "states": (
            {str(key): _collab_state_text(value) for key, value in states.items()}
            if isinstance(states, dict)
            else {}
        ),
    }


async def _handle_subagent_fact(
    data: dict[str, Any] | None,
    monitor: Any | None,
) -> None:
    """把父流协作事实交给监视器。"""
    if data is None or monitor is None:
        return
    fact = _codex_subagent_fact(data)
    if fact is not None:
        await monitor.handle_fact(fact)


def _parse_thread_started(data: dict[str, Any], session_id: str, iteration: int) -> Event:
    from workflow_controller.session.events import Event, EventType

    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.ITERATION_START,
        data={"session_id": data.get("thread_id", ""), "subtype": "init", "model": "", "cwd": ""},
    )


def _parse_turn_completed(data: dict[str, Any], session_id: str, iteration: int) -> Event:
    from workflow_controller.session.events import Event, EventType

    usage = data.get("usage") or {}
    if not isinstance(usage, dict):
        usage = {}
    normalized = {
        "input_tokens": _as_int(usage.get("input_tokens")),
        "output_tokens": _as_int(usage.get("output_tokens")),
        "cache_creation_input_tokens": _as_int(
            usage.get("cache_write_input_tokens", usage.get("cache_creation_input_tokens"))
        ),
        "cache_read_input_tokens": _as_int(
            usage.get("cached_input_tokens", usage.get("cache_read_input_tokens"))
        ),
    }
    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.STEP_FINISH,
        data={
            "session_id": session_id,
            "duration_ms": 0,
            "num_turns": 1,
            "total_cost_usd": 0.0,
            "is_error": False,
            "usage": normalized,
            "modelUsage": {},
        },
    )


def _error_events(error: str, session_id: str, iteration: int) -> list[Event]:
    """把错误文本归一为限流事件和可观测错误事件。"""
    from typing import Literal

    from workflow_controller.core.auth_rotator.signal import LimitSignal
    from workflow_controller.session.events import Event, EventType

    lower_error = error.lower()
    if "convert_request_failed" in lower_error or lower_error.strip() == "not implemented":
        error = _GATEWAY_RESPONSES_MODEL_UNSUPPORTED_ERROR
    if any(marker in lower_error for marker in _OPENAI_RESPONSES_PROTOCOL_MARKERS):
        error = "response is not OpenAI Responses format"
    kind: Literal["auth_error", "rejected"]
    scope: Literal["auth_error", "rate_limit"]
    if _AUTH_STATUS_RE.search(lower_error) or "authentication failed" in lower_error:
        kind, scope = "auth_error", "auth_error"
    elif _RATE_LIMIT_STATUS_RE.search(lower_error) or any(
        marker in lower_error for marker in _RATE_LIMIT_ERROR_MARKERS
    ):
        kind, scope = "rejected", "rate_limit"
    else:
        return [
            Event.create(
                session_id=session_id,
                iteration=iteration,
                event_type=EventType.ERROR,
                data={"error": error},
            )
        ]

    limit_signal = LimitSignal(
        kind=kind,
        scope=scope,
        reset_at=(_resolve_codex_reset_at(error) if kind == "rejected" else None),
        utilization=None,
        source="codex_cli:error:text",
    )
    return [
        Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.RATE_LIMIT,
            data=limit_signal.to_event_data(raw=error),
        ),
        Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.ERROR,
            data={"error": error},
        ),
    ]


def _resolve_codex_reset_at(error: str, *, now: datetime | None = None) -> datetime:
    """Resolve a Codex rate-limit reset time, using a conservative fallback."""
    current = now or datetime.now(UTC).astimezone()
    match = _RATE_LIMIT_RESET_RE.search(error)
    if match is None:
        return current + _RATE_LIMIT_FALLBACK
    try:
        clock = match["time"] + (match["period"] or "")
        clock_format = "%I:%M %p" if match["period"] else "%H:%M"
        if match["month_day"]:
            parsed = datetime.strptime(
                f"{match['month_day']}, {match['year']} {clock}",
                f"%b %d, %Y {clock_format}",
            )
            reset_at = parsed.astimezone() if now is None else parsed.replace(tzinfo=current.tzinfo)
            return reset_at if reset_at > current else current + _RATE_LIMIT_FALLBACK
        parsed = datetime.strptime(clock, clock_format)
        reset_at = current.replace(
            hour=parsed.hour,
            minute=parsed.minute,
            second=0,
            microsecond=0,
        )
    except ValueError:
        return current + _RATE_LIMIT_FALLBACK
    if reset_at <= current:
        reset_at += timedelta(days=1)
    return reset_at


def _parse_turn_failed(data: dict[str, Any], session_id: str, iteration: int) -> list[Event]:
    return _error_events(_error_text(data.get("error")), session_id, iteration)


def _parse_item_completed(data: dict[str, Any], session_id: str, iteration: int) -> list[Event]:
    item = data.get("item") or {}
    if not isinstance(item, dict):
        return []

    item_type = item.get("type", "")
    if item_type in ("agent_message", "reasoning"):
        return _item_text_events(item_type, item, session_id, iteration)
    if item_type == "command_execution":
        return _command_execution_events(item, session_id, iteration)
    if item_type == "mcp_tool_call":
        return _parse_mcp_tool_call(item, session_id, iteration)
    if item_type in _ITEM_NOTIFICATION_FIELDS:
        return [_item_notification_event(item_type, item, session_id, iteration)]
    if item_type == "error":
        return _error_events(
            str(item.get("message", "") or "codex item error"),
            session_id,
            iteration,
        )
    return []


def _item_text_events(
    item_type: str,
    item: dict[str, Any],
    session_id: str,
    iteration: int,
) -> list[Event]:
    """agent_message / reasoning → ASSISTANT_MESSAGE（text / thinking block，空文本不发）。"""
    from workflow_controller.session.events import Event, EventType

    text = str(item.get("text", "") or "")
    if not text.strip():
        return []
    block = (
        {"type": "text", "text": text}
        if item_type == "agent_message"
        else {"type": "thinking", "thinking": text}
    )
    return [
        Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.ASSISTANT_MESSAGE,
            data={"content": [block], "model": ""},
        )
    ]


def _command_execution_events(
    item: dict[str, Any],
    session_id: str,
    iteration: int,
) -> list[Event]:
    """command_execution item → Bash 工具三事件（use / result / call）。"""
    tool_input = {"command": str(item.get("command", "") or "")}
    output = str(item.get("aggregated_output", "") or "")
    exit_code = item.get("exit_code")
    is_error = item.get("status") == "failed" or exit_code not in (None, 0, "0")
    return _tool_events(
        tool_id=str(item.get("id", "") or ""),
        tool_name="Bash",
        tool_input=tool_input,
        content=output,
        is_error=bool(is_error),
        session_id=session_id,
        iteration=iteration,
    )


# file_change / web_search / todo_list → NOTIFICATION；value 为 (字段名, 缺省值)
_ITEM_NOTIFICATION_FIELDS: dict[str, tuple[str, object]] = {
    "file_change": ("changes", []),
    "web_search": ("query", ""),
    "todo_list": ("items", []),
}


def _item_notification_event(
    item_type: str,
    item: dict[str, Any],
    session_id: str,
    iteration: int,
) -> Event:
    """file_change / web_search / todo_list → NOTIFICATION（data.type 即 item 类型）。"""
    from workflow_controller.session.events import Event, EventType

    field, default = _ITEM_NOTIFICATION_FIELDS[item_type]
    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.NOTIFICATION,
        data={"type": item_type, field: item.get(field, default)},
    )


def _parse_mcp_tool_call(item: dict[str, Any], session_id: str, iteration: int) -> list[Event]:
    tool_name = str(item.get("tool", "") or "")
    if not tool_name:
        server = str(item.get("server", "") or "")
        tool_name = f"{server}/tool" if server else "mcp_tool"

    tool_input = item.get("arguments") or {}
    if not isinstance(tool_input, dict):
        tool_input = {"arguments": tool_input}

    result = item.get("result") or {}
    error = item.get("error") or {}
    status = item.get("status")
    is_error = status == "failed" or bool(error)
    content = _error_text(error) or "MCP tool call failed" if is_error else _result_text(result)

    return _tool_events(
        tool_id=str(item.get("id", "") or ""),
        tool_name=tool_name,
        tool_input=tool_input,
        content=content,
        is_error=bool(is_error),
        session_id=session_id,
        iteration=iteration,
    )


def _parse_top_level_error(data: dict[str, Any], session_id: str, iteration: int) -> list[Event]:
    error = _error_text(data.get("message", data.get("error")))
    return _error_events(error, session_id, iteration)


def _tool_events(
    *,
    tool_id: str,
    tool_name: str,
    tool_input: dict[str, Any],
    content: str,
    is_error: bool,
    session_id: str,
    iteration: int,
) -> list[Event]:
    from workflow_controller.session.events import (
        Event,
        EventType,
        extract_tool_arg,
        extract_tool_error,
    )

    use_event = Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.TOOL_USE,
        data={"id": tool_id, "name": tool_name, "input": tool_input},
    )
    result_event = Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.TOOL_RESULT,
        data={
            "tool_use_id": tool_id,
            "tool_name": tool_name,
            "content": content,
            "is_error": is_error,
        },
    )
    call_data: dict[str, Any] = {
        "name": tool_name,
        "arg": extract_tool_arg(tool_input),
        "is_error": is_error,
    }
    if is_error:
        error_reason = extract_tool_error(content)
        if error_reason:
            call_data["error"] = error_reason
    call_event = Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.TOOL_CALL,
        data=call_data,
    )
    return [use_event, result_event, call_event]


def _result_text(result: object) -> str:
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        content = result.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            return _content_list_text(content)
        structured = result.get("structured_content")
        if structured is not None:
            return json.dumps(structured, ensure_ascii=False, default=str)
        return ""
    if result is None:
        return ""
    return str(result)


def _content_list_text(content: list[Any]) -> str:
    parts: list[str] = []
    for block in content:
        if isinstance(block, str):
            parts.append(block)
        elif isinstance(block, dict):
            value = block.get("text") or block.get("content") or block.get("value")
            if value:
                parts.append(str(value))
        else:
            parts.append(str(block))
    return "\n".join(part for part in parts if part)


def _error_text(error: object) -> str:
    if isinstance(error, dict):
        message = error.get("message")
        if message:
            return str(message)
        return json.dumps(error, ensure_ascii=False, default=str)
    if error is None:
        return ""
    return str(error)


def _as_int(value: object) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return 0
