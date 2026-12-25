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

"""ClaudeCLIDriver — spawns claude binary subprocess and parses stream-json output."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import sqlite3
import stat
import tempfile
import threading
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING, Any, override

from workflow_controller.core.auth_rotator.signal import LimitSignal
from workflow_controller.driver.authorization_history import (
    confirmed_authorizations,
    record_authorizations,
)
from workflow_controller.driver.claude._content import extract_user_message_blocks
from workflow_controller.driver.claude._permission import effective_permission_mode
from workflow_controller.driver.claude.events import tool_pair_events
from workflow_controller.driver.claude.lineage import ClaudeSubagentLineage
from workflow_controller.driver.cli_base import (
    CLIDriverBase,
    error_end_events,
    is_stderr_error_line,
    iter_reader_lines,
    kill_proc_group,
    spawn_failure_events,
)
from workflow_controller.driver.hooks import HookTarget
from workflow_controller.hooks.hook_config import HookConfigGenerator
from workflow_controller.hooks.server import HookServerStartupError
from workflow_controller.session.usage import context_input_tokens

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from datetime import datetime

    from workflow_controller.driver.cli_base import QueryOptions
    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext
    from workflow_controller.session.events import Event

logger = logging.getLogger(__name__)

# 收尾时排空 stderr 的上限：CLI 派生的分离孙进程可能持有 stderr 写端，管道永不
# EOF，`_drain_stderr` 会无限挂起。超过该值即带已收集到的 stderr 行继续收尾。
_STDERR_DRAIN_TIMEOUT_SECONDS = 5.0
_STDERR_LINE_LOG_CHARS = 300
_STDERR_TAIL_LINES = 20
_STDERR_STATUS_PREFIXES = (
    "Reading additional input from stdin...",
    "[cpx-cli]",
)


class ClaudeCLIExitError(RuntimeError):
    """Claude CLI ended unsuccessfully before completing the query."""


class ClaudeCLIDriver(CLIDriverBase):
    """Runs Claude via the `claude` CLI binary (subprocess)."""

    evaluation_default_model = "claude-sonnet-4-6"
    continues_turn_on_stop_block = True

    @classmethod
    @override
    def read_session(cls, ctx: TranscriptContext) -> list[RawInteraction]:
        """只读解析 Claude 会话日志。"""
        from workflow_controller.driver.claude.transcript import read_session

        return read_session(ctx)

    def __init__(
        self,
        *,
        permission_mode: str = "bypassPermissions",
        add_dirs: list[str] | None = None,
        resume: str | None = None,
        fork_session: bool = False,
        claude_bin: str = "claude",
        command_prefix: list[str] | None = None,
        for_provider_probe: bool = False,
    ) -> None:
        super().__init__(permission_mode=permission_mode)
        self._add_dirs: list[str] = add_dirs or []
        self._resume: str | None = resume
        self._fork_session: bool = fork_session
        self._claude_bin: str = claude_bin
        self._command_prefix: list[str] = command_prefix or []
        self._for_provider_probe = for_provider_probe

    @property
    def claude_bin(self) -> str:
        """本 driver 启动的 claude 可执行文件。"""
        return self._claude_bin

    @property
    def command_prefix(self) -> list[str]:
        """claude 子进程的命令前缀（如包装器/容器）。"""
        return self._command_prefix

    @property
    def permission_mode(self) -> str:
        """构造时给定的默认权限模式。"""
        return self._permission_mode

    @property
    def add_dirs(self) -> list[str]:
        """claude 查询可访问的附加目录。"""
        return self._add_dirs

    @property
    def resume_ref(self) -> str | None:
        """默认续接的 claude 会话 id。"""
        return self._resume

    @property
    def fork_session(self) -> bool:
        """续接时是否派生新会话而非原会话。"""
        return self._fork_session

    @staticmethod
    async def _notify_subagent_starts(
        line_bytes: bytes,
        lineage: ClaudeSubagentLineage,
        session_id: str,
        hooks: DriverHooks | None,
    ) -> None:
        if hooks is None or hooks.on_subagent_start is None:
            return
        for start in lineage.observe_raw(line_bytes):
            if start["agent_id"]:
                await hooks.on_subagent_start(session_id, start)

    @staticmethod
    @override
    def prepare_hook_validator(current: Callable[[], HookTarget | None]) -> Callable[[], bool]:
        """检查工作区的 HTTP hooks 仍指向当前服务。"""

        def validate() -> bool:
            """服务关闭或会话移除时拒绝执行。"""
            target = current()
            if target is None:
                return False
            generator = HookConfigGenerator(port=target.port, host=target.host)
            return generator.has_managed_hooks(target.project_dir)

        return validate

    def refresh_hooks(
        self,
        project_dir: Path,
        *,
        hook_server_active: bool,
        hook_server_host: str,
        hook_server_port: int,
    ) -> None:
        """Refresh Claude CLI HTTP hooks and require a live Hook Server."""
        if not hook_server_active:
            raise HookServerStartupError("Claude CLI session requires an active Hook Server")
        HookTarget(project_dir.resolve(), hook_server_host, hook_server_port).write_http_hooks()

    async def prepare_execution(
        self,
        project_dir: Path | None,
        *,
        provider_binding: SubscriptionBinding | None,
        env: dict[str, str],
        hooks: DriverHooks | None,
    ) -> None:
        """Prepare workspace trust when this execution needs project settings."""
        await super().prepare_execution(
            project_dir, provider_binding=provider_binding, env=env, hooks=hooks
        )
        await self._check_execution_requirements(
            project_dir, {**os.environ, **env}, hooks, prepare=True
        )

    async def _check_execution_requirements(
        self,
        workspace: Path | None,
        env: dict[str, str],
        hooks: DriverHooks | None,
        *,
        prepare: bool,
    ) -> None:
        """Check Claude's effective workspace trust and required managed hooks."""
        validator = hooks.runtime_hook_config_valid if hooks else None
        if validator is not None and (workspace is None or not validator()):
            raise ValueError("Claude CLI requires its managed hooks and an active Hook Server")
        if workspace is not None and (not self._for_provider_probe or validator is not None):
            await asyncio.to_thread(
                _check_claude_workspace,
                workspace.resolve(),
                env,
                validator is not None,
                prepare=prepare and not self._for_provider_probe,
            )

    @override
    async def _query_events(self, prompt: str, opts: QueryOptions) -> AsyncIterator[Event]:
        """执行一次 claude CLI 查询（stream-json 行解析见模块级函数）。"""
        iteration = opts.iteration
        session_id = opts.session_id
        cwd = opts.cwd
        proc_env = {**os.environ, **(opts.env or {})}
        bad_cwd_events = _cwd_missing_events(
            cwd, claude_bin=self._claude_bin, session_id=session_id, iteration=iteration
        )
        if bad_cwd_events is not None:
            for event in bad_cwd_events:
                yield event
            return
        args = _cli_query_args(prompt, opts, self)
        preexisting_children: set[str] = set()
        if self._resume and not self._fork_session and cwd:
            preexisting_children = set(_child_transcripts(cwd, self._resume, proc_env))

        try:
            await self._check_execution_requirements(
                Path(cwd) if cwd else None, proc_env, opts.hooks, prepare=False
            )
        except ValueError as exc:
            if not self._stop_event.is_set():
                for event in error_end_events(
                    str(exc), session_id=session_id, iteration=iteration, end_reason="error"
                ):
                    yield event
            return
        if self._stop_event.is_set():
            return

        proc, spawn_events = await self._spawn_cli_proc(args, opts, proc_env=proc_env)
        for event in spawn_events:
            yield event
        if proc is None:
            return

        self._proc = proc
        self._arm_cleanup(proc)

        async for event in self._run_cli_proc(
            proc, opts, proc_env=proc_env, preexisting_children=preexisting_children
        ):
            yield event

    async def _spawn_cli_proc(
        self,
        args: list[str],
        opts: QueryOptions,
        *,
        proc_env: dict[str, str],
    ) -> tuple[asyncio.subprocess.Process | None, list[Event]]:
        """spawn claude 子进程；失败时返回 (None, 失败事件对)。"""
        try:
            return await self._spawn_proc(args, env=proc_env, cwd=opts.cwd), []
        except OSError as e:
            return None, spawn_failure_events(
                e,
                args=args,
                default_command=self._claude_bin,
                command_prefix=self._command_prefix,
                log_label="claude CLI",
                session_id=opts.session_id,
                iteration=opts.iteration,
                end_reason="internal_error",
            )

    async def _run_cli_proc(
        self,
        proc: asyncio.subprocess.Process,
        opts: QueryOptions,
        *,
        proc_env: dict[str, str],
        preexisting_children: set[str],
    ) -> AsyncIterator[Event]:
        """消费 claude CLI stdout 事件流并收尾（退出码校验、异常与清理路径）。"""
        iteration = opts.iteration
        session_id = opts.session_id
        run_state: dict[str, Any] = {"native_id": "", "result_received": False}
        try:
            self._start_stderr_and_poller(
                proc,
                opts,
                proc_env=proc_env,
                run_state=run_state,
                preexisting_children=preexisting_children,
            )
            async for event in self._stream_cli_lines(
                proc, session_id, iteration, run_state, opts.hooks
            ):
                yield event
            yield await self._await_cli_exit(
                proc, run_state, session_id=session_id, iteration=iteration
            )
        except asyncio.CancelledError:
            kill_proc_group(proc)
            raise
        except ClaudeCLIExitError:
            raise
        except Exception:
            logger.exception("CLI driver query error session=%s", session_id)
            kill_proc_group(proc)
            # 异常路径收尾标记：事件流消费者（如前端拓扑归档）依赖
            # iteration_end 判定 query 边界；不进 finally（aclose 风险）。
            for event in error_end_events(
                "CLI driver internal error",
                session_id=session_id,
                iteration=iteration,
                end_reason="internal_error",
            ):
                yield event
        finally:
            await self._teardown_cli_proc(proc, run_state.get("child_poller"))

    async def _stream_cli_lines(
        self,
        proc: asyncio.subprocess.Process,
        session_id: str,
        iteration: int,
        run_state: dict[str, Any],
        hooks: DriverHooks | None,
    ) -> AsyncIterator[Event]:
        """分块读 stdout 逐行转事件并补充子代理父级。"""
        from workflow_controller.session.events import EventType

        if proc.stdout is None:
            raise RuntimeError("claude 子进程 stdout 未创建")
        usage_tracker: dict[str, Any] = {}
        lineage = ClaudeSubagentLineage()
        async for line_bytes in iter_reader_lines(proc.stdout):
            if self._stop_event.is_set():
                return
            await self._notify_subagent_starts(line_bytes, lineage, session_id, hooks)
            for event in _line_events(line_bytes, session_id, iteration, usage_tracker):
                if event.event_type == EventType.ITERATION_START and event.data.get("session_id"):
                    run_state["native_id"] = event.data["session_id"]
                    run_state["id_ready"].set()
                if event.event_type == EventType.STEP_FINISH and not event.data.get("is_error"):
                    run_state["result_received"] = True
                yield event

    def _start_stderr_and_poller(
        self,
        proc: asyncio.subprocess.Process,
        opts: QueryOptions,
        *,
        proc_env: dict[str, str],
        run_state: dict[str, Any],
        preexisting_children: set[str],
    ) -> None:
        """关 stdin、起 stderr 泵与子代理轮询；产物写入 run_state 供后续阶段使用。"""
        if proc.stdin is None:
            raise RuntimeError("claude 子进程 stdin 未创建")
        proc.stdin.close()
        run_state["stderr_lines"] = deque(maxlen=_STDERR_TAIL_LINES)
        run_state["stderr_error_lines"] = deque(maxlen=_STDERR_TAIL_LINES)
        self._stderr_task = asyncio.ensure_future(
            _drain_stderr(
                proc,
                run_state["stderr_lines"],
                run_state["stderr_error_lines"],
            )
        )
        id_ready = asyncio.Event()
        run_state["id_ready"] = id_ready
        run_state["child_poller"] = _start_child_poller(
            opts.hooks,
            opts.cwd or os.getcwd(),
            proc_env,
            id_ready,
            lambda: str(run_state["native_id"]),
            preexisting_children,
        )

    async def _await_cli_exit(
        self,
        proc: asyncio.subprocess.Process,
        run_state: dict[str, Any],
        *,
        session_id: str,
        iteration: int,
    ) -> Event:
        """等 CLI 退出并排空 stderr；非零退出且无成功 result 时抛 ClaudeCLIExitError。"""
        from workflow_controller.session.events import Event, EventType

        try:
            await asyncio.wait_for(proc.wait(), timeout=5.0)
        except TimeoutError:
            kill_proc_group(proc)
            await proc.wait()
        if self._stderr_task is not None:
            try:
                await asyncio.wait_for(
                    self._stderr_task,
                    timeout=_STDERR_DRAIN_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                # stderr 管道被分离的孙进程持有写端时不会 EOF：超时放弃，
                # 带着已收集到的 stderr 行继续收尾，避免 query 挂死。
                self._stderr_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._stderr_task
        # 已产出「成功」result 行的工作视为完成：CLI 慢退被 SIGKILL（code -9）不算失败，
        # 否则「工作实际已完成」的会话会被误报为失败。error 子类型的 result 行不视为
        # 完成——CLI 产出 error result 后非零退出仍上报退出码，不吞掉失败详情。
        if proc.returncode and not self._stop_event.is_set() and not run_state["result_received"]:
            reason = _stderr_error_reason(
                run_state["stderr_lines"], run_state["stderr_error_lines"]
            )
            raise ClaudeCLIExitError(f"Claude CLI exited with code {proc.returncode}: {reason}")
        return Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.ITERATION_END,
            data={"reason": "proc_exit"},
        )

    async def _teardown_cli_proc(
        self,
        proc: asyncio.subprocess.Process,
        child_poller: asyncio.Task[None] | None,
    ) -> None:
        """query 收尾：停 poller 与 stderr 泵标记，击杀进程组并解除清理钩子。"""
        if child_poller is not None:
            child_poller.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await child_poller
        self._stderr_task = None
        kill_proc_group(proc)
        self._disarm_cleanup()
        self._proc = None


def _build_args(
    *,
    bin_path: str,
    prompt: str,
    model: str,
    cwd: str | None,
    command_prefix: list[str] | None = None,
    max_turns: int | None,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    permission_mode: str,
    add_dirs: list[str],
    resume: str | None,
    fork_session: bool = False,
    system_prompt: str = "",
) -> list[str]:
    args = [
        *(command_prefix or []),
        bin_path,
        "-p",
        prompt,
        "--output-format",
        "stream-json",
        "--verbose",
        "--permission-mode",
        permission_mode,
    ]
    if model:
        args.extend(["--model", model])
    if cwd:
        args.extend(["--add-dir", cwd])
    for d in add_dirs:
        if d and d != cwd:
            args.extend(["--add-dir", d])
    if max_turns:
        args.extend(["--max-turns", str(max_turns)])
    if allowed_tools:
        args.extend(["--allowed-tools", ",".join(allowed_tools)])
    if disallowed_tools:
        args.extend(["--disallowed-tools", ",".join(disallowed_tools)])
    if resume:
        args.extend(["--resume", resume])
    if fork_session:
        args.append("--fork-session")
    if system_prompt:
        args.extend(["--system-prompt", system_prompt])
    return args


def _cli_query_args(prompt: str, opts: QueryOptions, driver: ClaudeCLIDriver) -> list[str]:
    """装配一次 claude CLI 查询的 argv（权限模式与模型/目录旗标规整）。"""
    (
        _iteration,
        _session_id,
        model,
        cwd,
        max_turns,
        allowed_tools,
        disallowed_tools,
        permission_mode,
        _env,
        _hooks,
        system_prompt,
    ) = opts[:11]
    args = _build_args(
        bin_path=driver.claude_bin,
        prompt=prompt,
        command_prefix=driver.command_prefix,
        model=model,
        cwd=cwd,
        max_turns=max_turns,
        allowed_tools=allowed_tools,
        disallowed_tools=disallowed_tools,
        permission_mode=effective_permission_mode(permission_mode or driver.permission_mode),
        add_dirs=driver.add_dirs,
        resume=driver.resume_ref,
        fork_session=driver.fork_session,
        system_prompt=system_prompt,
    )
    if opts.hooks is not None and opts.hooks.on_pre_tool_use is not None:
        # stdio 只满足 Claude Code 对 AUQ 可见性的 prompt-surface 判定；Axcor
        # 不实现 stdio 控制协议，原生 AUQ 不经该管道执行，答复仍走 HTTP PreToolUse。
        args.extend(["--permission-prompt-tool", "stdio"])
    return args


def _cwd_missing_events(
    cwd: str | None,
    *,
    claude_bin: str,
    session_id: str,
    iteration: int,
) -> list[Event] | None:
    """cwd 不存在时的 ERROR + ITERATION_END 事件对；cwd 有效返回 None。"""
    if not (cwd and not os.path.isdir(cwd)):
        return None
    logger.error("Session cwd does not exist: %s (bin=%s)", cwd, claude_bin)
    return error_end_events(
        f"project directory not found: {cwd}",
        session_id=session_id,
        iteration=iteration,
        end_reason="internal_error",
    )


_WORKSPACE_TRUST_LOCK = threading.Lock()
_WORKSPACE_PERMISSION = "workspaceTrust"
# 项目级设置里任一非空即要求工作区受信的键
_PROJECT_REQUIREMENT_KEYS = (
    "env",
    "permissions",
    "mcpServers",
    "enabledMcpjsonServers",
    "enableAllProjectMcpServers",
)


def _read_claude_json(path: Path) -> dict[str, Any]:
    """Load a Claude configuration object, distinguishing absent and invalid files."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"{path.name} must contain a JSON object")
    return data


def _claude_workspace_is_trusted(workspace: Path, projects: dict[str, Any]) -> bool:
    """Find an accepted trust entry without crossing the nearest Git worktree root."""
    for path in (workspace, *workspace.parents):
        entry = projects.get(str(path), {})
        if not isinstance(entry, dict):
            raise ValueError("Claude CLI workspace trust entry is invalid")
        if entry.get("hasTrustDialogAccepted") is True:
            return True
        if (path / ".git").exists():
            break
    return False


def _claude_config_locations(workspace: Path, env: dict[str, str]) -> tuple[Path, Path, Path]:
    """Resolve the config directory, settings directory and trust config file."""
    home = Path(env.get("HOME") or Path.home())
    config_dir_override = env.get("CLAUDE_CONFIG_DIR")
    config_dir = (
        (workspace / Path(config_dir_override).expanduser()).resolve()
        if config_dir_override
        else home.resolve()
    )
    settings_dir = config_dir if config_dir_override else config_dir / ".claude"
    return config_dir, settings_dir, config_dir / ".claude.json"


def _has_project_requirements(settings: list[dict[str, Any]], workspace: Path) -> bool:
    """Whether any project settings file declares environment, permission or MCP requirements."""
    for entry in settings:
        for key in _PROJECT_REQUIREMENT_KEYS:
            if entry.get(key):
                return True
    return bool(_read_claude_json(workspace / ".mcp.json").get("mcpServers"))


def _workspace_needs_trust(workspace: Path, settings_dir: Path, managed_hooks: bool) -> bool:
    """Whether project hooks or project-scoped settings require an accepted trust entry."""
    settings = [
        _read_claude_json(workspace / ".claude" / name)
        for name in ("settings.json", "settings.local.json")
    ]
    requires_hooks = managed_hooks or any(entry.get("hooks") for entry in settings)
    has_project_requirements = _has_project_requirements(settings, workspace)
    if not requires_hooks:
        return has_project_requirements
    settings.append(_read_claude_json(settings_dir / "settings.json"))
    if any(entry.get("disableAllHooks") is True for entry in settings):
        raise ValueError("Claude CLI project hooks are disabled")
    return True


def _check_claude_workspace(
    workspace: Path, env: dict[str, str], managed_hooks: bool, *, prepare: bool
) -> None:
    """Check workspace trust and apply a permitted first grant during preparation."""
    config_dir, settings_dir, config = _claude_config_locations(workspace, env)
    try:
        with _WORKSPACE_TRUST_LOCK:
            if not _workspace_needs_trust(workspace, settings_dir, managed_hooks):
                return
            data = _read_claude_json(config)
            projects = data.setdefault("projects", {})
            if not isinstance(projects, dict):
                raise ValueError("Claude CLI workspace trust configuration is invalid")
            trusted = _claude_workspace_is_trusted(workspace, projects)
            if prepare:
                _grant_workspace_trust(
                    config,
                    data,
                    projects,
                    config_dir=config_dir,
                    workspace=workspace,
                    trusted=trusted,
                )
            elif not trusted:
                raise ValueError("Claude CLI workspace trust is required")
    except (OSError, sqlite3.Error, UnicodeError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise ValueError("Could not read or prepare Claude CLI workspace trust") from exc


def _grant_workspace_trust(
    config: Path,
    data: dict[str, Any],
    projects: dict[str, Any],
    *,
    config_dir: Path,
    workspace: Path,
    trusted: bool,
) -> None:
    """Preparation path: apply a permitted first grant and remember the confirmation."""
    known = confirmed_authorizations(config_dir, "claude_cli", workspace)
    if not trusted:
        if _WORKSPACE_PERMISSION in known:
            raise ValueError("Claude CLI workspace trust was removed")
        projects.setdefault(str(workspace), {})["hasTrustDialogAccepted"] = True
        _atomic_write_json(config, data)
        _require_written_trust(config, workspace)
    if _WORKSPACE_PERMISSION not in known:
        record_authorizations(config_dir, "claude_cli", workspace, (_WORKSPACE_PERMISSION,))


def _require_written_trust(config: Path, workspace: Path) -> None:
    """Re-read the trust config and fail unless the workspace entry is now accepted."""
    written = _read_claude_json(config).get("projects")
    written_entry = written.get(str(workspace)) if isinstance(written, dict) else None
    if (
        not isinstance(written_entry, dict)
        or written_entry.get("hasTrustDialogAccepted") is not True
    ):
        raise ValueError("Claude CLI workspace trust could not be verified after writing")


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    """同目录临时文件 + os.replace 原子写 JSON，保留原文件权限。"""
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        mode = 0o600
    # 相对 CLAUDE_CONFIG_DIR 拼进 workspace 时，配置目录可能尚未创建
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".claude.json.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


async def _drain_stderr(
    proc: asyncio.subprocess.Process,
    lines: deque[str],
    error_lines: deque[str],
) -> None:
    """泵干 claude stderr：状态/普通行降 debug，错误行告警并优先保留。"""
    try:
        if proc.stderr is None:
            raise RuntimeError("claude 子进程 stderr 未创建")
        # 与 stdout 一致的分块切行，避免 LimitOverrunError 提前终止 drain。
        async for line_bytes in iter_reader_lines(proc.stderr):
            _log_stderr_line(line_bytes, lines, error_lines)
    except Exception:
        logger.debug("stderr drain ended", exc_info=True)


def _log_stderr_line(
    line_bytes: bytes,
    lines: deque[str],
    error_lines: deque[str],
) -> None:
    line = line_bytes.decode("utf-8", errors="replace").strip()
    if not line:
        return
    if is_stderr_error_line(line):
        bounded_line = line[:_STDERR_LINE_LOG_CHARS]
        error_lines.append(bounded_line)
        logger.error("claude stderr: %s", bounded_line)
    elif line.startswith(_STDERR_STATUS_PREFIXES):
        bounded_line = line[:_STDERR_LINE_LOG_CHARS]
        lines.append(bounded_line)
        logger.debug("claude stderr: %s", bounded_line)
    else:
        bounded_line = line[:_STDERR_LINE_LOG_CHARS]
        lines.append(bounded_line)
        logger.debug("claude stderr: %s", bounded_line)


def _stderr_error_reason(lines: deque[str], error_lines: deque[str]) -> str:
    """错误行优先，避免长段噪声把真实异常挤出退出详情。"""
    return next(
        (
            line
            for line in [*reversed(error_lines), *reversed(lines)]
            if "SessionEnd hook" not in line
        ),
        "no error detail from Claude CLI",
    )


def _child_transcripts(cwd: str, parent_id: str, env: dict[str, str]) -> dict[str, Path]:
    project = str(Path(cwd).resolve()).replace("/", "-")
    projects = Path(env.get("HOME") or Path.home()) / ".claude" / "projects"
    directory = projects / project / parent_id / "subagents"
    if not directory.is_dir():
        directory = next(projects.glob(f"*/{parent_id}/subagents"), directory)
    try:
        return {
            path.stem.removeprefix("agent-"): path
            for path in directory.glob("agent-*.jsonl")
            if path.is_file()
        }
    except OSError:
        return {}


def _child_transcript_complete(path: Path) -> bool:
    try:
        with path.open("rb") as stream:
            size = stream.seek(0, 2)
            stream.seek(max(size - 64 * 1024, 0))
            lines = stream.read().decode("utf-8", errors="replace").splitlines()
    except OSError:
        return False
    for line in reversed(lines):
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("type") == "assistant":
            return (row.get("message") or {}).get("stop_reason") == "end_turn"
    return False


def _child_agent_type(path: Path) -> str:
    try:
        with path.open("rb") as stream:
            lines = stream.read(64 * 1024).decode("utf-8", errors="replace").splitlines()
    except OSError:
        return "general-purpose"
    for line in lines:
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        value = row.get("attributionAgent")
        if isinstance(value, str) and value:
            return value
    return "general-purpose"


def _start_child_poller(
    hooks: DriverHooks | None,
    cwd: str,
    proc_env: dict[str, str],
    id_ready: asyncio.Event,
    get_native_id: Callable[[], str],
    preexisting_children: set[str],
) -> asyncio.Task[None] | None:
    """hooks 挂了子代理回调时启动 CLI 子代理轮询任务，否则返回 None。"""
    if not (hooks and (hooks.on_subagent_start or hooks.on_subagent_stop)):
        return None
    return asyncio.create_task(
        _poll_cli_subagents(
            hooks,
            cwd,
            proc_env,
            id_ready,
            get_native_id,
            preexisting_children,
        )
    )


async def _poll_cli_children(
    hooks: DriverHooks,
    paths: dict[str, Path],
    preexisting: set[str],
    started: set[str],
    stopped: set[str],
    agent_types: dict[str, str],
) -> None:
    """一轮 transcript 扫描：跳过 resume 前已存在的子进程，其余逐个推进。"""
    for agent_id, path in paths.items():
        if agent_id in preexisting:
            continue
        await _poll_cli_child_agent(hooks, agent_id, path, started, stopped, agent_types)


async def _poll_cli_subagents(
    hooks: DriverHooks,
    cwd: str,
    env: dict[str, str],
    id_ready: asyncio.Event,
    get_parent_id: Any,
    preexisting: set[str],
) -> None:
    await id_ready.wait()
    parent_id = get_parent_id()
    started: set[str] = set()
    stopped: set[str] = set()
    agent_types: dict[str, str] = {}
    try:
        while True:
            paths = await asyncio.to_thread(_child_transcripts, cwd, parent_id, env)
            await _poll_cli_children(hooks, paths, preexisting, started, stopped, agent_types)
            await asyncio.sleep(0.4)
    finally:
        await _fire_interrupted_stops(hooks, started, stopped, agent_types)


async def _poll_cli_child_agent(
    hooks: DriverHooks,
    agent_id: str,
    path: Path,
    started: set[str],
    stopped: set[str],
    agent_types: dict[str, str],
) -> None:
    """单个 CLI 子代理的一轮轮询：未见过的发 start，transcript 完成的发 stop。"""
    from workflow_controller.core._subagent import summarize_subagent_transcript

    if agent_id not in started:
        started.add(agent_id)
        agent_types[agent_id] = await asyncio.to_thread(_child_agent_type, path)
        if hooks.on_subagent_start:
            await hooks.on_subagent_start(
                hooks.session_id,
                {
                    "agent_id": agent_id,
                    "agent_type": agent_types[agent_id],
                },
            )
    elif agent_types[agent_id] == "general-purpose":
        discovered = await asyncio.to_thread(_child_agent_type, path)
        if discovered != "general-purpose":
            agent_types[agent_id] = discovered
            if hooks.on_subagent_start:
                await hooks.on_subagent_start(
                    hooks.session_id,
                    {"agent_id": agent_id, "agent_type": discovered},
                )
    if agent_id not in stopped and await asyncio.to_thread(_child_transcript_complete, path):
        stopped.add(agent_id)
        if hooks.on_subagent_stop:
            total_tokens, content = await asyncio.to_thread(
                summarize_subagent_transcript,
                str(path),
            )
            await hooks.on_subagent_stop(
                hooks.session_id,
                {
                    "agent_id": agent_id,
                    "agent_type": agent_types[agent_id],
                    "total_tokens": total_tokens,
                    "content": content,
                },
            )


async def _fire_interrupted_stops(
    hooks: DriverHooks,
    started: set[str],
    stopped: set[str],
    agent_types: dict[str, str],
) -> None:
    """主会话中断后在途子代理补发 interrupted stop（见 _poll_cli_subagents）。"""
    # 主会话被暂停/停止/崩溃时本 poller 被 cancel，仍在途的子代理收不到
    # end_turn 的 stop；这里补发 interrupted stop，避免 SubagentTracker
    # 永久滞留（阻塞单交接路径与 on_stop_hook 的 pending 判定）。
    if hooks.on_subagent_stop is None:
        return
    for agent_id in sorted(started - stopped):
        try:
            await hooks.on_subagent_stop(
                hooks.session_id,
                {
                    "agent_id": agent_id,
                    "agent_type": agent_types[agent_id],
                    "status": "interrupted",
                    "total_tokens": 0,
                    "content": "主会话中断时子代理仍在途",
                },
            )
        except Exception:
            logger.exception("subagent interrupted stop failed for %s", agent_id)


# ── JSON line → Event conversion (module-level, driver-internal) ───────────


def _line_events(
    line_bytes: bytes, session_id: str, iteration: int, usage_tracker: dict[str, Any] | None = None
) -> list[Event]:
    """Decode one stdout line and convert it to events (empty line → [])."""
    line = line_bytes.decode("utf-8", errors="replace").strip()
    if not line:
        return []
    return _cli_line_to_events(line, session_id, iteration, usage_tracker)


def _cli_line_to_events(
    line: str, session_id: str, iteration: int, usage_tracker: dict[str, Any] | None = None
) -> list[Event]:
    try:
        data = json.loads(line)
    except json.JSONDecodeError:
        logger.debug("CLI driver: failed to parse JSON line: %s", line[:200])
        return []

    if not isinstance(data, dict):
        return []

    msg_type = data.get("type", "")

    if msg_type == "assistant":
        from workflow_controller.session.events import Event, EventType

        events = _parse_assistant(data, session_id, iteration)
        msg = data.get("message") or {}
        # 子代理消息（sidechain）不代表主会话占用；无效读数不覆盖上一个有效快照
        msg_usage = msg.get("usage")
        if not data.get("parent_tool_use_id") and context_input_tokens(msg_usage) is not None:
            if usage_tracker is not None:
                usage_tracker["usage"] = dict(msg_usage)
            events.append(
                Event.create(
                    session_id=session_id,
                    iteration=iteration,
                    event_type=EventType.CONTEXT_USAGE,
                    data={"context_usage": dict(msg_usage), "model": msg.get("model", "")},
                )
            )
        return events
    if msg_type == "system":
        return [_parse_system(data, session_id, iteration)]
    if msg_type == "result":
        return _parse_result(
            data,
            session_id,
            iteration,
            context_usage=usage_tracker.get("usage") if usage_tracker else None,
        )
    if msg_type == "user":
        return [_parse_user(data, session_id, iteration)]
    if msg_type == "rate_limit_event":
        return [_parse_rate_limit(data, session_id, iteration)]
    return []


def _parse_assistant(data: dict[str, Any], session_id: str, iteration: int) -> list[Event]:
    from workflow_controller.session.events import Event, EventType

    msg = data.get("message", {})
    msg_blocks: list[dict[str, Any]] = []
    tool_uses: dict[str, dict[str, Any]] = {}
    tool_results: dict[str, dict[str, Any]] = {}
    for b in msg.get("content", []):
        bt = b.get("type", "")
        if bt == "text":
            text = b.get("text", "")
            if text.strip():
                msg_blocks.append({"type": "text", "text": text})
        elif bt == "tool_use":
            block = {
                "type": "tool_use",
                "id": b.get("id", ""),
                "name": b.get("name", ""),
                "input": b.get("input", {}),
            }
            tool_uses[block["id"]] = block
        elif bt == "tool_result":
            block = {
                "type": "tool_result",
                "tool_use_id": b.get("tool_use_id", ""),
                "content": b.get("content"),
                "is_error": b.get("is_error", False),
            }
            tool_results[block["tool_use_id"]] = block
        elif bt == "thinking":
            thinking = b.get("thinking", "")
            if thinking.strip():
                msg_blocks.append({"type": "thinking", "thinking": thinking})
    events: list[Event] = []
    if msg_blocks:
        events.append(
            Event.create(
                session_id=session_id,
                iteration=iteration,
                event_type=EventType.ASSISTANT_MESSAGE,
                data={"content": msg_blocks, "model": msg.get("model", "")},
            )
        )
    return events + tool_pair_events(
        tool_uses, tool_results, session_id=session_id, iteration=iteration
    )


def _parse_system(data: dict[str, Any], session_id: str, iteration: int) -> Event:
    from workflow_controller.session.events import Event, EventType

    # CLI stdout `type=system` 行按 subtype 分流：
    # - subtype=init（带 session_id 的起始消息）→ ITERATION_START（resume 前置，
    #   _register_session observe 此类型存 native_session_id）
    # - 其余（thinking_tokens 等纯展示性 system 消息）→ NOTIFICATION 拋余桶
    subtype = data.get("subtype", "")
    if subtype == "init" and data.get("session_id"):
        return Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.ITERATION_START,
            data=dict(data),
        )
    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.NOTIFICATION,
        data=dict(data),
    )


def _parse_result(
    data: dict[str, Any],
    session_id: str,
    iteration: int,
    context_usage: dict[str, Any] | None = None,
) -> list[Event]:
    from workflow_controller.session.events import Event, EventType

    sf_data = {
        "session_id": data.get("session_id", ""),
        "duration_ms": data.get("duration_ms", 0),
        "num_turns": data.get("num_turns", 0),
        "total_cost_usd": float(data.get("total_cost_usd", 0) or 0),
        "is_error": data.get("is_error", False),
        "usage": data.get("usage", {}),
        "context_usage": context_usage or data.get("usage", {}),
        "modelUsage": data.get("modelUsage", {}),
    }
    return [
        Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.STEP_FINISH,
            data=sf_data,
        ),
    ]


def _parse_user(data: dict[str, Any], session_id: str, iteration: int) -> Event:
    from workflow_controller.session.events import Event, EventType

    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.USER_MESSAGE,
        data={"content": extract_user_message_blocks(data.get("message", {}).get("content", []))},
    )


def _parse_rate_limit(data: dict[str, Any], session_id: str, iteration: int) -> Event:
    from workflow_controller.session.events import Event, EventType

    info = data.get("rate_limit_info", {})
    limit_signal = _build_signal_from_rate_limit_info(info)
    return Event.create(
        session_id=session_id,
        iteration=iteration,
        event_type=EventType.RATE_LIMIT,
        data=limit_signal.to_event_data(raw=info),
    )


def _build_signal_from_rate_limit_info(info: dict[str, Any]) -> LimitSignal:
    """Translate a claude_cli structured `rate_limit_info` payload into a
    signal. Field names mirror the Anthropic CLI rate_limit_event line:
    `status` ∈ {allowed, allowed_warning, rejected, …}, `rateLimitType` ∈
    {five_hour, seven_day}, `resetsAt` (epoch s), `utilization` (0..1).

    The utilization-warn threshold is enforced in the detector (policy), so
    any allowed_warning becomes kind=warning; the detector drops low-util
    ones. Unknown `status`/`rateLimitType` map to unknown / 5h-fallback
    matching the prior detector behavior.
    """
    from datetime import UTC, datetime

    status = info.get("status")
    rate_limit_type = info.get("rateLimitType")
    resets_at_epoch = info.get("resetsAt")
    utilization = info.get("utilization")

    reset_dt = datetime.fromtimestamp(resets_at_epoch, tz=UTC) if resets_at_epoch else None

    if status == "allowed":
        return LimitSignal(
            kind="allowed",
            scope=rate_limit_type or None,
            reset_at=reset_dt,
            utilization=utilization,
            source="cli:rate_limit_event:allowed",
        )
    if status == "allowed_warning":
        return LimitSignal(
            kind="warning",
            scope=rate_limit_type or "unknown",
            reset_at=reset_dt,
            utilization=utilization,
            source="cli:rate_limit_event:allowed_warning",
        )
    if status == "rejected":
        return _rejected_signal(rate_limit_type, reset_dt, utilization)
    return LimitSignal(
        kind="unknown",
        scope=rate_limit_type,
        reset_at=reset_dt,
        utilization=utilization,
        source=f"cli:rate_limit_event:{status}",
    )


def _rejected_signal(
    rate_limit_type: Any,
    reset_dt: datetime | None,
    utilization: Any,
) -> LimitSignal:
    """rejected 状态按 rateLimitType 分流（seven_day→weekly，未知按 5h 回退）。"""
    if rate_limit_type == "seven_day":
        return LimitSignal(
            kind="rejected",
            scope="weekly",
            reset_at=None,
            utilization=utilization,
            source="cli:rate_limit_event:rejected:seven_day",
        )
    if rate_limit_type == "five_hour":
        return LimitSignal(
            kind="rejected",
            scope="5h",
            reset_at=reset_dt,
            utilization=utilization,
            source="cli:rate_limit_event:rejected:five_hour",
        )
    return LimitSignal(  # unknown rateLimitType — treat as 5h (prior fallback)
        kind="rejected",
        scope="5h",
        reset_at=reset_dt,
        utilization=utilization,
        source=f"cli:rate_limit_event:rejected:{rate_limit_type}",
    )
