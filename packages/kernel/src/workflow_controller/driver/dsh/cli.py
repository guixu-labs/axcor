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

"""DshDriver — runs Workflow Controller sessions through DSH headless JSON mode."""

from __future__ import annotations

__all__ = ["DshDriver"]

import asyncio
import contextlib
import json
import logging
import os
import shutil
import tempfile
from collections import deque
from pathlib import Path
from typing import TYPE_CHECKING, Any, override

import yaml

from workflow_controller.driver.cli_base import (
    CLIDriverBase,
    QueryOptions,
    drain_proc_stderr,
    error_end_events,
    iter_proc_line_batches,
    kill_proc_group,
    spawn_failure_events,
)
from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder
from workflow_controller.session.events import (
    Event,
    EventType,
    extract_tool_arg,
    extract_tool_error,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from workflow_controller.driver.provider_env_builder import ProviderSettings

logger = logging.getLogger(__name__)

_DEFAULT_PROVIDER = "deepseek-official"
_DEFAULT_MODEL = "deepseek-flash"
_PROFILE = "headless"
_DSH_ENV_KEYS = ("DEEPSEEK_API_KEY", "DEEPSEEK_BASE_URL", "DEEPSEEK_MODEL")
_DSH_DEPENDENCY_HINT = (
    "DSH runtime requires the deepseek-harness-runtime-bin package; "
    "install workflow-controller-kernel[dsh] or put `dsh` on PATH"
)
_PERMISSION_MODES = {
    "": None,
    "bypassPermissions": "danger-full-access",
    "read-only": "read-only",
    "plan": "read-only",
    "workspace-write": "workspace-write",
    "default": "workspace-write",
    "acceptEdits": "workspace-write",
    "danger-full-access": "danger-full-access",
}


def _filter_dsh_env(env: dict[str, str]) -> dict[str, str]:
    """Keep the provider variables explicitly allowed into DSH queries."""
    return {key: str(env[key]) for key in _DSH_ENV_KEYS if env.get(key)}


class _DshProviderEnvBuilder(ProviderEnvBuilder):
    """Map WFC provider settings onto DSH's DeepSeek environment."""

    @staticmethod
    def apply_provider_settings(env: dict[str, str], settings: ProviderSettings) -> dict[str, str]:
        """Overlay the selected provider credential, endpoint, and model."""
        if not settings.key:
            return env
        env["DEEPSEEK_API_KEY"] = settings.key
        if base_url := settings.base_url or settings.default_url:
            env["DEEPSEEK_BASE_URL"] = base_url
        if model := settings.model or settings.default_model:
            env["DEEPSEEK_MODEL"] = model
        return env

    @staticmethod
    def _select_model(model: str, env: dict[str, str], host_env: dict[str, str]) -> str:
        """Fall back to the selected DSH provider model."""
        return model or env.get("DEEPSEEK_MODEL", "") or host_env.get("DEEPSEEK_MODEL", "")

    def prepare_model_and_env(
        self,
        requested_model: str,
        *,
        settings: ProviderSettings | None,
        host_env: dict[str, str],
        env_overrides: dict[str, str] | None = None,
        for_provider_probe: bool = False,
    ) -> tuple[str, dict[str, str]]:
        """Prepare the model and DSH provider variables for one query."""
        env = self.apply_provider_settings(dict(host_env), settings) if settings is not None else {}
        filtered = _filter_dsh_env(env)
        if for_provider_probe:
            return self._select_model(requested_model, filtered, host_env), filtered
        return self._select_model(requested_model, filtered, host_env), {
            **filtered,
            **(env_overrides or {}),
        }


def _usage_payload(usage: object) -> dict[str, Any]:
    """Convert headless camelCase usage into the existing WFC usage shape."""
    raw = usage if isinstance(usage, dict) else {}
    if not raw:
        return {}
    converted = {
        "input_tokens": raw.get("inputTokens", 0),
        "output_tokens": raw.get("outputTokens", 0),
    }
    optional = {
        "total_tokens": "totalTokens",
        "cache_read_input_tokens": "cacheReadTokens",
        "cache_creation_input_tokens": "cacheWriteTokens",
    }
    for target, source in optional.items():
        if raw.get(source) is not None:
            converted[target] = raw[source]
    return converted


def _error_text(value: object) -> str:
    """Render a structured or scalar headless error for existing ERROR data."""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        reason = value.get("reason") or value.get("message") or value.get("code")
        if reason:
            return str(reason)
    return json.dumps(value, ensure_ascii=False)


class _HeadlessEventMapper:
    """Translate DSH headless NDJSON events into existing WFC Events."""

    def __init__(self, *, session_id: str, iteration: int, model: str) -> None:
        self._session_id = session_id
        self._iteration = iteration
        self._model = model
        self._dsh_session_id = ""
        self._iteration_started = False
        self._iteration_ended = False
        self._error_emitted = False
        self._assistant_text_seen = False
        self._tool_calls: dict[str, str] = {}

    @property
    def dsh_session_id(self) -> str:
        """Latest DSH Session id reported by the headless stream."""
        return self._dsh_session_id

    @property
    def iteration_ended(self) -> bool:
        """Whether the stream already emitted an iteration end."""
        return self._iteration_ended

    def map_line(self, line: str) -> list[Event]:
        """Decode and validate one headless event."""
        payload = json.loads(line)
        if not isinstance(payload, dict):
            raise ValueError("event must be a JSON object")
        return self.map_event(payload)

    def map_event(self, payload: dict[str, Any]) -> list[Event]:
        """Map one headless JSON event to zero or more WFC events."""
        event_type = str(payload.get("type") or "")
        if event_type == "session":
            return self._session_event(payload)
        if event_type == "text":
            return self._text_event(payload, thinking=False)
        if event_type == "thinking":
            return self._text_event(payload, thinking=True)
        if event_type == "tool_call":
            return self._tool_call_events(payload)
        if event_type == "tool_result":
            return self._tool_result_events(payload)
        if event_type == "status":
            return self._status_events(payload)
        if event_type == "final":
            return self._final_events(payload)
        if event_type == "error":
            return self._terminal_error(str(payload.get("message") or "DSH headless error"))
        return []

    def protocol_error(self, error: BaseException) -> list[Event]:
        """Return terminal WFC events for a malformed headless stream."""
        return self._terminal_error(f"DSH headless protocol error: {error}")

    def _session_event(self, payload: dict[str, Any]) -> list[Event]:
        session_id = str(payload.get("sessionId") or "")
        if not session_id:
            raise ValueError("DSH headless protocol error: session event is missing sessionId")
        self._dsh_session_id = session_id
        if self._iteration_started:
            return []
        self._iteration_started = True
        return [
            self._event(
                EventType.ITERATION_START,
                {
                    "subtype": "dsh_headless",
                    "session_id": session_id,
                    "model": self._model,
                    "cwd": str(payload.get("cwd") or ""),
                },
            )
        ]

    def _text_event(self, payload: dict[str, Any], *, thinking: bool) -> list[Event]:
        text = str(payload.get("text") or "")
        if not text:
            return []
        if thinking:
            block = {"type": "thinking", "thinking": text}
        else:
            self._assistant_text_seen = True
            block = {"type": "text", "text": text}
        return [
            self._event(
                EventType.ASSISTANT_MESSAGE,
                {"content": [block], "model": self._model},
            )
        ]

    def _tool_call_events(self, payload: dict[str, Any]) -> list[Event]:
        call_id = str(payload.get("callId") or "")
        if not call_id:
            raise ValueError("DSH headless protocol error: tool_call is missing callId")
        name = str(payload.get("tool") or "")
        tool_input = payload.get("input", {})
        if not isinstance(tool_input, dict):
            tool_input = {} if tool_input is None else tool_input
        self._tool_calls[call_id] = name
        return [
            self._event(EventType.TOOL_USE, {"id": call_id, "name": name, "input": tool_input}),
            self._event(
                EventType.TOOL_CALL,
                {
                    "tool_use_id": call_id,
                    "name": name,
                    "arg": extract_tool_arg(tool_input if isinstance(tool_input, dict) else {}),
                    "is_error": False,
                },
            ),
        ]

    def _tool_result_events(self, payload: dict[str, Any]) -> list[Event]:
        call_id = str(payload.get("callId") or "")
        if not call_id:
            raise ValueError("DSH headless protocol error: tool_result is missing callId")
        content = str(payload.get("result") or "")
        is_error = str(payload.get("status") or "") == "error"
        error = payload.get("error")
        error_text = _error_text(error) if is_error and error is not None else ""
        if not error_text and is_error:
            error_text = extract_tool_error(content)
        data: dict[str, Any] = {
            "tool_use_id": call_id,
            "tool_name": self._tool_calls.get(call_id, ""),
            "content": content,
            "is_error": is_error,
        }
        if error_text:
            data["error"] = error_text
        return [self._event(EventType.TOOL_RESULT, data)]

    def _status_events(self, payload: dict[str, Any]) -> list[Event]:
        phase = str(payload.get("phase") or "")
        if phase == "turn_start" and not self._iteration_started:
            self._iteration_started = True
            return [
                self._event(
                    EventType.ITERATION_START,
                    {
                        "subtype": "dsh_headless",
                        "session_id": self._dsh_session_id,
                        "model": self._model,
                    },
                )
            ]
        if phase == "step_end":
            usage = _usage_payload(payload.get("usage"))
            return [
                self._event(
                    EventType.STEP_FINISH,
                    {
                        "session_id": self._dsh_session_id,
                        "duration_ms": 0,
                        "num_turns": int(payload.get("step", 0) or 0),
                        "total_cost_usd": 0.0,
                        "is_error": False,
                        "usage": usage,
                        "context_usage": dict(usage),
                        "modelUsage": {},
                    },
                )
            ]
        if phase == "turn_end":
            return self._turn_end_events(payload)
        return []

    def _turn_end_events(self, payload: dict[str, Any]) -> list[Event]:
        reason = payload.get("reason")
        section = reason if isinstance(reason, dict) else {}
        kind = section.get("kind")
        if not isinstance(kind, str) or not kind:
            raise ValueError("DSH headless protocol error: turn_end requires reason.kind")
        return self._finish_turn(kind, section, turn=payload.get("turn"))

    def _final_events(self, payload: dict[str, Any]) -> list[Event]:
        events: list[Event] = []
        text = str(payload.get("text") or "")
        if text and not self._assistant_text_seen:
            self._assistant_text_seen = True
            events.append(
                self._event(
                    EventType.ASSISTANT_MESSAGE,
                    {"content": [{"type": "text", "text": text}], "model": self._model},
                )
            )
        reason = payload.get("reason")
        if reason is None:
            if not self._iteration_ended:
                events.append(self._event(EventType.ITERATION_END, {"reason": "completed"}))
                self._iteration_ended = True
            return events
        section = reason if isinstance(reason, dict) else {}
        kind = str(section.get("kind") or "")
        if not kind:
            raise ValueError("DSH headless protocol error: final reason is missing kind")
        events.extend(self._finish_turn(kind, section))
        return events

    def _finish_turn(self, kind: str, section: dict[str, Any], **metadata: Any) -> list[Event]:
        """A turn_end and its matching final share a single error and end event."""
        events: list[Event] = []
        if kind == "error" and not self._error_emitted:
            events.append(
                self._event(
                    EventType.ERROR,
                    {
                        "error": _error_text(section.get("error") or section),
                        "error_type": "DshHeadlessTurnError",
                    },
                )
            )
            self._error_emitted = True
        if not self._iteration_ended:
            events.append(
                self._event(
                    EventType.ITERATION_END,
                    {"reason": kind, **metadata},
                )
            )
            self._iteration_ended = True
        return events

    def _terminal_error(self, message: str) -> list[Event]:
        events: list[Event] = []
        if not self._error_emitted:
            events.append(
                self._event(
                    EventType.ERROR,
                    {"error": message, "error_type": "DshHeadlessProtocolError"},
                )
            )
            self._error_emitted = True
        if not self._iteration_ended:
            events.append(self._event(EventType.ITERATION_END, {"reason": "internal_error"}))
            self._iteration_ended = True
        return events

    def _event(self, event_type: EventType, data: dict[str, Any]) -> Event:
        return Event.create(
            session_id=self._session_id,
            iteration=self._iteration,
            event_type=event_type,
            data=data,
        )


async def _iter_headless_lines(proc: asyncio.subprocess.Process) -> AsyncIterator[str]:
    if proc.stdout is None:
        raise RuntimeError("DSH headless stdout was not created")
    async for lines in iter_proc_line_batches(proc):
        for line in lines:
            yield line


class DshDriver(CLIDriverBase):
    """Runs one WFC query through DSH headless JSON mode."""

    driver_id = "dsh"
    provider_env_builder = _DshProviderEnvBuilder()

    def __init__(
        self,
        *,
        permission_mode: str = "bypassPermissions",
        resume: str | None = None,
    ) -> None:
        super().__init__(permission_mode=permission_mode)
        self._resume = resume

    @override
    async def _query_events(self, prompt: str, opts: QueryOptions) -> AsyncIterator[Event]:
        """Execute one headless run and translate its NDJSON stream."""
        rejected = self._rejected_params(opts)
        if rejected:
            for event in self._query_error(opts, rejected, "rejected_params"):
                yield event
            return
        try:
            dsh_home = self._resolve_dsh_home(opts.env)
            dsh_bin = self._resolve_dsh_bin(opts.env)
        except ValueError as exc:
            for event in self._query_error(opts, str(exc), "config_error"):
                yield event
            return

        workspace = str(Path(opts.cwd or os.getcwd()).expanduser().resolve())
        model = opts.model or _DEFAULT_MODEL
        patch_path = self._write_model_patch(
            dsh_home=dsh_home, provider=_DEFAULT_PROVIDER, model=model
        )
        try:
            if prompt:
                yield Event.create(
                    session_id=opts.session_id,
                    iteration=opts.iteration,
                    event_type=EventType.USER_MESSAGE,
                    data={"content": [{"type": "text", "text": prompt}]},
                )
            args = self._build_args(
                dsh_bin=dsh_bin, profile=_PROFILE, patch_path=patch_path, resume=self._resume
            )
            proc_env = self._process_env(opts, dsh_home)
            try:
                proc = await self._spawn_proc(args, env=proc_env, cwd=workspace)
            except OSError as exc:
                for event in self._spawn_error(opts, args, exc):
                    yield event
                return
            stream = self._process_events(proc, prompt, opts, model)
            async with contextlib.aclosing(stream):
                async for event in stream:
                    yield event
        finally:
            with contextlib.suppress(OSError):
                Path(patch_path).unlink()

    def _query_error(self, opts: QueryOptions, message: str, reason: str) -> list[Event]:
        return error_end_events(
            message, session_id=opts.session_id, iteration=opts.iteration, end_reason=reason
        )

    def _process_env(self, opts: QueryOptions, dsh_home: str) -> dict[str, str]:
        proc_env = {**os.environ, **(opts.env or {}), "DSH_HOME": dsh_home}
        permission_mode = self._resolved_permission_mode(opts)
        if permission_mode is not None:
            proc_env["DSH_PERMISSION_MODE"] = permission_mode
        return proc_env

    def _spawn_error(self, opts: QueryOptions, args: list[str], exc: OSError) -> list[Event]:
        return spawn_failure_events(
            exc,
            args=args,
            default_command=args[0],
            command_prefix=[],
            log_label="DSH headless",
            session_id=opts.session_id,
            iteration=opts.iteration,
            end_reason="internal_error",
        )

    async def _process_events(
        self, proc: asyncio.subprocess.Process, prompt: str, opts: QueryOptions, model: str
    ) -> AsyncGenerator[Event, None]:
        mapper = _HeadlessEventMapper(
            session_id=opts.session_id,
            iteration=opts.iteration,
            model=model,
        )
        self._proc = proc
        self._arm_cleanup(proc)
        stderr_tail: deque[str] = deque(maxlen=40)

        def _collect_stderr(line: str) -> None:
            stderr_tail.append(line)
            logger.info("DSH headless stderr: %s", line)

        stderr_task = asyncio.create_task(drain_proc_stderr(proc, _collect_stderr))
        try:
            stdin_error = await self._write_prompt(proc, prompt)
            async for event in self._read_events(proc, mapper):
                yield event
            returncode = await proc.wait()
        finally:
            if proc.returncode is None:
                kill_proc_group(proc)
                await proc.wait()
            with contextlib.suppress(Exception):
                await stderr_task
            self._disarm_cleanup()
            self._proc = None

        if not mapper.iteration_ended:
            for event in self._missing_end_events(opts, stdin_error, stderr_tail, returncode):
                yield event

    async def _write_prompt(self, proc: asyncio.subprocess.Process, prompt: str) -> OSError | None:
        if proc.stdin is None:
            raise RuntimeError("DSH headless stdin was not created")
        try:
            proc.stdin.write(prompt.encode("utf-8"))
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError) as exc:
            logger.warning("DSH headless stdin closed before prompt write: %s", exc)
            kill_proc_group(proc)
            return exc
        return None

    async def _read_events(
        self, proc: asyncio.subprocess.Process, mapper: _HeadlessEventMapper
    ) -> AsyncIterator[Event]:
        async for line in _iter_headless_lines(proc):
            try:
                mapped = mapper.map_line(line)
            except ValueError as exc:
                for event in mapper.protocol_error(exc):
                    yield event
                kill_proc_group(proc)
                return
            for event in mapped:
                yield event

    def _missing_end_events(
        self,
        opts: QueryOptions,
        stdin_error: OSError | None,
        stderr_tail: deque[str],
        returncode: int,
    ) -> list[Event]:
        if self._stop_event.is_set():
            return [
                Event.create(
                    session_id=opts.session_id,
                    iteration=opts.iteration,
                    event_type=EventType.ITERATION_END,
                    data={"reason": "stopped"},
                )
            ]
        detail_parts: list[str] = []
        if stdin_error is not None:
            detail_parts.append(f"failed to write prompt to DSH headless stdin: {stdin_error}")
        if stderr_tail:
            detail_parts.append("\n".join(stderr_tail))
        if returncode == 0:
            detail_parts.append("DSH headless exited without a final event")
        detail = "\n".join(detail_parts)
        return self._query_error(
            opts, detail or f"DSH headless exited with code {returncode}", "internal_error"
        )

    def _rejected_params(self, opts: QueryOptions) -> str:
        """Return one actionable error for WFC parameters headless cannot honor."""
        unsupported: list[str] = []
        if opts.system_prompt:
            unsupported.append("system_prompt (configure the DSH profile instead)")
        if opts.agent_name:
            unsupported.append("agent_name (headless has no agent-preset selector)")
        # DSH headless has no --max-turns/--max-steps and the agent loop has no
        # built-in turn budget; tool calls continue the current turn. maxTokens
        # and maxParallelToolCalls are unrelated limits. Generic max_turns/tool
        # restrictions are therefore compatibility hints, not enforced limits.
        # Enforcing a budget requires a profile plugin on agent/turn-stopping.
        permission_mode = opts.permission_mode or self._permission_mode
        if permission_mode not in _PERMISSION_MODES:
            unsupported.append(f"permission_mode={permission_mode!r}")
        if not unsupported:
            return ""
        return "dsh rejected unsupported WFC parameters: " + "; ".join(unsupported)

    def _resolve_dsh_home(self, env: dict[str, str] | None) -> str:
        """Resolve an explicit DSH home and never fall back to ~/.dsh."""
        merged = {**os.environ, **(env or {})}
        value = str(merged.get("DSH_HOME") or merged.get("WFC_DSH_HOME") or "").strip()
        if not value:
            raise ValueError(
                "dsh requires a non-empty DSH_HOME (or WFC_DSH_HOME); "
                "the headless runtime never discovers ~/.dsh implicitly"
            )
        home = Path(value).expanduser().resolve()
        home.mkdir(parents=True, exist_ok=True)
        return str(home)

    def _resolved_permission_mode(self, opts: QueryOptions) -> str | None:
        """Resolve the WFC permission mode into a DSH sandbox mode."""
        return _PERMISSION_MODES[opts.permission_mode or self._permission_mode]

    def _resolve_dsh_bin(self, env: dict[str, str] | None = None) -> str:
        """Resolve the configured or PATH-provided dsh executable."""
        merged = {**os.environ, **(env or {})}
        configured = merged.get("DSH_BIN") or merged.get("WFC_DSH_BIN") or ""
        if configured.strip():
            return configured.strip()
        candidate = shutil.which("dsh")
        if candidate is None:
            raise ValueError(_DSH_DEPENDENCY_HINT)
        return candidate

    def _write_model_patch(self, *, dsh_home: str, provider: str, model: str) -> str:
        """Write the per-query model and approval-policy profile patch."""
        patch_dir = Path(dsh_home) / ".workflow-controller" / "patches"
        patch_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            prefix="dsh-model-",
            suffix=".yml",
            dir=patch_dir,
            delete=False,
        ) as handle:
            yaml.safe_dump(
                [
                    {
                        "id": "agent-default-model",
                        "config": {"provider": provider, "model": model},
                    },
                    {"id": "approval", "config": {"policy": "never"}},
                ],
                handle,
                sort_keys=False,
                allow_unicode=True,
            )
            return handle.name

    def _build_args(
        self,
        *,
        dsh_bin: str,
        profile: str,
        patch_path: str,
        resume: str | None,
    ) -> list[str]:
        """Build the headless launcher and app argv."""
        args = [dsh_bin, "--profile", profile, "--patch", patch_path]
        args.append("--json")
        if resume:
            args.extend(["--session-id", resume])
        args.append("-")
        return args
