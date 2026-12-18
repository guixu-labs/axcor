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

from __future__ import annotations

import asyncio
import json
import sys
from typing import TYPE_CHECKING, Any

import pytest
import yaml

from workflow_controller.driver.dsh.cli import DshDriver, _HeadlessEventMapper
from workflow_controller.driver.provider_env_builder import ProviderSettings
from workflow_controller.session.events import Event, EventType

if TYPE_CHECKING:
    from pathlib import Path

_FAKE_DSH = r"""#!{python}
import json
import os
import pathlib
import sys
import time

prompt = sys.stdin.read()
capture_path = os.environ.get("FAKE_DSH_CAPTURE", "")
if capture_path:
    args = sys.argv[1:]
    patch = ""
    if "--patch" in args:
        patch_path = pathlib.Path(args[args.index("--patch") + 1])
        patch = patch_path.read_text(encoding="utf-8")
    pathlib.Path(capture_path).write_text(json.dumps({{
        "argv": args,
        "prompt": prompt,
        "cwd": os.getcwd(),
        "dsh_home": os.environ.get("DSH_HOME", ""),
        "deepseek_api_key": os.environ.get("DEEPSEEK_API_KEY", ""),
        "deepseek_base_url": os.environ.get("DEEPSEEK_BASE_URL", ""),
        "dsh_permission_mode": os.environ.get("DSH_PERMISSION_MODE", ""),
        "patch": patch,
    }}), encoding="utf-8")
invalid = os.environ.get("FAKE_DSH_INVALID", "")
if invalid:
    print(invalid, flush=True)
events_path = os.environ.get("FAKE_DSH_EVENTS", "")
if events_path:
    for event in json.loads(pathlib.Path(events_path).read_text(encoding="utf-8")):
        print(json.dumps(event), flush=True)
stderr = os.environ.get("FAKE_DSH_STDERR", "")
if stderr:
    sys.stderr.write(stderr + "\n")
    sys.stderr.flush()
sleep_seconds = float(os.environ.get("FAKE_DSH_SLEEP", "0") or 0)
if sleep_seconds:
    time.sleep(sleep_seconds)
raise SystemExit(int(os.environ.get("FAKE_DSH_EXIT", "0") or 0))
"""


def _set_dsh_env(monkeypatch, home: Path, binary: Path) -> None:
    """Set the process-level DSH launch environment for one test."""
    monkeypatch.setenv("DSH_HOME", str(home))
    monkeypatch.setenv("DSH_BIN", str(binary))


def _fake_dsh(tmp_path: Path) -> Path:
    """Create an executable fake dsh command."""
    path = tmp_path / "dsh"
    path.write_text(_FAKE_DSH.format(python=sys.executable), encoding="utf-8")
    path.chmod(0o755)
    return path


def _fake_dsh_exits_before_stdin(tmp_path: Path) -> Path:
    """Create a fake dsh that exits without consuming the prompt."""
    path = tmp_path / "dsh-exits-before-stdin"
    path.write_text(
        f"""#!{sys.executable}
import sys
sys.stderr.write("unknown session before stdin\\n")
sys.stderr.flush()
raise SystemExit(1)
""",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def _write_events(tmp_path: Path, events: list[dict[str, Any]]) -> str:
    """Write a fake headless NDJSON event script."""
    path = tmp_path / "events.json"
    path.write_text(json.dumps(events), encoding="utf-8")
    return str(path)


def _standard_events(session_id: str = "dsh-session-1") -> list[dict[str, Any]]:
    """Return a representative successful headless stream."""
    return [
        {"type": "session", "sessionId": session_id, "cwd": "/workspace"},
        {"type": "status", "phase": "turn_start", "turn": 1},
        {"type": "thinking", "text": "thinking"},
        {"type": "text", "text": "done"},
        {
            "type": "tool_call",
            "callId": "call-1",
            "tool": "bash",
            "input": {"command": "pwd"},
        },
        {
            "type": "tool_result",
            "callId": "call-1",
            "status": "completed",
            "result": "/workspace",
        },
        {
            "type": "status",
            "phase": "step_end",
            "turn": 1,
            "step": 1,
            "usage": {"inputTokens": 3, "outputTokens": 2, "totalTokens": 5},
        },
        {"type": "status", "phase": "turn_end", "turn": 1, "reason": {"kind": "completed"}},
        {"type": "final", "sessionId": session_id, "reason": {"kind": "completed"}, "text": "done"},
    ]


async def _collect(
    driver: DshDriver,
    tmp_path: Path,
    *,
    prompt: str = "go",
    session_id: str = "s1",
    env: dict[str, str] | None = None,
    **query_kwargs: Any,
) -> list[Event]:
    """Collect one DSH query."""
    stream = driver.query(prompt, session_id=session_id, cwd=str(tmp_path), env=env, **query_kwargs)
    return [event async for event in stream]


def test_headless_event_mapping() -> None:
    mapper = _HeadlessEventMapper(session_id="wfc-s1", iteration=2, model="deepseek-v4-flash")
    events = [event for payload in _standard_events() for event in mapper.map_event(payload)]

    assert [event.event_type for event in events] == [
        EventType.ITERATION_START,
        EventType.ASSISTANT_MESSAGE,
        EventType.ASSISTANT_MESSAGE,
        EventType.TOOL_USE,
        EventType.TOOL_CALL,
        EventType.TOOL_RESULT,
        EventType.STEP_FINISH,
        EventType.ITERATION_END,
    ]
    assert events[0].data["session_id"] == "dsh-session-1"
    assert events[1].data["content"] == [{"type": "thinking", "thinking": "thinking"}]
    assert events[2].data["content"] == [{"type": "text", "text": "done"}]
    assert events[4].data["arg"] == "pwd"
    assert events[5].data["tool_name"] == "bash"
    assert events[6].data["usage"]["output_tokens"] == 2
    assert events[7].data["reason"] == "completed"


def test_headless_usage_keeps_optional_fields_absent() -> None:
    """DSH optional usage buckets remain absent instead of becoming fake zeroes."""
    mapper = _HeadlessEventMapper(session_id="wfc-s1", iteration=1, model="deepseek-v4-flash")
    event = mapper.map_event(
        {
            "type": "status",
            "phase": "step_end",
            "turn": 1,
            "step": 1,
            "usage": {"inputTokens": 3, "outputTokens": 2},
        }
    )[0]

    assert event.data["usage"] == {"input_tokens": 3, "output_tokens": 2}
    assert event.data["context_usage"] == event.data["usage"]

    without_usage = mapper.map_event({"type": "status", "phase": "step_end", "turn": 1, "step": 2})[
        0
    ]
    assert without_usage.data["usage"] == {}
    assert without_usage.data["context_usage"] == {}


def test_headless_error_turn_maps_to_error_and_end() -> None:
    mapper = _HeadlessEventMapper(session_id="wfc-s1", iteration=1, model="m")
    events = mapper.map_event(
        {
            "type": "final",
            "sessionId": "dsh-s1",
            "reason": {"kind": "error", "error": {"code": "UPSTREAM", "message": "failed"}},
            "text": "",
        }
    )
    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    assert events[0].data["error"] == "failed"
    assert events[1].data["reason"] == "error"


def test_headless_turn_end_and_final_report_error_once() -> None:
    mapper = _HeadlessEventMapper(session_id="wfc-s1", iteration=1, model="m")
    reason = {"kind": "error", "error": {"message": "failed"}}
    events = mapper.map_event({"type": "status", "phase": "turn_end", "turn": 2, "reason": reason})
    events.extend(mapper.map_event({"type": "final", "reason": reason}))
    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    assert events[1].data == {"reason": "error", "turn": 2}


async def test_headless_normal_run_uses_cli_and_captures_session(tmp_path, monkeypatch) -> None:
    dsh = _fake_dsh(tmp_path)
    _set_dsh_env(monkeypatch, tmp_path / "home", dsh)
    capture = tmp_path / "capture.json"
    events_path = _write_events(tmp_path, _standard_events())
    driver = DshDriver()
    events = await _collect(
        driver,
        tmp_path,
        env={
            "FAKE_DSH_CAPTURE": str(capture),
            "FAKE_DSH_EVENTS": events_path,
            "DEEPSEEK_API_KEY": "sk-test",
            "DEEPSEEK_BASE_URL": "https://example.test/v1",
        },
    )

    captured = json.loads(capture.read_text(encoding="utf-8"))
    assert captured["prompt"] == "go"
    assert captured["cwd"] == str(tmp_path)
    assert captured["dsh_home"] == str(tmp_path / "home")
    assert captured["deepseek_api_key"] == "sk-test"
    assert captured["deepseek_base_url"] == "https://example.test/v1"
    assert captured["dsh_permission_mode"] == "danger-full-access"
    assert captured["argv"][:5] == [
        "--profile",
        "headless",
        "--patch",
        captured["argv"][3],
        "--json",
    ]
    assert "--approval-policy" not in captured["argv"]
    assert "--permission-mode" not in captured["argv"]
    assert "--session-id" not in captured["argv"]
    assert captured["argv"][-1] == "-"
    patch = yaml.safe_load(captured["patch"])
    assert patch == [
        {
            "id": "agent-default-model",
            "config": {"provider": "deepseek-official", "model": "deepseek-flash"},
        },
        {"id": "approval", "config": {"policy": "never"}},
    ]
    assert events[0].event_type == EventType.USER_MESSAGE
    assert events[1].event_type == EventType.ITERATION_START
    assert events[1].data["session_id"] == "dsh-session-1"
    assert events[-1].event_type == EventType.ITERATION_END
    assert events[-1].data["reason"] == "completed"


async def test_headless_resume_passes_session_id(tmp_path, monkeypatch) -> None:
    dsh = _fake_dsh(tmp_path)
    _set_dsh_env(monkeypatch, tmp_path / "home", dsh)
    capture = tmp_path / "capture.json"
    driver = DshDriver(resume="dsh-existing")
    await _collect(
        driver,
        tmp_path,
        prompt="continue",
        env={
            "FAKE_DSH_CAPTURE": str(capture),
            "FAKE_DSH_EVENTS": _write_events(tmp_path, _standard_events("dsh-existing")),
        },
    )

    argv = json.loads(capture.read_text(encoding="utf-8"))["argv"]
    assert argv[argv.index("--session-id") + 1] == "dsh-existing"


async def test_headless_stop_ends_without_error(tmp_path, monkeypatch) -> None:
    dsh = _fake_dsh(tmp_path)
    _set_dsh_env(monkeypatch, tmp_path / "home", dsh)
    events = [
        {"type": "session", "sessionId": "dsh-session-1", "cwd": str(tmp_path)},
        {"type": "status", "phase": "turn_start", "turn": 1},
    ]
    driver = DshDriver()
    collected: list[Event] = []

    async def consume() -> None:
        async for event in driver.query(
            "go",
            session_id="s1",
            cwd=str(tmp_path),
            env={
                "FAKE_DSH_EVENTS": _write_events(tmp_path, events),
                "FAKE_DSH_SLEEP": "30",
            },
        ):
            collected.append(event)

    task = asyncio.create_task(consume())
    for _ in range(200):
        if driver.is_running and any(
            event.event_type == EventType.ITERATION_START for event in collected
        ):
            break
        await asyncio.sleep(0.01)
    await driver.stop()
    await asyncio.wait_for(task, timeout=5.0)

    assert not any(event.event_type == EventType.ERROR for event in collected)
    assert collected[-1].event_type == EventType.ITERATION_END
    assert collected[-1].data["reason"] == "stopped"
    await driver.kill()


async def test_headless_nonzero_exit_without_final_emits_error(tmp_path, monkeypatch) -> None:
    dsh = _fake_dsh(tmp_path)
    _set_dsh_env(monkeypatch, tmp_path / "home", dsh)
    driver = DshDriver()
    events = await _collect(
        driver,
        tmp_path,
        env={
            "FAKE_DSH_EVENTS": _write_events(
                tmp_path,
                [{"type": "session", "sessionId": "dsh-session-1", "cwd": str(tmp_path)}],
            ),
            "FAKE_DSH_EXIT": "1",
            "FAKE_DSH_STDERR": "boom",
        },
    )

    assert [event.event_type for event in events[-2:]] == [
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "boom" in events[-2].data["error"]


async def test_headless_closed_stdin_preserves_runtime_stderr(tmp_path, monkeypatch) -> None:
    _set_dsh_env(monkeypatch, tmp_path / "home", _fake_dsh_exits_before_stdin(tmp_path))
    driver = DshDriver()
    events = await _collect(driver, tmp_path, prompt="x" * 1_000_000)

    assert [event.event_type for event in events] == [
        EventType.USER_MESSAGE,
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    error = events[1].data["error"]
    assert "failed to write prompt to DSH headless stdin" in error
    assert "unknown session before stdin" in error


@pytest.mark.parametrize("invalid", ["not-json", "[]", '{"type":"session"}'])
async def test_headless_invalid_json_is_protocol_error(tmp_path, monkeypatch, invalid) -> None:
    dsh = _fake_dsh(tmp_path)
    _set_dsh_env(monkeypatch, tmp_path / "home", dsh)
    driver = DshDriver()
    events = await _collect(
        driver,
        tmp_path,
        env={
            "FAKE_DSH_INVALID": invalid,
            "FAKE_DSH_EVENTS": _write_events(tmp_path, _standard_events()),
        },
    )

    assert any(
        event.event_type == EventType.ERROR
        and event.data["error_type"] == "DshHeadlessProtocolError"
        for event in events
    )
    assert events[-1].event_type == EventType.ITERATION_END


async def test_headless_rejects_unsupported_parameters_before_spawn(tmp_path, monkeypatch) -> None:
    _set_dsh_env(monkeypatch, tmp_path / "home", tmp_path / "missing-dsh")
    driver = DshDriver()
    events = await _collect(
        driver,
        tmp_path,
        system_prompt="be careful",
        permission_mode="auto",
        agent_name="worker",
    )

    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    error = events[0].data["error"]
    assert "system_prompt" in error
    assert "max_turns" not in error
    assert "allowed_tools" not in error
    assert "permission_mode" in error
    assert "agent_name" in error


async def test_headless_ignores_generic_turn_and_tool_hints(tmp_path, monkeypatch) -> None:
    _set_dsh_env(monkeypatch, tmp_path / "home", _fake_dsh(tmp_path))
    driver = DshDriver()
    events = await _collect(
        driver,
        tmp_path,
        env={"FAKE_DSH_EVENTS": _write_events(tmp_path, _standard_events())},
        max_turns=1,
        allowed_tools=["Read"],
        disallowed_tools=["Write"],
    )
    assert not any(event.event_type == EventType.ERROR for event in events)
    assert events[-1].event_type == EventType.ITERATION_END


async def test_headless_requires_explicit_home(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("DSH_HOME", raising=False)
    monkeypatch.delenv("WFC_DSH_HOME", raising=False)
    monkeypatch.setenv("DSH_BIN", str(_fake_dsh(tmp_path)))
    driver = DshDriver()
    events = await _collect(driver, tmp_path)

    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    assert "DSH_HOME" in events[0].data["error"]


async def test_headless_missing_executable_is_actionable(tmp_path, monkeypatch) -> None:
    _set_dsh_env(monkeypatch, tmp_path / "home", tmp_path / "missing-dsh")
    driver = DshDriver()
    events = await _collect(driver, tmp_path)

    assert [event.event_type for event in events[-2:]] == [
        EventType.ERROR,
        EventType.ITERATION_END,
    ]
    assert "dsh" in events[-2].data["error"]


def test_dsh_provider_env_builder_maps_deepseek_settings() -> None:
    """DSH receives DeepSeek credentials and route instead of Anthropic variables."""
    driver = DshDriver()
    model, env = driver.prepare_model_and_env(
        "",
        settings=ProviderSettings(
            key="sk-test",
            model="deepseek-v4-flash",
            base_url="https://example.test/v1",
        ),
        host_env={"DEEPSEEK_MODEL": "host-model"},
    )

    assert model == "deepseek-v4-flash"
    assert env == {
        "DEEPSEEK_API_KEY": "sk-test",
        "DEEPSEEK_BASE_URL": "https://example.test/v1",
        "DEEPSEEK_MODEL": "deepseek-v4-flash",
    }
