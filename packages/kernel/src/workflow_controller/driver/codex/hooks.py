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

"""Codex managed hook configuration and command relay."""

from __future__ import annotations

import copy
import json
import logging
import os
import shlex
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

from workflow_controller.logging_config import emit_stdout

logger = logging.getLogger(__name__)


_MANAGED_DESCRIPTION = "Workflow Controller managed Codex hooks"
_HOOK_EVENTS = {
    "Stop": ("stop", 330, 320),
    "SubagentStart": ("subagent-start", 15, 10),
    "SubagentStop": ("subagent-stop", 15, 10),
}
_STOP_RELAY_ATTEMPTS = 3
_STOP_RELAY_RETRY_BUDGET_SECONDS = 5.0
_STOP_RELAY_RETRY_DELAY_SECONDS = 0.5


class CodexHookConfigWriter:
    """生成并校验 Workflow Controller 托管的 Codex hooks 配置。"""

    @staticmethod
    def build_config() -> dict[str, Any]:
        """构建固定版本的 managed hooks 配置。"""
        hooks: dict[str, list[dict[str, Any]]] = {}
        for event, (_, hook_timeout, _) in _HOOK_EVENTS.items():
            hooks[event] = [
                {
                    "hooks": [
                        {
                            "type": "command",
                            "command": shlex.join(
                                [
                                    sys.executable,
                                    "-m",
                                    "workflow_controller",
                                    "codex-hook",
                                    event,
                                ]
                            ),
                            "timeout": hook_timeout,
                        }
                    ],
                }
            ]
        return {"description": _MANAGED_DESCRIPTION, "hooks": hooks}

    @staticmethod
    def matches_command(command: object, expected: str) -> bool:
        """Compare a managed command, allowing aliases within the same Python environment."""
        if not isinstance(command, str):
            return False
        if command == expected:
            return True
        try:
            parts = shlex.split(command)
            expected_parts = shlex.split(expected)
            if not parts or parts[1:] != expected_parts[1:] or shlex.join(parts) != command:
                return False
            interpreter = Path(parts[0])
            expected_interpreter = Path(expected_parts[0])
            major, minor = sys.version_info[:2]
            aliases = {"python", f"python{major}", f"python{major}.{minor}"}
            return (
                interpreter.is_absolute()
                and interpreter.parent == expected_interpreter.parent
                and interpreter.name in aliases
                and expected_interpreter.name in aliases
                and interpreter.samefile(expected_interpreter)
            )
        except (OSError, ValueError):
            return False

    def prepare(self, project_dir: Path) -> None:
        """仅在配置缺失或已是 managed 格式时写入。"""
        hooks_file = project_dir / ".codex" / "hooks.json"
        expected = self.build_config()
        if not hooks_file.exists():
            hooks_file.parent.mkdir(parents=True, exist_ok=True)
            hooks_file.write_text(
                json.dumps(expected, indent=2) + "\n",
                encoding="utf-8",
            )
            return
        try:
            existing = json.loads(hooks_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError("invalid Codex hooks configuration") from exc
        if not self._matches_config(existing, expected):
            raise ValueError("unknown Codex hooks configuration")

    def is_managed(self, project_dir: Path) -> bool:
        """判断配置是否仍与 managed 定义等价。"""
        hooks_file = project_dir / ".codex" / "hooks.json"
        try:
            existing = json.loads(hooks_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        return self._matches_config(existing, self.build_config())

    def _matches_config(self, existing: Any, expected: dict[str, Any]) -> bool:
        """Compare the full config after accounting for equivalent Python aliases."""
        if existing == expected:
            return True
        try:
            normalized = copy.deepcopy(expected)
            for event, groups in normalized["hooks"].items():
                expected_hook = groups[0]["hooks"][0]
                command = existing["hooks"][event][0]["hooks"][0]["command"]
                if not self.matches_command(command, expected_hook["command"]):
                    return False
                expected_hook["command"] = command
        except (TypeError, KeyError, IndexError):
            return False
        return bool(existing == normalized)


def build_hook_payload(
    codex_input: dict[str, Any],
    env: dict[str, str],
) -> dict[str, Any]:
    """把 Codex 输入映射为按 Workflow Controller session 路由的请求。"""
    payload = dict(codex_input)
    payload["codex_input"] = codex_input
    return payload


def _post_hook_once(url: str, payload: bytes, request_timeout: int) -> dict[str, Any]:
    """发一次 HookServer POST 并解析 JSON 响应；非 200 以 RuntimeError 拒绝。"""
    request = urllib.request.Request(
        url,
        data=payload,
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=request_timeout) as response:
        if response.status != 200:
            raise RuntimeError("Codex hook server rejected request")
        return json.loads(response.read().decode())


def _request_hook(
    url: str,
    payload: bytes,
    request_timeout: int,
    retry: bool,
) -> dict[str, Any]:
    """请求 HookServer 并按需对快速失败有限重试。"""
    attempts = _STOP_RELAY_ATTEMPTS if retry else 1
    deadline = time.monotonic() + (_STOP_RELAY_RETRY_BUDGET_SECONDS if retry else 0.0)
    for attempt in range(1, attempts + 1):
        try:
            return _post_hook_once(url, payload, request_timeout)
        except Exception:
            remaining = deadline - time.monotonic()
            if attempt == attempts or remaining <= 0:
                raise
            logger.warning(
                "Codex hook relay attempt %d/%d failed; retrying",
                attempt,
                attempts,
            )
            time.sleep(min(_STOP_RELAY_RETRY_DELAY_SECONDS, remaining))
    raise RuntimeError("Codex hook relay retries exhausted")


def relay_hook(
    event: str,
    codex_input: dict[str, Any],
    env: dict[str, str],
) -> str | None:
    """回流单个 Codex hook 并返回 Stop 输出。"""
    path, _, request_timeout = _HOOK_EVENTS[event]
    base_url = env.get("WORKFLOW_CONTROLLER_HOOK_SERVER_URL", "").rstrip("/")
    if not base_url:
        raise ValueError("Codex hook relay environment is incomplete")
    result = _request_hook(
        f"{base_url}/hooks/{path}",
        json.dumps(build_hook_payload(codex_input, env)).encode(),
        request_timeout,
        event == "Stop",
    )
    if event != "Stop":
        return None
    if result.get("decision") == "block":
        reason = result.get("reason")
        if not isinstance(reason, str) or not reason.strip():
            logger.error("Invalid Codex stop block reason: %r", reason)
            reason = "Workflow Controller reviewer requested continuation."
        return json.dumps({"decision": "block", "reason": reason})
    return "{}"


def run_codex_hook(event: str) -> int:
    """执行 Codex command hook 并返回退出码。"""
    if event not in _HOOK_EVENTS:
        logger.error("invalid codex hook event")
        return 2
    try:
        output = relay_hook(event, _read_hook_input(), dict(os.environ))
        if output is not None:
            emit_stdout(output)
        return 0
    except Exception:
        logger.exception("Codex hook relay failed")
        if event == "Stop":
            emit_stdout("{}")
        return 0


def _read_hook_input() -> dict[str, Any]:
    """读取并校验 Codex stdin JSON。"""
    try:
        value = json.loads(sys.stdin.read())
    except json.JSONDecodeError as exc:
        raise ValueError("invalid Codex hook input") from exc
    if not isinstance(value, dict):
        raise ValueError("invalid Codex hook input")
    return value
