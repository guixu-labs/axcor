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
"""Read and provision the managed command-hook trust required by Codex."""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.authorization_history import (
    confirmed_authorizations,
    record_authorizations,
)
from workflow_controller.driver.hooks import CodexHookConfigWriter

if TYPE_CHECKING:
    from pathlib import Path


_MAX_RPC_RESPONSE_BYTES = 8 * 1024 * 1024


class CodexHookResponseTooLargeError(ValueError):
    """The app-server sent a JSONL message beyond the hook preflight limit."""


class CodexHookVersionConflictError(ValueError):
    """Codex rejected a versioned trust write; another activation updated the config first."""


async def _read_app_server_line(stream: asyncio.StreamReader) -> bytearray:
    """Read a bounded JSONL message across StreamReader buffer limits."""
    response = bytearray()
    while True:
        try:
            chunk = await stream.readuntil()
        except asyncio.LimitOverrunError as exc:
            if len(response) + exc.consumed > _MAX_RPC_RESPONSE_BYTES:
                raise CodexHookResponseTooLargeError from exc
            response.extend(await stream.readexactly(exc.consumed))
            continue
        except asyncio.IncompleteReadError as exc:
            chunk = exc.partial
        if len(response) + len(chunk) > _MAX_RPC_RESPONSE_BYTES:
            raise CodexHookResponseTooLargeError
        response.extend(chunk)
        return response


async def check_codex_hook_trust(
    proc: asyncio.subprocess.Process, project: Path, *, prepare_in: Path | None
) -> bool:
    """Use one app-server connection to prepare or verify managed Codex hook trust."""
    await _send_app_server_request(
        proc,
        {
            "id": 0,
            "method": "initialize",
            "params": {
                "clientInfo": {"name": "axcor", "version": "1"},
                "capabilities": {"experimentalApi": True},
            },
        },
    )
    await _send_app_server_request(proc, {"method": "initialized"})
    if prepare_in is not None:
        return await _prepare_codex_trust(proc, project, prepare_in)
    return await _verify_codex_trust(proc, project, 1, 2)


async def _send_app_server_request(
    proc: asyncio.subprocess.Process, request: dict[str, Any]
) -> dict[str, Any]:
    """Send one JSONL request and read its matching app-server result."""
    assert proc.stdin is not None and proc.stdout is not None
    proc.stdin.write((json.dumps(request) + "\n").encode())
    await proc.stdin.drain()
    if "id" not in request:
        return {}
    while line := await _read_app_server_line(proc.stdout):
        message = json.loads(line)
        if not isinstance(message, dict) or message.get("id") != request["id"]:
            continue
        error = message.get("error")
        if isinstance(error, dict):
            detail = json.dumps(error, ensure_ascii=False)[:200]
            if request.get("method") == "config/batchWrite":
                raise CodexHookVersionConflictError(
                    f"Codex rejected the versioned trust write: {detail}"
                )
            raise ValueError(f"Codex app-server error: {detail}")
        result = message.get("result")
        if isinstance(result, dict):
            return result
        break
    raise ValueError("Codex app-server did not return a result")


def _expected_hooks() -> dict[str, str]:
    """Identify the command declared for every axcor-managed Codex hook."""
    return {
        event[0].lower() + event[1:]: hook["command"]
        for event, groups in CodexHookConfigWriter.build_config()["hooks"].items()
        for group in groups
        for hook in group["hooks"]
    }


async def _list_project_hooks(
    proc: asyncio.subprocess.Process, cwd: Path, request_id: int
) -> dict[str, dict[str, Any]] | None:
    """Return the exact project's managed hooks, rejecting invalid inventories."""
    result = await _send_app_server_request(
        proc, {"id": request_id, "method": "hooks/list", "params": {"cwds": [str(cwd)]}}
    )
    expected = _expected_hooks()
    source = str(cwd / ".codex" / "hooks.json")
    for entry in result["data"]:
        if entry["cwd"] != str(cwd):
            continue
        if entry["errors"]:
            return None
        hooks: dict[str, dict[str, Any]] = {}
        for hook in entry["hooks"]:
            if hook["sourcePath"] != source:
                continue
            event = hook["eventName"]
            if (
                event in hooks
                or event not in expected
                or hook["handlerType"] != "command"
                or not CodexHookConfigWriter.matches_command(hook["command"], expected[event])
                or hook["enabled"] is not True
            ):
                return None
            hooks[event] = hook
        return hooks
    return None


async def _codex_trust_config(
    proc: asyncio.subprocess.Process, cwd: Path, request_id: int
) -> tuple[bool | None, str | None]:
    """Read project trust and the version of the effective user config."""
    result = await _send_app_server_request(
        proc,
        {
            "id": request_id,
            "method": "config/read",
            "params": {"cwd": str(cwd), "includeLayers": True},
        },
    )
    config = result.get("config")
    layers = result.get("layers")
    if not isinstance(config, dict) or not isinstance(layers, list):
        raise ValueError("Codex config/read returned an invalid configuration")
    projects = config.get("projects") or {}
    if not isinstance(projects, dict):
        raise ValueError("Codex project trust configuration is invalid")
    levels = []
    for path in (cwd, *cwd.parents):
        entry = projects.get(str(path), {})
        if not isinstance(entry, dict):
            raise ValueError("Codex project trust entry is invalid")
        levels.append(entry.get("trust_level"))
    trust = False if "untrusted" in levels else True if "trusted" in levels else None
    project_folder = str(cwd / ".codex")
    disabled_reason = next(
        (
            layer.get("disabledReason")
            for layer in layers
            if layer["name"]["type"] == "project"
            and layer["name"].get("dotCodexFolder") == project_folder
        ),
        None,
    )
    if disabled_reason:
        missing_trust = disabled_reason.startswith(
            f"To load project-local config, hooks, and exec policies, add {cwd} as a trusted project in "
        )
        trust = None if trust is not False and levels[0] is None and missing_trust else False
    version = next(
        (layer["version"] for layer in layers if layer["name"]["type"] == "user"),
        None,
    )
    return trust, version


async def _upsert_trust_config(
    proc: asyncio.subprocess.Process, request_id: int, key: str, value: dict[str, Any], version: str
) -> str:
    """Ask Codex to merge versioned trust edits into its own configuration."""
    result = await _send_app_server_request(
        proc,
        {
            "id": request_id,
            "method": "config/batchWrite",
            "params": {
                "edits": [{"keyPath": key, "value": value, "mergeStrategy": "upsert"}],
                "expectedVersion": version,
                "reloadUserConfig": True,
            },
        },
    )
    return result["version"]


async def _prepare_codex_trust(proc: asyncio.subprocess.Process, cwd: Path, home: Path) -> bool:
    """Prepare first-time Codex grants and remember the permissions confirmed."""
    known = await asyncio.to_thread(confirmed_authorizations, home, "codex_cli", cwd)
    source = cwd / ".codex" / "hooks.json"
    writer = CodexHookConfigWriter()
    # Never derive new grants from a replaced or user-authored hook file.
    managed = source.resolve() == source and writer.is_managed(cwd)
    trust, version = await _codex_trust_config(proc, cwd, 2)
    if trust is False or (trust is None and ("project" in known or not managed)):
        return False
    if trust is None:
        if version is None:
            raise ValueError("Codex did not return its user configuration version")
        version = await _upsert_trust_config(
            proc, 3, "projects", {str(cwd): {"trust_level": "trusted"}}, version
        )

    hooks = await _list_project_hooks(proc, cwd, 4)
    if hooks is None or hooks.keys() != _expected_hooks().keys():
        return False
    updates: dict[str, dict[str, str]] = {}
    for event, hook in hooks.items():
        status = hook["trustStatus"]
        if status in ("trusted", "managed"):
            continue
        if status != "untrusted" or event in known or not managed:
            return False
        key, current_hash = hook["key"], hook["currentHash"]
        if not key or not current_hash or key in updates:
            return False
        updates[key] = {"trusted_hash": current_hash}
    if updates:
        if version is None or not writer.is_managed(cwd):
            return False
        await _upsert_trust_config(proc, 5, "hooks.state", updates, version)

    if not await _verify_codex_trust(proc, cwd, 6, 7):
        return False
    if not {"project", *hooks} <= known:
        await asyncio.to_thread(record_authorizations, home, "codex_cli", cwd, ("project", *hooks))
    return True


async def _verify_codex_trust(
    proc: asyncio.subprocess.Process, cwd: Path, config_id: int, hooks_id: int
) -> bool:
    """Check live project and managed-hook authorization without modifying either."""
    trust, _ = await _codex_trust_config(proc, cwd, config_id)
    if trust is not True:
        return False
    hooks = await _list_project_hooks(proc, cwd, hooks_id)
    return bool(
        hooks is not None
        and hooks.keys() == _expected_hooks().keys()
        and all(hook["trustStatus"] in ("trusted", "managed") for hook in hooks.values())
    )
