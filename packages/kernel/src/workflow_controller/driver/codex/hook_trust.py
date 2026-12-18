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
import logging
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.authorization_history import (
    confirmed_authorizations,
    record_authorizations,
)
from workflow_controller.driver.codex.hooks import CodexHookConfigWriter

if TYPE_CHECKING:
    from pathlib import Path


logger = logging.getLogger(__name__)

_MAX_RPC_RESPONSE_BYTES = 8 * 1024 * 1024
_ROLLBACK_REQUEST_ID = 9


class CodexHookResponseTooLargeError(ValueError):
    """The app-server sent a JSONL message beyond the hook preflight limit."""


class CodexHookVersionConflictError(ValueError):
    """Codex rejected a versioned trust write; another activation updated the config first."""


class CodexHookResponseIncompleteError(ValueError):
    """The app-server closed mid-message while streaming a JSONL line."""


def _is_version_conflict(error: dict[str, Any]) -> bool:
    """Detect an expectedVersion mismatch from the app-server error payload."""
    code = str(error.get("code", "")).lower()
    message = str(error.get("message", "")).lower()
    return "version" in code or ("version" in message and "expect" in message)


async def _read_app_server_line(stream: asyncio.StreamReader) -> bytearray:
    """Read a bounded JSONL message across StreamReader buffer limits."""
    response = bytearray()
    while True:
        try:
            chunk = await stream.readuntil()
        except asyncio.LimitOverrunError as exc:
            if len(response) + exc.consumed > _MAX_RPC_RESPONSE_BYTES:
                raise CodexHookResponseTooLargeError from exc
            try:
                response.extend(await stream.readexactly(exc.consumed))
            except asyncio.IncompleteReadError as inner:
                raise CodexHookResponseIncompleteError from inner
            continue
        except asyncio.IncompleteReadError as exc:
            if len(response) + len(exc.partial) > _MAX_RPC_RESPONSE_BYTES:
                raise CodexHookResponseTooLargeError from exc
            if response or exc.partial:
                raise CodexHookResponseIncompleteError from exc
            return response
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
                "clientInfo": {"name": "workflow-controller", "version": "1"},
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
    if proc.stdin is None or proc.stdout is None:
        raise RuntimeError("codex app-server 子进程标准流未创建")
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
            if request.get("method") == "config/batchWrite" and _is_version_conflict(error):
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
    """Identify the command declared for every managed Codex hook."""
    expected: dict[str, str] = {}
    for event, groups in CodexHookConfigWriter.build_config()["hooks"].items():
        for group in groups:
            for hook in group["hooks"]:
                expected[event[0].lower() + event[1:]] = hook["command"]
    return expected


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
            invalid_hook_entry = (
                event in hooks or event not in expected or hook["handlerType"] != "command"
            )
            if (
                invalid_hook_entry
                or not CodexHookConfigWriter.matches_command(hook["command"], expected[event])
                or hook["enabled"] is not True
            ):
                return None
            hooks[event] = hook
        return hooks
    return None


async def _codex_trust_config(
    proc: asyncio.subprocess.Process, cwd: Path, request_id: int
) -> tuple[bool | None, dict[str, Any]]:
    """Read effective project trust and the versioned user configuration layer."""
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
    entry = projects.get(str(cwd), {})
    if not isinstance(entry, dict):
        raise ValueError("Codex project trust entry is invalid")
    # 工作区自身的信任条目是权威的：Codex 不会因祖先受信而放行后代，
    # 祖先的 untrusted 也不会否决后代自身的显式信任（实测对齐 Codex CLI 行为）。
    own_level = entry.get("trust_level")
    trust = False if own_level == "untrusted" else True if own_level == "trusted" else None
    project_folder = str(cwd / ".codex")
    disabled_reason = None
    for layer in layers:
        name = layer["name"]
        if name["type"] == "project" and name.get("dotCodexFolder") == project_folder:
            disabled_reason = layer.get("disabledReason")
            break
    if disabled_reason:
        missing_trust = disabled_reason.startswith(
            f"To load project-local config, hooks, and exec policies, add {cwd} as a trusted project in "
        )
        trust = None if trust is not False and own_level is None and missing_trust else False
    user_layer = next(
        (layer for layer in layers if layer["name"]["type"] == "user"),
        {},
    )
    return trust, user_layer


async def _write_trust_config(
    proc: asyncio.subprocess.Process,
    request_id: int,
    changes: dict[str, Any],
    version: str,
    *,
    merge_strategy: str = "upsert",
) -> str:
    """Ask Codex to merge versioned trust edits into its own configuration."""
    result = await _send_app_server_request(
        proc,
        {
            "id": request_id,
            "method": "config/batchWrite",
            "params": {
                "edits": [
                    {"keyPath": key, "value": value, "mergeStrategy": merge_strategy}
                    for key, value in changes.items()
                ],
                "expectedVersion": version,
                "reloadUserConfig": True,
            },
        },
    )
    return result["version"]


async def _rollback_trust_config(
    proc: asyncio.subprocess.Process, previous: dict[str, Any], version: str
) -> None:
    """Restore affected user tables without overwriting a concurrent configuration write."""
    try:
        async with asyncio.timeout(2):
            await _write_trust_config(
                proc, _ROLLBACK_REQUEST_ID, previous, version, merge_strategy="replace"
            )
    except (ValueError, TypeError, KeyError, OSError):
        logger.warning("Could not roll back Codex trust configuration")


class _TrustGrants:
    """Versioned user-configuration grants that remember the tables they replace."""

    def __init__(self, proc: asyncio.subprocess.Process, user_layer: dict[str, Any]) -> None:
        """Bind the app-server process and the versioned user configuration layer."""
        self._proc = proc
        self._user_layer = user_layer
        self._version: Any = user_layer.get("version")
        self._previous: dict[str, Any] = {}

    async def grant(self, request_id: int, key: str, value: dict[str, Any]) -> None:
        """Write one versioned edit and remember the original user table it replaces."""
        version = self._version
        if not isinstance(version, str) or not version:
            raise ValueError("Codex did not return its user configuration version")
        user_config = self._user_layer.get("config")
        if not isinstance(user_config, dict):
            raise ValueError("Codex did not return its user configuration snapshot")
        table = key.split(".")[0]
        self._version = await _write_trust_config(self._proc, request_id, {key: value}, version)
        self._previous[table] = user_config.get(table)

    async def rollback(self) -> None:
        """Restore the affected user tables after a preparation that did not complete."""
        if self._previous and isinstance(self._version, str):
            await _rollback_trust_config(self._proc, self._previous, self._version)


def _hook_trust_updates(
    hooks: dict[str, dict[str, Any]], known: set[str], managed: bool
) -> dict[str, dict[str, str]] | None:
    """Hashes awaiting a first trust grant, or None when any hook may not be granted.

    A hook is refused when its status is unknown, the user confirmed it before,
    the hook file is not managed, or its key or hash is missing or repeated.
    """
    updates: dict[str, dict[str, str]] = {}
    for event, hook in hooks.items():
        status = hook["trustStatus"]
        if status in ("trusted", "managed"):
            continue
        if status != "untrusted" or event in known or not managed:
            return None
        key, current_hash = hook["key"], hook["currentHash"]
        if not key or not current_hash or key in updates:
            return None
        updates[key] = {"trusted_hash": current_hash}
    return updates


async def _prepare_codex_trust(proc: asyncio.subprocess.Process, cwd: Path, home: Path) -> bool:
    """Prepare first-time Codex grants and remember the permissions confirmed."""
    known = await asyncio.to_thread(confirmed_authorizations, home, "codex_cli", cwd)
    source = cwd / ".codex" / "hooks.json"
    writer = CodexHookConfigWriter()
    # Never derive new grants from a replaced or user-authored hook file.
    managed = source.resolve() == source and writer.is_managed(cwd)
    trust, user_layer = await _codex_trust_config(proc, cwd, 2)
    trust_grant_refused = trust is None and ("project" in known or not managed)
    if trust is False or trust_grant_refused:
        return False
    grants = _TrustGrants(proc, user_layer)
    prepared = False
    try:
        if trust is None:
            await grants.grant(3, "projects", {str(cwd): {"trust_level": "trusted"}})
        hooks = await _list_project_hooks(proc, cwd, 4)
        if hooks is None or hooks.keys() != _expected_hooks().keys():
            return False
        updates = _hook_trust_updates(hooks, known, managed)
        if updates is None:
            return False
        if updates:
            if not writer.is_managed(cwd):
                return False
            await grants.grant(5, "hooks.state", updates)

        if not await _verify_codex_trust(proc, cwd, 6, 7):
            return False
        if not {"project", *hooks} <= known:
            record = asyncio.create_task(
                asyncio.to_thread(
                    record_authorizations, home, "codex_cli", cwd, ("project", *hooks)
                )
            )
            try:
                await asyncio.shield(record)
            except asyncio.CancelledError:
                # 取消前授予已核验：等授权记录写完再上抛，已写入的授予不回滚
                await record
                prepared = True
                raise
        prepared = True
        return True
    finally:
        if not prepared:
            await grants.rollback()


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
