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

"""定位 Codex 会话的主线程 rollout。"""

from __future__ import annotations

import json
from pathlib import Path

from workflow_controller.driver._transcript_paths import is_safe_session_id


def _rollout_main_mtime(path: Path, session_id: str) -> int | None:
    """rollout 文件是会话主线程（首行 session_meta 且 id 匹配、非 subagent）时
    返回其 mtime_ns；读失败/不匹配/subagent 线程返回 None。
    """
    try:
        with path.open("r", encoding="utf-8") as stream:
            row = json.loads(stream.readline())
        modified_at = path.stat().st_mtime_ns
        payload = row.get("payload") if isinstance(row, dict) else None
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    is_unrelated_session = (
        not isinstance(row, dict)
        or row.get("type") != "session_meta"
        or not isinstance(payload, dict)
        or payload.get("id") != session_id
    )
    if is_unrelated_session:
        return None
    thread_source = payload.get("thread_source")
    if thread_source == "subagent" or (
        isinstance(thread_source, dict) and "subagent" in thread_source
    ):
        return None
    return modified_at


def find_codex_rollout(session_id: str, cwd: str, codex_home: str | None) -> Path:
    """Find the newest main Codex rollout in the recorded home."""
    if not cwd:
        raise ValueError("Session has no cwd")
    if not is_safe_session_id(session_id):
        raise ValueError(f"Invalid Codex session id: {session_id}")
    home = Path(codex_home) if codex_home else Path(cwd).expanduser().resolve() / ".codex"
    if not home.is_absolute():
        raise ValueError("Codex home must be absolute")
    sessions = home / "sessions"
    matches: list[tuple[Path, int]] = []
    try:
        for path in sessions.rglob("rollout-*.jsonl"):
            if session_id not in path.name:
                continue
            modified_at = _rollout_main_mtime(path, session_id)
            if modified_at is not None:
                matches.append((path, modified_at))
    except OSError:
        pass
    if not matches:
        raise ValueError(
            f"Codex rollout not found for session {session_id} under {sessions}",
        )
    return max(matches, key=lambda match: match[1])[0]
