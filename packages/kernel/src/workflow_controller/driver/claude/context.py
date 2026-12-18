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

"""Claude 会话上下文快查、交接快照和子代理摘要。"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from workflow_controller.core._subagent import truncate_subagent_content
from workflow_controller.driver.claude.sources import (
    claude_config_dirs,
    claude_project_key,
    resolve_claude_session_path,
)
from workflow_controller.driver.transcript.files import is_safe_session_id

from .transcript import _usage


def claude_main_transcript_path(
    cwd: str, session_id: str, env: dict[str, str] | None = None
) -> Path:
    """定位主会话的转录文件，文件尚未创建时返回预期路径。"""
    if not is_safe_session_id(session_id):
        raise ValueError("Invalid Claude session ID")
    return resolve_claude_session_path(session_id, cwd, env) or (
        claude_config_dirs(env)[0] / "projects" / claude_project_key(cwd) / f"{session_id}.jsonl"
    )


def claude_transcript_path(
    cwd: str, parent_id: str, agent_id: str, env: dict[str, str] | None = None
) -> Path:
    """按父会话定位子代理文件，兼容 CLI 在另一工作目录启动的情况。"""
    if not is_safe_session_id(agent_id):
        raise ValueError("Invalid Claude agent ID")
    parent = claude_main_transcript_path(cwd, parent_id, env)
    suffix = Path(parent_id) / "subagents" / f"agent-{agent_id}.jsonl"
    direct = parent.parent / suffix
    if direct.is_file():
        return direct
    for config in claude_config_dirs(env):
        for candidate in (config / "projects").glob(f"*/{suffix}"):
            return candidate
    return direct


def read_claude_context(path: Path) -> int:
    """Return the latest recorded assistant input, including cache tokens."""
    try:
        with path.open("rb") as transcript:
            size = transcript.seek(0, 2)
            offset = max(size - 8 * 1024 * 1024, 0)
            transcript.seek(offset)
            raw = transcript.read()
    except OSError:
        return 0
    lines = raw.decode("utf-8", errors="replace").splitlines()
    if offset:
        lines = lines[1:]
    for line in reversed(lines):
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict) or row.get("type") != "assistant":
            continue
        message = row.get("message") or {}
        if not isinstance(message, dict):
            continue
        usage = _usage(message.get("usage"))
        value = usage.context_tokens if usage else None
        if value:
            return value
    return 0


def snapshot(path: Path, target: Path) -> bool:
    """保留原始 JSONL 作为交接快照。"""
    try:
        shutil.copyfile(path, target)
        return True
    except OSError:
        return False


def _output_tokens(obj: Any) -> int:
    if not isinstance(obj, dict):
        return 0
    usage = obj.get("usage")
    if isinstance(usage, dict):
        return int(usage.get("output_tokens", 0) or 0)
    msg = obj.get("message")
    if isinstance(msg, dict):
        return _output_tokens(msg)
    return 0


def _assistant_texts(obj: Any) -> list[str]:
    if not isinstance(obj, dict):
        return []
    container = obj.get("message") if isinstance(obj.get("message"), dict) else obj
    content = container.get("content") if isinstance(container, dict) else None
    if isinstance(content, str):
        return [content]
    out: list[str] = []
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                out.append(str(block.get("text", "")))
    return out


def summarize_subagent_transcript(
    path: str,
    max_chars: int = 2000,
) -> tuple[int, str]:
    """Return (total_output_tokens, truncated_assistant_text) for a transcript."""
    if not path:
        return 0, ""
    try:
        raw = Path(path).read_text(encoding="utf-8")
    except OSError:
        return 0, ""

    total_tokens = 0
    texts: list[str] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        total_tokens += _output_tokens(obj)
        texts.extend(t for t in _assistant_texts(obj) if t.strip())

    content = "\n".join(texts)
    return total_tokens, truncate_subagent_content(content, max_chars)
