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

"""定位并读取 Claude Code 原生会话 JSONL。"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.driver._transcript_paths import is_file, is_safe_session_id

if TYPE_CHECKING:
    from collections.abc import Mapping

    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext

_USER_HOME_ROOTS = (Path("/home"), Path("/Users"))


def claude_config_dirs(
    env: Mapping[str, str] | None = None,
    *,
    scan_user_homes: bool = False,
) -> list[Path]:
    """Find Claude config directories used by the CLI and local users.

    ``scan_user_homes`` 控制是否额外扫描 ``/home``、``/Users`` 下其他用户的
    ``~/.claude``——共享主机上这会暴露其他 Unix 用户的会话，默认关闭，须由部署方
    显式开启（见 ``AppConfig.claude_scan_user_homes``）。
    """
    merged = {**os.environ, **(env or {})}
    candidates = []
    claude_config_dir = merged.get("CLAUDE_CONFIG_DIR")
    if claude_config_dir:
        candidates.append(Path(claude_config_dir).expanduser())
    home = merged.get("HOME")
    if home:
        candidates.append(Path(home) / ".claude")
    candidates.append(Path.home() / ".claude")
    if scan_user_homes:
        for root in _USER_HOME_ROOTS:
            try:
                candidates.extend(home / ".claude" for home in root.iterdir() if home.is_dir())
            except OSError:
                continue
    unique: dict[Path, Path] = {}
    for path in candidates:
        unique.setdefault(path.resolve(), path)
    return list(unique.values())


def claude_project_key(directory: str) -> str:
    """Encode a project path using Claude CLI's projects directory naming."""
    return re.sub(r"[^A-Za-z0-9]", "-", str(Path(directory).expanduser().resolve()))


def _glob_claude_sessions_in(config_dir: Path, session_id: str) -> set[Path]:
    """单个配置目录下跨项目 glob（*/<session_id>.jsonl）命中的会话文件（resolved 集合）。"""
    matches: set[Path] = set()
    try:
        for path in (config_dir / "projects").glob(f"*/{session_id}.jsonl"):
            if is_file(path):
                matches.add(path.resolve())
    except OSError:
        pass
    return matches


def resolve_claude_session_path(
    session_id: str,
    directory: str,
    env: Mapping[str, str] | None = None,
    *,
    scan_user_homes: bool = False,
) -> Path | None:
    """Prefer the requested project; accept a legacy path only when unique."""
    if not is_safe_session_id(session_id):
        return None
    config_dirs = claude_config_dirs(env, scan_user_homes=scan_user_homes)
    encoded = claude_project_key(directory)
    for config_dir in config_dirs:
        path = config_dir / "projects" / encoded / f"{session_id}.jsonl"
        if is_file(path):
            return path
    matches: set[Path] = set()
    for config_dir in config_dirs:
        matches.update(_glob_claude_sessions_in(config_dir, session_id))
    return next(iter(matches)) if len(matches) == 1 else None


def resolve_claude_transcript_path(
    session_id: str,
    cwd: str,
    env: Mapping[str, str] | None = None,
    *,
    scan_user_homes: bool = False,
) -> Path | None:
    """优先定位已有会话，未命中时返回当前项目的预期转录路径。"""
    if not cwd:
        raise ValueError("Session has no cwd")
    path = resolve_claude_session_path(session_id, cwd, env, scan_user_homes=scan_user_homes)
    if path is not None:
        return path
    if not is_safe_session_id(session_id):
        return None
    config_dir = claude_config_dirs(env, scan_user_homes=scan_user_homes)[0]
    return config_dir / "projects" / claude_project_key(cwd) / f"{session_id}.jsonl"


def read_session(ctx: TranscriptContext) -> list[RawInteraction]:
    """读取已定位的捕获文件或当前绑定的 Claude 原生会话。"""
    from workflow_controller.driver.claude.jsonl import read_session as read_jsonl

    path = ctx.source_path or resolve_claude_transcript_path(
        ctx.native_session_id, ctx.cwd, ctx.env, scan_user_homes=ctx.scan_user_homes
    )
    if path is None:
        raise ValueError(f"Invalid Claude session id: {ctx.native_session_id}")
    if not path.is_file():
        raise FileNotFoundError(path)
    return read_jsonl(str(path), ctx.native_session_id)
