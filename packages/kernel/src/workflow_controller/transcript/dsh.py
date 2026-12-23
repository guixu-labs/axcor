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

"""定位并流式复制 DSH v4 原生会话，不重编码事件。"""

from __future__ import annotations

import json
import os
import re
import stat
import struct
import sys
from contextlib import ExitStack
from pathlib import Path
from typing import TYPE_CHECKING

from .claude_jsonl_out import write_subagent_meta

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

if TYPE_CHECKING:
    from collections.abc import Mapping
    from typing import BinaryIO


def _project_key(cwd: str) -> str:
    """复现 DSH projectKey，按 JavaScript UTF-16 码元转义后截断。"""
    slug = re.sub(r"[/\\:]+", "-", cwd).lstrip("-") or "root"
    units = slug.encode("utf-16-le")
    return (
        "--"
        + "".join(
            chr(code) if re.fullmatch(r"[A-Za-z0-9._-]", chr(code)) else f"~{code:04X}"
            for (code,) in struct.iter_unpack("<H", units)
        )[:251]
        + "--"
    )


def _session_file(workspace: Path, sid: str) -> Path | None:
    """只接受原生 ID 和工作区下的固定常规文件。"""
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,199}", sid):
        return None
    directory = workspace / sid
    if any(
        p.is_symlink() for p in (workspace.parent.parent, workspace.parent, workspace, directory)
    ):
        return None
    for name in ("session.v4.jsonl", "session.v4.jsonl.zstd"):
        path = directory / name
        if not path.is_symlink() and path.is_file():
            return path
    return None


def resolve_dsh_path(sid: str, cwd: str, env: Mapping[str, str] | None) -> Path | None:
    """沿用 headless 的显式根优先级，历史记录仅回落有效 HOME。"""
    merged = {**os.environ, **(env or {})}
    value = merged.get("DSH_HOME") or merged.get("WFC_DSH_HOME")
    if value and (not isinstance(value, str) or not value.strip()):
        return None
    explicit = value.strip() if value else ""
    home = (
        Path(explicit).expanduser()
        if explicit
        else Path(merged.get("HOME") or Path.home()) / ".dsh"
    )
    return _session_file(home.absolute() / "sessions" / _project_key(cwd), sid)


def _open_log(path: Path, stack: ExitStack) -> BinaryIO:
    """按目录描述符逐层打开，防止定位后目录被替换为链接。"""
    home = path.parents[3]
    fd = None
    for part in (str(home), *path.parent.relative_to(home).parts):
        fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
        stack.callback(os.close, fd)
    log_fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    return stack.enter_context(os.fdopen(log_fd, "rb"))


def _copy_log(path: Path, target: Path, cwd: str, parent: str | None) -> list[str] | None:
    """检查快照边界、头和事件；只有完整日志才返回子代理目录。"""
    children = []
    with target.open("wb") as output, ExitStack() as stack:
        try:
            raw = _open_log(path, stack)
            before = os.fstat(raw.fileno())
            if not stat.S_ISREG(before.st_mode):
                return None
            stream = stack.enter_context(zstd.ZstdFile(raw)) if path.suffix == ".zstd" else raw
            line = stream.readline()
            if not line.endswith(b"\n"):
                return None
            header = json.loads(line.decode("utf-8"))
            if (
                not isinstance(header, dict)
                or header.get("type") != "session"
                or header.get("version") != 4
                or not isinstance(header.get("createdAt"), (int, float))
                or header.get("id") != path.parent.name
                or header.get("cwd", cwd) != cwd
            ):
                return None
            if parent and (
                header.get("origin") != "subagent" or header.get("parentSession") != parent
            ):
                return None
        except (OSError, ValueError, EOFError, zstd.ZstdError, RecursionError):
            return None
        output.write(line)
        expected_seq = 0
        while True:
            try:
                line = stream.readline()
                if raw.tell() > before.st_size:
                    return None
                if not line:
                    break
                if not line.endswith(b"\n"):
                    return None
                event = json.loads(line.decode("utf-8"))
            except (OSError, ValueError, EOFError, zstd.ZstdError, RecursionError):
                return None
            if (
                not isinstance(event, dict)
                or not isinstance(event.get("type"), str)
                or event["type"] == "session"
                or type(event.get("seq")) is not int
                or event["seq"] != expected_seq
                or not isinstance(event.get("time"), (int, float))
            ):
                return None
            if (
                event["type"] == "subagent/catalog"
                and isinstance(data := event.get("data"), dict)
                and isinstance(child := data.get("childId"), str)
            ):
                children.append(child)
            output.write(line)
            expected_seq += 1
        after = os.fstat(raw.fileno())
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            return None
    return children


def write_dsh_session(path: Path, target: Path, cwd: str) -> bool:
    """写入主日志，沿 catalog 及子头双向确认的血缘平铺附属会话。"""
    children = _copy_log(path, target, cwd, None)
    if children is None:
        return False
    root = path.parent.name
    seen = {root}
    pending = [(root, child) for child in children]
    while pending:
        parent, sid = pending.pop()
        if sid in seen or (source := _session_file(path.parents[1], sid)) is None:
            continue
        directory = target.parent / "subagents"
        directory.mkdir(exist_ok=True)
        body = directory / f"{sid}.jsonl"
        descendants = _copy_log(source, body, cwd, parent)
        if descendants is None:
            body.unlink()
            continue
        seen.add(sid)
        pending.extend((sid, child) for child in descendants)
        write_subagent_meta(directory, sid, sid)
    return True
