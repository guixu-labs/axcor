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

"""CLI 单次查询使用的只读 stdio MCP 工具。"""

from __future__ import annotations

import contextlib
import fnmatch
import json
import os
import stat
import subprocess
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

TOOLS = ("Read", "List", "Glob", "Grep")
_LIMIT = 16384
_ENTRY_LIMIT = 3000


def catalog(binary: str, path: Path | None) -> str:
    """移除独立于沙箱和 shell 开关的模型级补丁工具。"""
    if path is not None:
        raw = path.read_bytes()
    else:
        try:
            raw = subprocess.check_output(
                [binary, "debug", "models", "--bundled"], timeout=10, stderr=subprocess.DEVNULL
            )
        except subprocess.SubprocessError as exc:
            raise ValueError("Cannot load bundled Codex model catalog") from exc
    data = json.loads(raw)
    if not isinstance(data, dict) or not isinstance(data.get("models"), list):
        raise ValueError("Invalid Codex catalog")
    for model in data["models"]:
        if not isinstance(model, dict):
            raise ValueError("Invalid Codex model")
        model.pop("apply_patch_tool_type", None)
        model["experimental_supported_tools"] = []
    return json.dumps(data, ensure_ascii=False)


def _visible(name: str) -> bool:
    """隐藏控制目录和常见凭证文件。"""
    return (
        bool(name)
        and not name.startswith(".")
        and not name.lower().endswith(
            (
                ".pem",
                ".key",
                ".p12",
                ".pfx",
                "auth.json",
                "credentials.json",
                "id_rsa",
                "id_ed25519",
            )
        )
    )


def _directory(name: str, parent: int | None = None) -> int:
    """相对父目录打开子目录，拒绝符号链接。"""
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)


def _text(parent: int, name: str, offset: int = 0) -> str:
    """从目录描述符读取普通文件，拒绝链接和特殊文件。"""
    with contextlib.ExitStack() as stack:
        if hasattr(os, "O_PATH"):
            # 固定 inode 后再检查类型，路径被替换也只会读取已检查的文件。
            handle = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=parent)
            stack.callback(os.close, handle)
            info = os.fstat(handle)
            name = f"/proc/self/fd/{handle}"
            flags = os.O_RDONLY
        else:
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("Not a regular project file")
        fd = os.open(name, flags, dir_fd=parent)
        stream = stack.enter_context(os.fdopen(fd, "rb"))
        opened = os.fstat(stream.fileno())
        if not os.path.samestat(info, opened) or opened.st_nlink != 1:
            raise ValueError("Project file changed")
        stream.seek(offset)
        data = stream.read(_LIMIT)
        if b"\0" in data:
            raise ValueError("Binary file")
        return data.decode(errors="replace")


def read(path: str, offset: int = 0) -> str:
    """Read up to 16 KiB of a project text file from a byte offset."""
    *dirs, name = path.split("/")
    if not all(_visible(n) for n in [*dirs, name]) or offset < 0:
        raise ValueError("Expected a relative project file")
    with contextlib.ExitStack() as stack:
        parent = None
        for directory in [".", *dirs]:
            parent = _directory(directory, parent)
            stack.callback(os.close, parent)
        return _text(parent, name, offset)


def list_files() -> str:
    """List visible entries in the project root."""
    return _search(None, contents=False)


def _entries(
    fd: int, recursive: bool, prefix: str = ""
) -> Iterator[tuple[int, os.DirEntry[str], str]]:
    """逐项返回目录内容，先计入扫描额度再判断是否下钻。"""
    with os.scandir(fd) as entries:
        for entry in entries:
            path = prefix + entry.name
            yield fd, entry, path
            if (
                not recursive
                or prefix.count("/") >= 24
                or not _visible(entry.name)
                or entry.name == "node_modules"
            ):
                continue
            with contextlib.suppress(OSError):
                if entry.is_dir(follow_symlinks=False):
                    child = _directory(entry.name, fd)
                    try:
                        yield from _entries(child, True, path + "/")
                    finally:
                        os.close(child)


def _match(
    fd: int, entry: os.DirEntry[str], path: str, pattern: str | None, contents: bool
) -> str | None:
    """返回当前条目的列表项、路径或首个文本匹配。"""
    if not _visible(entry.name) or entry.is_symlink():
        return None
    if pattern is None:
        return entry.name
    if not entry.is_file(follow_symlinks=False):
        return None
    if not contents:
        return path if fnmatch.fnmatchcase(path, pattern) else None
    for number, line in enumerate(_text(fd, entry.name).splitlines(), 1):
        if pattern in line:
            return f"{path}:{number}: {line[:240]}"
    return None


def _search(pattern: str | None, *, contents: bool) -> str:
    """按目录项限制整个查询的遍历量，包括隐藏项和空目录。"""
    if pattern is not None and not 1 <= len(pattern) <= 256:
        raise ValueError("Expected a pattern of 1 to 256 characters")
    found = []
    with contextlib.ExitStack() as stack:
        root = _directory(".")
        stack.callback(os.close, root)
        entries = stack.enter_context(contextlib.closing(_entries(root, pattern is not None)))
        for scanned, (fd, entry, path) in enumerate(entries, 1):
            with contextlib.suppress(OSError, ValueError):
                result = _match(fd, entry, path, pattern, contents)
                if result is not None:
                    found.append(result)
            if scanned >= _ENTRY_LIMIT or (pattern is not None and len(found) >= 100):
                marker = "Search truncated"
                return ("\n".join(found)[: _LIMIT - len(marker) - 1] + "\n" + marker).lstrip("\n")
    return "\n".join(found)[:_LIMIT]


def glob(pattern: str) -> str:
    """Find project files matching a shell-style relative path pattern."""
    return _search(pattern, contents=False)


def grep(pattern: str) -> str:
    """Find the first literal match per file in the first 16 KiB of project text files."""
    return _search(pattern, contents=True)


def mcp_config(root: str, names: list[str]) -> dict[str, object]:
    """只读服务在独立进程中切换项目目录，不改变 CLI 的隔离工作目录。"""
    if not names or any(name not in TOOLS for name in names):
        raise ValueError("Expected read-only project tools")
    return {
        "command": sys.executable,
        "args": ["-I", os.path.abspath(__file__), os.path.abspath(root), *names],
    }


def main(names: list[str]) -> None:
    """只向当前 CLI 进程注册获准的工具。"""
    try:
        from mcp.server.mcpserver import MCPServer
    except ImportError:
        from mcp.server.fastmcp import FastMCP as MCPServer

    server = MCPServer("project")
    functions = {"Read": read, "List": list_files, "Glob": glob, "Grep": grep}
    for name in names:
        server.add_tool(functions[name], name=name)
    server.run(transport="stdio")


if __name__ == "__main__":
    os.chdir(sys.argv[1])
    main(sys.argv[2:])
