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

"""Codex 单次查询使用的只读 stdio MCP 工具。"""

from __future__ import annotations

import contextlib
import fnmatch
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

TOOLS = ("Read", "List", "Glob", "Grep")
_LIMIT = 16384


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


def _text(parent: int, name: str, offset: int = 0) -> str:
    """从目录描述符读取普通文件，拒绝链接和特殊文件。"""
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("Not a regular project file")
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
            parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
            stack.callback(os.close, parent)
        return _text(parent, name, offset)


def list_files() -> str:
    """List visible entries in the project root."""
    with os.scandir() as entries:
        return "\n".join(e.name for e in entries if _visible(e.name) and not e.is_symlink())[
            :_LIMIT
        ]


def _search(pattern: str, *, contents: bool) -> str:
    """遍历项目目录，不执行命令或用户提供的正则。"""
    if not pattern or len(pattern) > 256:
        raise ValueError("Expected a pattern of 1 to 256 characters")
    found = []
    scanned = 0
    for base, dirs, files, fd in os.fwalk("."):
        dirs[:] = [d for d in dirs if _visible(d) and d != "node_modules" and base.count("/") < 24]
        for name in files:
            scanned += 1
            if scanned > 3000 or len(found) >= 100:
                return "\n".join([*found, "Search truncated"])[:_LIMIT]
            if not _visible(name):
                continue
            path = str(Path(base) / name)
            with contextlib.suppress(OSError, ValueError):
                if contents:
                    for number, line in enumerate(_text(fd, name).splitlines(), 1):
                        if pattern in line:
                            found.append(f"{path}:{number}: {line[:240]}")
                            break
                elif fnmatch.fnmatchcase(path, pattern) and stat.S_ISREG(
                    os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode
                ):
                    found.append(path)
    return "\n".join(found)[:_LIMIT]


def glob(pattern: str) -> str:
    """Find project files matching a shell-style relative path pattern."""
    return _search(pattern, contents=False)


def grep(pattern: str) -> str:
    """Find the first literal match per file in the first 16 KiB of project text files."""
    return _search(pattern, contents=True)


def main(names: list[str]) -> None:
    """只向当前 Codex 进程注册获准的工具。"""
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
    main(sys.argv[1:])
