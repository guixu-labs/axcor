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

"""工具调用和通知事件的统一解释。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

MUTATING_TOOL_NAMES = frozenset(
    {
        "edit",
        "write",
        "bash",
        "shell",
        "multiedit",
        "notebookedit",
        "patch",
        "applypatch",
    }
)


def is_mutating_tool(name: str) -> bool:
    """按工具名识别可能改写工作区的调用，兼容大小写与分隔符。"""
    return name.replace("_", "").replace("-", "").lower() in MUTATING_TOOL_NAMES


def path_hints(tool_input: dict[str, Any], cwd: Path) -> tuple[Path, ...]:
    """按固定优先级提取路径提示，相对路径以工具工作目录为基准。"""
    hints: list[Path] = []
    for key in ("file_path", "path", "notebook_path"):
        value = tool_input.get(key)
        if isinstance(value, str) and value:
            path = Path(value).expanduser()
            hints.append(path if path.is_absolute() else cwd / path)
    return tuple(hints)


def tool_use_summary(data: dict[str, Any]) -> tuple[str, str | None]:
    """返回一条工具调用的简短描述和未截断的文件名。"""
    name = data.get("name", "?")
    args = data.get("input", {})
    path = args.get("file_path") if isinstance(args, dict) else None
    if isinstance(args, dict) and name in ("Read", "Write", "Edit"):
        detail = str(args.get("file_path", ""))[:80]
    elif isinstance(args, dict) and name == "Bash":
        detail = str(args.get("command", ""))[:80]
    elif isinstance(args, dict) and name in ("Glob", "Grep"):
        detail = str(args.get("pattern", ""))[:60]
    else:
        detail = str(args)[:60]
    return f"{name}({detail})", str(path) if path else None


def notification_errors(data: dict[str, Any]) -> list[str]:
    """将原生重试通知转换为可供评估器使用的错误摘要。"""
    return ["API rate limit"] if data.get("subtype") == "api_retry" else []
