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

"""Interpret recorded tool calls without accessing the archive or workspace."""

from __future__ import annotations

from typing import Any

_TOOL_NAME_ALIASES = {
    "Agent": "task",
    "Write": "write",
    "Edit": "edit",
    "Bash": "bash",
    "Read": "read",
    "Glob": "glob",
    "Grep": "grep",
    "MultiEdit": "multi_edit",
}


def _argument(args: dict[str, Any], primary: str, alias: str) -> Any:
    """Prefer the original spelling even when its value is false or empty."""
    value = args.get(primary)
    return value if value is not None else args.get(alias)


class ArchiveTools:
    """Normalize archived tool names and replay their text substitutions."""

    supported_frameworks = frozenset({"opencode", "claude-code-proxy"})

    @staticmethod
    def normalize_tool_name(name: str) -> str:
        """Preserve unknown tools, including case-sensitive extension names."""
        return _TOOL_NAME_ALIASES.get(name, name)

    @staticmethod
    def file_path(args: dict[str, Any]) -> str:
        """Get the recorded path before workspace remapping."""
        return str(_argument(args, "filePath", "file_path") or "")

    @staticmethod
    def apply_edits(content: str, tool: str, args: dict[str, Any]) -> tuple[str, list[int]]:
        """Apply normalized edits in order and report the indices of unmatched edits."""
        if tool == "edit":
            edits = [args]
        elif tool == "multi_edit":
            edits = args.get("edits") or []
        else:
            raise ValueError(f"Unsupported edit tool: {tool}")

        missed = []
        for index, edit in enumerate(edits):
            if not isinstance(edit, dict):
                continue
            old = str(_argument(edit, "oldString", "old_string") or "")
            if not old:
                continue
            if old not in content:
                missed.append(index)
                continue
            new = str(_argument(edit, "newString", "new_string") or "")
            # Historical single edits replace every match. MultiEdit defaults to the first.
            replace_all = tool == "edit" or _argument(edit, "replace_all", "replaceAll")
            content = content.replace(old, new, -1 if replace_all else 1)
        return content, missed
