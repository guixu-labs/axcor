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

"""为交接插件提供独立于 Agent 存储格式的上下文和快照接口。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.driver.claude import context as claude
from workflow_controller.driver.factory import canonical_driver_id
from workflow_controller.driver.opencode import context as opencode

if TYPE_CHECKING:
    from pathlib import Path


def supports_context_monitor(runtime: str | None) -> bool:
    """是否可以对运行中的父会话和子会话读取用量及保存快照。"""
    return canonical_driver_id(runtime or "") in {"opencode", "claude_cli", "claude_sdk"}


def read_main_context(
    runtime: str, cwd: str, session_id: str, env: dict[str, str] | None = None
) -> int:
    """查询主会话最近一次可用的输入占用。"""
    return _context(runtime, cwd, session_id, None, env)


def read_subagent_context(
    runtime: str, cwd: str, parent_id: str, agent_id: str, env: dict[str, str] | None = None
) -> int:
    """查询属于指定父会话的子代理用量。"""
    return _context(runtime, cwd, agent_id, parent_id, env)


def _context(
    runtime: str, cwd: str, sid: str, parent: str | None, env: dict[str, str] | None
) -> int:
    """优先使用轻量尾读，避免监控时重建整个会话。"""
    if runtime == "opencode":
        return opencode.read_context(sid, parent, {"PWD": cwd, **(env or {})})
    if canonical_driver_id(runtime) in {"claude_cli", "claude_sdk"}:
        try:
            path = (
                claude.claude_main_transcript_path(cwd, sid, env)
                if parent is None
                else claude.claude_transcript_path(cwd, parent, sid, env)
            )
            return claude.read_claude_context(path)
        except (OSError, ValueError):
            return 0
    return 0


def snapshot_main_source(
    runtime: str, cwd: str, session_id: str, target: Path, env: dict[str, str] | None = None
) -> bool:
    """保存主会话原生快照。"""
    return _snapshot(runtime, cwd, session_id, None, target, env)


def snapshot_source(
    runtime: str,
    cwd: str,
    parent_id: str,
    agent_id: str,
    target: Path,
    env: dict[str, str] | None = None,
) -> bool:
    """保存子会话原生快照。"""
    return _snapshot(runtime, cwd, agent_id, parent_id, target, env)


def _snapshot(
    runtime: str, cwd: str, sid: str, parent: str | None, target: Path, env: dict[str, str] | None
) -> bool:
    """快照保留回放需要的原始记录。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    if runtime == "opencode":
        return opencode.snapshot(sid, parent, target, {"PWD": cwd, **(env or {})})
    if canonical_driver_id(runtime) in {"claude_cli", "claude_sdk"}:
        try:
            path = (
                claude.claude_main_transcript_path(cwd, sid, env)
                if parent is None
                else claude.claude_transcript_path(cwd, parent, sid, env)
            )
            return claude.snapshot(path, target)
        except (OSError, ValueError):
            return False
    return False
