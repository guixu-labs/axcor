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

"""Driver-agnostic hook contract.

Each driver runtime exposes tool-use / stop interception differently:
  - claude_cli  : tool/stop hooks POST to the HTTP hook server; subagent
                  lifecycle callbacks come from the transcript poller.
  - claude_sdk  : claude_agent_sdk's in-process Python hook callbacks
                  (ClaudeAgentOptions.hooks).
  - opencode    : (future) its own mechanism.
  - codex_cli   : command hook 回流 Stop / Subagent 事件。

The orchestrator supplies a single ``DriverHooks`` bundle with callbacks keyed
by the *Workflow Controller* session id. Each driver is responsible for translating its
native hook payload into the CC-style ``data`` dict and translating the CC-style
result back. This keeps the reviewer decision logic in one place
(orchestrator) and confines per-runtime quirks to each driver.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path

# (workflow_controller_session_id, data) -> CC hook output dict | None
# PreToolUse data carries at least {"tool_name", "tool_input"}.
# Stop data carries at least {"last_assistant_message"}.
HookHandler = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any] | None]]

# (workflow_controller_session_id, data) -> None — notification only (no CC decision).
# Subagent data carries {"agent_id", "agent_type"} (+ "agent_transcript_path"
# on stop; + "messages" (incremental new blocks) on progress). Used to track
# in-flight sub-agents, wake waiting sessions, and emit subagent events.
SubagentHandler = Callable[[str, dict[str, Any]], Awaitable[None]]
ToolNotificationHandler = Callable[[str, dict[str, Any]], Awaitable[None]]

# (workflow_controller_session_id, tool_input) -> answer string. opencode gate entry: the
# worker called the gate MCP tool (AskUserQuestion-equivalent); the orchestrator
# resolves an answer (auto: reviewer; manual: human via the manual queue) and
# the driver returns it as the tool result. ``tool_input`` is the raw AUQ-shaped
# dict ``{"questions": [...]}``; the orchestrator parses it. Driver-layer
# primitive (dict, not core's AskQuestion) to avoid a layer leak.
GateQuestionHandler = Callable[[str, dict[str, Any]], Awaitable[str]]

# () -> {"subagent_hints": {type: [hint, ...]}, "instructions": [...]}.
# Overlay seam — only opencode consumes; SDK/CLI get an empty snapshot.
OverlaysGetter = Callable[[], dict[str, Any]]


class SubagentProgressBridge:
    """会话级子代理进度对账桥，持有当前查询的监视器。"""

    def __init__(self) -> None:
        self._monitor: Any | None = None

    def register(self, monitor: Any) -> None:
        """登记当前查询的监视器。"""
        self._monitor = monitor

    def unregister(self, monitor: Any) -> None:
        """移除已结束查询的监视器。"""
        if self._monitor is monitor:
            self._monitor = None

    async def notify_started(self, child_thread_id: str) -> None:
        """转发 SubagentStart 给当前监视器。"""
        if self._monitor is not None:
            await self._monitor.notify_subagent_started(child_thread_id)

    async def notify_stopped(self, child_thread_id: str) -> None:
        """转发 SubagentStop 给当前监视器。"""
        if self._monitor is not None:
            await self._monitor.notify_subagent_stopped(child_thread_id)


@dataclass(frozen=True)
class HookTarget:
    """当前会话使用的工作区和 Hook Server 地址。"""

    project_dir: Path
    host: str
    port: int

    def write_http_hooks(self) -> None:
        """按当前服务地址写入项目的 HTTP hooks。"""
        from workflow_controller.hooks.hook_config import HookConfigGenerator

        HookConfigGenerator(port=self.port, host=self.host).write_settings(self.project_dir)


@dataclass
class DriverHooks:
    """Hook callbacks the orchestrator hands to a driver for one session."""

    session_id: str
    # 通用 Hook Server base URL；需要子进程回连 Hook Server 的 runtime 可用。
    hook_server_base_url: str | None = None
    on_pre_tool_use: HookHandler | None = None
    on_post_tool_use: ToolNotificationHandler | None = None
    file_change_hook_url: str | None = None
    file_changes_enabled: Callable[[], bool] | None = None
    on_stop: HookHandler | None = None
    on_subagent_start: SubagentHandler | None = None
    on_subagent_progress: SubagentHandler | None = None
    on_subagent_stop: SubagentHandler | None = None
    subagent_progress_bridge: SubagentProgressBridge | None = None
    # opencode only (cc has native AskUserQuestion). When set, the opencode
    # driver starts a per-query in-process MCP gate server (see opencode.gate)
    # so the worker can call the gate tool; None → no gate (graceful).
    on_gate_question: GateQuestionHandler | None = None
    # Overlay seam (opencode-only; SDK/CLI get empty). See OverlaysGetter.
    get_overlays: OverlaysGetter | None = None
    auto_compaction: bool = False
    # 当前 runtime 的 hooks 配置已通过托管校验。
    runtime_hook_config_valid: Callable[[], bool] | None = None
