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
  - claude_cli  : tool, stop and subagent hooks POST to the HTTP hook server.
  - claude_sdk  : claude_agent_sdk's in-process Python hook callbacks
                  (ClaudeAgentOptions.hooks).
  - opencode    : MCP questions and per-process file change callbacks.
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

from workflow_controller.driver.claude import hooks as claude
from workflow_controller.driver.claude.hook_config import HookConfigGenerator
from workflow_controller.driver.codex.hooks import CodexHookConfigWriter
from workflow_controller.driver.factory import canonical_driver_id

if TYPE_CHECKING:
    from pathlib import Path

# HTTP 工具钩子和 SDK 回调共用相同的工具协议，控制层只消费解码结果。
is_question_tool = claude.is_question_tool
pre_tool_use_denial = claude.pre_tool_use_denial
post_tool_summary = claude.post_tool_summary
post_tool_result = claude.post_tool_result

# (workflow_controller_session_id, data) -> CC hook output dict | None
# PreToolUse data carries at least {"tool_name", "tool_input"}.
# Stop data carries at least {"last_assistant_message"}.
HookHandler = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any] | None]]

# (workflow_controller_session_id, data) -> None — notification only (no CC decision).
# Subagent data carries {"agent_id", "agent_type"} (+ "content" and "total_tokens"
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
    # Codex and OpenCode install the question tool when this callback is present.
    on_gate_question: GateQuestionHandler | None = None
    # Overlay seam (opencode-only; SDK/CLI get empty). See OverlaysGetter.
    get_overlays: OverlaysGetter | None = None
    auto_compaction: bool = False
    # 当前 runtime 的 hooks 配置已通过托管校验。
    runtime_hook_config_valid: Callable[[], bool] | None = None


def run_command_hook(driver_id: str, event: str) -> int:
    """把现有的 CLI 命令交给对应的原生 Hook 适配器。"""
    if driver_id == "codex_cli":
        from workflow_controller.driver.codex.hooks import run_codex_hook

        return run_codex_hook(event)
    raise ValueError(f"Unsupported command hook driver: {driver_id}")


def managed_hook_validator(
    driver_id: str | None,
    current: Callable[[], tuple[Path, str, int] | None],
) -> Callable[[], bool] | None:
    """按已选驱动装配配置检查，每次查询重新确认服务、目录和磁盘配置。"""
    if driver_id not in {"codex_cli", "claude_cli"}:
        return None
    initial = current()
    if initial is None:
        return None
    if driver_id == "codex_cli":
        CodexHookConfigWriter().prepare(initial[0])

    def check() -> bool:
        active = current()
        if active is None:
            return False
        project, host, port = active
        if driver_id == "codex_cli":
            return CodexHookConfigWriter().is_managed(project)
        return HookConfigGenerator(port=port, host=host).has_managed_hooks(project)

    return check


def block_stop(feedback: str) -> dict[str, str]:
    """编码 CLI 与 SDK 共用的 Stop 拒绝响应。"""
    return {"decision": "block", "reason": feedback}


async def normalize_subagent_stop(driver_id: str | None, data: dict[str, Any]) -> dict[str, Any]:
    """按绑定驱动解码子代理回调，兼容仅带原生路由 ID 的旧 HTTP 回调。"""
    runtime = canonical_driver_id(driver_id) if driver_id is not None else None
    if runtime in (None, "claude_cli", "claude_sdk") and "codex_input" not in data:
        return await claude.normalize_subagent_stop(data)
    return data
