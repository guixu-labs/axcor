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

"""Codex CLI 历史和子代理进度共用的 rollout 解析。"""

from __future__ import annotations

import json
import logging
import re
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.transcript_types import RawInteraction, ToolCallInfo

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from pathlib import Path

logger = logging.getLogger(__name__)


def _record_payload(record: dict[str, Any]) -> dict[str, Any]:
    """读取记录 payload，非字典时返回空。"""
    payload = record.get("payload", {})
    return payload if isinstance(payload, dict) else {}


def _content_blocks_text(content: Any) -> str:
    """拼接内容块里的文本。"""
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for block in content:
        if isinstance(block, dict) and block.get("text"):
            parts.append(str(block["text"]))
    return "\n".join(parts)


def _function_output_status(text: str, *, is_command: bool) -> bool | None:
    """从真实输出内容推断失败态，无法判定时返回未知。"""
    if is_command:
        match = re.search(r"Process exited with code (-?\d+)", text)
        if match is not None:
            return int(match.group(1)) != 0
    for line in text.splitlines():
        try:
            output = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(output, dict) and output.get("error") is not None:
            return True
    return None


class RolloutReader:
    """解析 Codex rollout，按调用方需要处理展示长度。"""

    def __init__(self, format_text: Callable[[str], str] = str) -> None:
        self._format_text = format_text
        self.last_ordinal = -1
        self.task_completed = False
        self._result_ids: set[str] = set()
        self._command_call_ids: set[str] = set()
        self._pending_command_outputs: dict[str, dict[str, Any]] = {}

    def read_messages(self, lines: Iterable[bytes]) -> list[dict[str, Any]]:
        """按序消费完整 JSONL 行并去重，返回新增进度消息。"""
        messages: list[dict[str, Any]] = []
        for raw_line in lines:
            try:
                record = json.loads(raw_line)
            except json.JSONDecodeError:
                logger.debug("忽略无法解析的 rollout 行: %r", raw_line[:120])
                continue
            if not isinstance(record, dict) or self._seen(record):
                continue
            messages.extend(self._record_messages(record))
        if self.task_completed and self._pending_command_outputs:
            self._result_ids.update(self._pending_command_outputs)
            messages.extend(self._pending_command_outputs.values())
            self._pending_command_outputs.clear()
        return messages

    def _seen(self, record: dict[str, Any]) -> bool:
        """按 ordinal 去重历史记录。"""
        ordinal = record.get("ordinal")
        if not isinstance(ordinal, int):
            return False
        if ordinal <= self.last_ordinal:
            return True
        self.last_ordinal = ordinal
        return False

    def _record_messages(self, record: dict[str, Any]) -> list[dict[str, Any]]:
        """按记录类型归一为进度消息。"""
        record_type = str(record.get("type") or "")
        payload = _record_payload(record)
        if record_type == "response_item":
            return self._response_item_messages(payload)
        if record_type == "event_msg":
            return self._event_messages(payload)
        return []

    def _response_item_messages(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """归一 response_item 记录。"""
        payload_type = str(payload.get("type") or "")
        if payload_type == "function_call":
            call_id = str(payload.get("call_id") or payload.get("id") or "")
            if str(payload.get("name") or "") == "exec_command":
                self._command_call_ids.add(call_id)
            tool_input: Any = payload.get("arguments")
            if isinstance(tool_input, str):
                try:
                    tool_input = json.loads(tool_input)
                except json.JSONDecodeError:
                    tool_input = {"arguments": tool_input}
            if not isinstance(tool_input, dict):
                tool_input = {"arguments": tool_input}
            return [
                {
                    "type": "tool_use",
                    "name": str(payload.get("name") or ""),
                    "id": call_id,
                    "input": tool_input,
                }
            ]
        if payload_type == "function_call_output":
            call_id = str(payload.get("call_id") or payload.get("id") or "")
            is_command = call_id in self._command_call_ids
            output = payload.get("output")
            content = output if isinstance(output, str) else _content_blocks_text(output)
            is_error = _function_output_status(content, is_command=is_command)
            if call_id in self._command_call_ids:
                if call_id not in self._result_ids:
                    self._pending_command_outputs[call_id] = {
                        "type": "tool_result",
                        "tool_use_id": call_id,
                        "content": self._format_text(content),
                        "is_error": is_error,
                    }
                return []
            return self._tool_result(
                call_id,
                self._format_text(content),
                is_error=is_error,
            )
        if payload_type == "reasoning":
            text = _content_blocks_text(payload.get("content"))
            if not text.strip():
                text = _content_blocks_text(payload.get("summary"))
            if text.strip():
                return [{"type": "thinking", "text": self._format_text(text)}]
        return []

    def _event_messages(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """归一 event_msg 记录。"""
        payload_type = str(payload.get("type") or "")
        if payload_type == "task_complete":
            self.task_completed = True
            return []
        if payload_type != "item_completed":
            return []
        item = payload.get("item", {})
        if not isinstance(item, dict):
            return []
        item_type = str(item.get("type") or "")
        if item_type == "CommandExecution":
            exit_code = item.get("exit_code")
            status = str(item.get("status") or "").lower()
            if status in {"failed", "declined"} or exit_code not in (None, 0, "0"):
                is_error = True
            elif status == "completed" or exit_code in (0, "0"):
                is_error = False
            else:
                is_error = None
            content = str(
                item.get("aggregated_output") or item.get("stdout") or item.get("stderr") or ""
            )
            call_id = str(item.get("id") or "")
            messages = self._tool_result(
                call_id,
                self._format_text(content),
                is_error=is_error,
            )
            self._pending_command_outputs.pop(call_id, None)
            return messages
        if item_type == "AgentMessage":
            text = _content_blocks_text(item.get("content"))
            if text.strip():
                return [{"type": "text", "text": self._format_text(text)}]
        return []

    def _tool_result(
        self,
        call_id: str,
        content: str,
        *,
        is_error: bool | None,
    ) -> list[dict[str, Any]]:
        """按 call_id 去重工具结果。"""
        if not call_id or call_id in self._result_ids:
            return []
        self._result_ids.add(call_id)
        return [
            {
                "type": "tool_result",
                "tool_use_id": call_id,
                "content": content,
                "is_error": is_error,
            }
        ]


class _HistoryReader(RolloutReader):
    """历史需要用户输入和时间，进度消息的格式不变。"""

    def read_all(self, lines: Iterable[bytes]) -> list[dict[str, Any]]:
        """历史只读一次，文件结束时也返回尚未收到命令完成事件的协议结果。"""
        messages = self.read_messages(line for line in lines if line.strip())
        messages.extend(self._pending_command_outputs.values())
        return messages

    def _record_messages(self, record: dict[str, Any]) -> list[dict[str, Any]]:
        """只在历史读取时加入用户消息和原始时间戳。"""
        payload = _record_payload(record)
        timestamp = record.get("timestamp") or ""
        if (
            record.get("type") == "response_item"
            and payload.get("type") == "message"
            and payload.get("role") == "user"
        ):
            text = _content_blocks_text(payload.get("content"))
            return [{"type": "user", "text": text, "timestamp": timestamp}] if text.strip() else []
        messages = super()._record_messages(record)
        if payload.get("type") == "function_call_output":
            call_id = str(payload.get("call_id") or payload.get("id") or "")
            if pending := self._pending_command_outputs.get(call_id):
                pending["timestamp"] = timestamp
        for message in messages:
            message["timestamp"] = timestamp
        return messages


def read_rollout(path: Path) -> list[RawInteraction]:
    """读取单个文件，按原生调用 ID 将工具结果填回对应的调用。"""
    with path.open("rb") as stream:
        messages = _HistoryReader().read_all(stream)
    rows: list[RawInteraction] = []
    calls: dict[str, ToolCallInfo] = {}
    for msg in messages:
        kind = msg["type"]
        row = RawInteraction(role="assistant", timestamp=msg.get("timestamp", ""))
        if kind == "tool_use":
            call = ToolCallInfo(
                tool_call_id=msg["id"],
                tool_name=msg["name"],
                args_json=json.dumps(msg["input"], ensure_ascii=False),
                state="pending",
            )
            calls[call.tool_call_id] = call
            row.tool_calls = [call]
        elif kind == "tool_result":
            call_id = msg["tool_use_id"]
            state = {True: "error", False: "ok", None: "unknown"}[msg["is_error"]]
            if matched := calls.pop(call_id, None):
                matched.result_json = msg["content"]
                matched.state = state
                continue
            row.role = "tool"
            row.tool_calls = [
                ToolCallInfo(tool_call_id=call_id, result_json=msg["content"], state=state)
            ]
        elif kind == "thinking":
            row.reasoning = msg["text"]
            row.content = f"<thinking>{row.reasoning}</thinking>"
        else:
            row.role = "user" if kind == "user" else "assistant"
            row.content = msg["text"]
        rows.append(row)
    return rows
