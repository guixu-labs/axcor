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

"""Claude CLI HTTP Hook 和 SDK 回调的消息转换。"""

from __future__ import annotations

import asyncio
from typing import Any

from workflow_controller.driver.claude.context import summarize_subagent_transcript
from workflow_controller.session.events import extract_tool_arg, extract_tool_error


def is_question_tool(data: dict[str, Any]) -> bool:
    """识别需要控制端答复的工具。"""
    return data.get("tool_name") == "AskUserQuestion"


def pre_tool_use_denial(feedback: str) -> dict[str, Any]:
    """将控制端决策编码为 Claude CLI 和 SDK 共用的 PreToolUse 响应。"""
    return {
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "deny",
            "permissionDecisionReason": feedback,
        },
    }


async def normalize_subagent_stop(data: dict[str, Any]) -> dict[str, Any]:
    """仅为缺少正文或用量的回调读取原生转录，保留显式空文本和零用量。"""
    payload = dict(data)
    path = payload.pop("agent_transcript_path", None)
    if payload.get("content") is None or payload.get("total_tokens") is None:
        tokens, content = 0, ""
        if isinstance(path, str) and path:
            tokens, content = await asyncio.to_thread(summarize_subagent_transcript, path)
        if payload.get("content") is None:
            payload["content"] = content
        if payload.get("total_tokens") is None:
            payload["total_tokens"] = tokens
    return payload


def post_tool_result(data: dict[str, Any]) -> tuple[object, bool]:
    """统一处理工具结果中顶层和嵌套的失败标志，供工具事件及文件归因共用。"""
    response = data.get("tool_response")
    nested_error = isinstance(response, dict) and response.get("is_error")
    return data.get("tool_response", data.get("tool_output")), bool(
        data.get("is_error") or nested_error
    )


def post_tool_summary(data: dict[str, Any]) -> dict[str, Any]:
    """将 PostToolUse 与 PostToolUseFailure 转为统一的工具调用摘要。"""
    tool_input = data.get("tool_input")
    response, is_error = post_tool_result(data)
    response = response if isinstance(response, dict) else {}
    summary = {
        "name": data.get("tool_name", ""),
        "arg": extract_tool_arg(tool_input if isinstance(tool_input, dict) else {}),
        "tool_use_id": data.get("tool_use_id", ""),
        "is_error": is_error,
    }
    if is_error:
        error = extract_tool_error(response.get("content", "")) or extract_tool_error(
            data.get("tool_error", "")
        )
        if error:
            summary["error"] = error
    return summary
