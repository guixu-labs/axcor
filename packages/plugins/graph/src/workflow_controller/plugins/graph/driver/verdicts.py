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

"""Structured Agent verdicts: transport is a reply, never a prose keyword search."""

from __future__ import annotations

import json
import re
from typing import Any

SCHEMA = "workflow-controller/verdict@1"
MAX_CORRECTIONS = 3


def binding(graph_id: str, generation: int, node_id: str, attempt: int) -> dict[str, Any]:
    """构造唯一对应当前节点尝试的标识。"""
    return {"graph_id": graph_id, "generation": generation, "node_id": node_id, "attempt": attempt}


def instructions(expected: dict[str, Any]) -> str:
    """生成带验收身份的回执模板。"""
    example = {
        "schema": SCHEMA,
        **expected,
        "verdict": "fail",
        "reason": "依据实际验收证据填写结论及原因",
    }
    return (
        "## Controller 结构化裁决回传\n"
        "上文的验收项目、范围和证据要求不变。本节统一结论的回传格式，覆盖上文可能存在的 PASS/FAIL 末行格式要求。\n"
        "完成验收后，最后一条回复必须只包含一个 JSON 对象，不附报告正文或 PASS/FAIL 文本行。"
        "详细检查证据仍按原要求保留。全部验收条件满足才将 verdict 设为 pass；任一条件不满足或证据不足则设为 fail。"
        "reason 必须为非空字符串，概括真实依据。不要为了适配格式改变实际结论。\n"
        "schema、graph_id、generation、node_id、attempt 必须与下面给定值完全一致；"
        "verdict 只能是 pass 或 fail。JSON 由 Controller 从本验收会话的结果直接读取，无需运行裁决脚本或写裁决文件。\n"
        + json.dumps(example, ensure_ascii=False)
        + "\n"
    )


def correction_prompt(expected: dict[str, Any], errors: list[str]) -> str:
    """要求原会话仅补正验收回执。"""
    return (
        "Controller 未收到有效的结构化裁决，以下是本次格式校验发现的全部问题：\n"
        + "\n".join("- " + error for error in errors)
        + "\n请在同一个验收会话中，依据已经完成的检查和已有证据补正裁决。"
        "不要重新编译、重跑已完成的测试、修改被验收产物或放宽验收要求。"
        "不能把无效回执当作业务测试失败；也不能为通过格式校验伪造 pass。\n" + instructions(expected)
    )


def _unique_object(pairs):
    """拒绝同名字段造成的歧义。"""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field: " + key)
        result[key] = value
    return result


def parse(text: str, expected: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
    """解析严格绑定本次尝试的回执并列出格式错误。"""
    value = (text or "").strip()
    # A single enclosing Markdown fence is transport decoration, not prose.
    fence = re.fullmatch(r"```(?:json)?\s*\n(.*?)\n```", value, re.DOTALL | re.IGNORECASE)
    if fence:
        value = fence.group(1).strip()
    try:

        def invalid_constant(value):
            """拒绝 JSON 之外的数值。"""
            raise ValueError("invalid JSON constant: " + value)

        receipt = json.loads(
            value, object_pairs_hook=_unique_object, parse_constant=invalid_constant
        )
    except (ValueError, TypeError, RecursionError) as exc:
        return None, ["Expected one JSON verdict object: " + str(exc)[:240]]
    if not isinstance(receipt, dict):
        return None, ["Verdict must be a JSON object"]
    errors = []
    if receipt.get("schema") != SCHEMA:
        errors.append("schema must equal " + SCHEMA)
    for key, wanted in expected.items():
        actual = receipt.get(key)
        if type(actual) is not type(wanted) or actual != wanted:
            errors.append(key + " must equal " + json.dumps(wanted, ensure_ascii=False))
    if receipt.get("verdict") not in ("pass", "fail"):
        errors.append("verdict must be pass or fail")
    if not isinstance(receipt.get("reason"), str) or not receipt["reason"].strip():
        errors.append("reason must be a nonempty string")
    allowed = {"schema", "verdict", "reason", "evidence", *expected}
    if set(receipt) - allowed:
        errors.append("Unknown verdict fields: " + ", ".join(sorted(set(receipt) - allowed)))
    if "evidence" in receipt and (
        not isinstance(receipt["evidence"], list)
        or any(not isinstance(item, str) or not item.strip() for item in receipt["evidence"])
    ):
        errors.append("evidence must be a list of nonempty strings")
    return (None, errors) if errors else (receipt, [])
