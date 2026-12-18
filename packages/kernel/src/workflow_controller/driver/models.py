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

"""模型目录、连通性检查与单次评审请求的入口。"""

from __future__ import annotations

from typing import Any


def list_providers() -> tuple[list[dict[str, Any]], str | None]:
    """既有模型选择接口从本机模型目录取值。"""
    from workflow_controller.driver.opencode.models import list_providers as read_catalog

    return read_catalog()


async def probe_model(model: str) -> dict[str, Any]:
    """使用与模型清单相同的配置源。"""
    from workflow_controller.driver.opencode.models import probe_model as probe

    return await probe(model)


async def request_review(
    *,
    prompt: str,
    model: str,
    env: dict[str, str],
    timeout: float,
    thinking_budget_tokens: int,
    max_tokens: int,
    thinking_type: str,
) -> str:
    """只发出一次无工具的评审请求，向上层返回文本或可供轮换策略判断的错误。"""
    from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient

    result = await AnthropicHttpClient(timeout=timeout).request(
        prompt=prompt,
        model=model,
        env=env,
        thinking_budget_tokens=thinking_budget_tokens,
        max_tokens=max_tokens,
        thinking_type=thinking_type,
    )
    if result.is_error:
        raise RuntimeError(f"reviewer HTTP error: {result.error[:200]}")
    text = result.text.strip()
    if not text:
        raise RuntimeError("reviewer HTTP error: response has no text content")
    return text
