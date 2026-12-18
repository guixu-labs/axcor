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

"""读取项目兼容的 OpenCode 模型清单并探测供应商。"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient

logger = logging.getLogger(__name__)


def _parse_jsonc(path: Path) -> dict[str, Any]:
    """Parse a JSONC file (JSON with // and /* */ comments)."""
    import re

    text = path.read_text(encoding="utf-8")
    # Remove // comments only outside strings (preceded by comma, brace, bracket, whitespace, or at line start)
    text = re.sub(r"(^|\s|,|\{|\[|\])\s*//.*$", r"\1", text, flags=re.MULTILINE)
    # Remove /* */ comments
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.DOTALL)
    return json.loads(text)


def _resolve_opencode_config_path() -> Path | None:
    """Resolve the opencode config file path (cross-platform)."""
    import sys

    # Check OPENCODE_CONFIG env first
    env_path = os.environ.get("OPENCODE_CONFIG")
    if env_path:
        p = Path(env_path)
        if p.exists():
            return p
    # Platform-specific default
    if sys.platform == "win32":
        base = Path(os.environ.get("APPDATA", ""))
    else:
        base = Path.home() / ".config"
    config_path = base / "opencode" / "opencode.jsonc"
    return config_path if config_path.exists() else None


def list_providers() -> tuple[list[dict[str, Any]], str | None]:
    """Read opencode.jsonc and return (providers_list, current_default_model).

    每个 provider 条目含 provider、name、baseURL 与 models（模型名列表）。
    """
    config_path = _resolve_opencode_config_path()
    if not config_path:
        return [], None
    try:
        data = _parse_jsonc(config_path)
    except Exception:
        logger.warning("Failed to parse opencode config: %s", config_path)
        return [], None

    providers_raw = data.get("provider", {})
    result: list[dict[str, Any]] = []
    for provider_key, provider_cfg in (providers_raw or {}).items():
        if not isinstance(provider_cfg, dict):
            continue
        models = list((provider_cfg.get("models") or {}).keys())
        result.append(
            {
                "provider": provider_key,
                "name": provider_cfg.get("name", provider_key),
                "baseURL": (provider_cfg.get("options") or {}).get("baseURL", ""),
                "models": models,
            }
        )
    # Default model from provider list (first provider's first model with "/")
    default_model = None
    for p in result:
        for m in p["models"]:
            default_model = f"{p['provider']}/{m}"
            break
        if default_model:
            break
    return result, default_model


async def probe_model(model: str) -> dict[str, Any]:
    """使用已配置的连接信息探测指定供应商的模型。"""
    if not model or "/" not in model:
        return {"success": False, "error": "Invalid model format, use provider/model"}

    provider_key, _, bare_model = model.partition("/")
    providers, _ = list_providers()
    provider_cfg = next((p for p in providers if p["provider"] == provider_key), None)
    if not provider_cfg or not provider_cfg["baseURL"]:
        return {
            "success": False,
            "error": f"Provider {provider_key} not found in opencode config",
        }

    config_path = _resolve_opencode_config_path()
    if not config_path:
        return {"success": False, "error": "opencode config not found"}
    try:
        raw = _parse_jsonc(config_path)
        api_key = raw.get("provider", {}).get(provider_key, {}).get("options", {}).get("apiKey", "")
    except Exception:
        return {"success": False, "error": "Failed to read opencode config"}
    if not api_key:
        return {"success": False, "error": f"No API key configured for provider {provider_key}"}

    sdk_env = {
        "ANTHROPIC_API_KEY": api_key,
        "ANTHROPIC_BASE_URL": provider_cfg["baseURL"],
        "ANTHROPIC_AUTH_TOKEN": api_key,
    }
    client = AnthropicHttpClient()
    try:
        result = await client.request(
            prompt="你好，请直接回答：你的模型名称、版本、开发公司分别是什么？",
            model=bare_model,
            env=sdk_env,
        )
    except Exception as exc:
        return {"success": False, "error": str(exc), "response": ""}
    if result.is_error:
        return {"success": False, "error": result.error, "response": ""}
    return {"success": True, "error": "", "response": result.text.strip()}
