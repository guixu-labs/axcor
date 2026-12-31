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

"""Provider probing and candidate-validation helpers.

Everything here is free of rotator instance state: the functions take the
provider under test plus explicit collaborators, so ``AuthRotator`` methods stay
thin and every helper can be reasoned about (and tested) in isolation.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import secrets
import tempfile
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.core.auth_rotator.persistence import (
    AuthProvider,
    AuthProviderType,
    KeyStatus,
    ProviderValidation,
    ValidationStatus,
    key_fingerprint,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.core.auth_rotator.key_store import ParsedKey
    from workflow_controller.core.auth_rotator.settings import GlobalSettings
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.driver.provider_env_builder import ProviderSettings

logger = logging.getLogger(__name__)

_INVALID_VALIDATION_RETRY_SECONDS: float = 60.0
_PROBE_KIND_TTL_SECONDS: float = 300.0
_MAX_PROVIDER_SAVE_TOKENS = 128
_WORKER_PROBE_TIMEOUT_S = 3 * 60
_THINKING_PREFERENCES: dict[str, tuple[str, ...]] = {
    "enabled": ("enabled", "adaptive", "omitted", "disabled"),
    "adaptive": ("adaptive", "omitted", "enabled", "disabled"),
    "omitted": ("omitted", "adaptive", "disabled", "enabled"),
    "disabled": ("disabled", "omitted", "adaptive", "enabled"),
}


@dataclass(frozen=True)
class _TestedProvider:
    """Hold a validated draft and its outcome until its save token is invalidated."""

    entry: dict[str, str] = field(repr=False)
    provider: AuthProvider = field(repr=False)
    fingerprint: str
    default_model: str
    catalog_digest: str | None
    draft_fingerprint: str


def _validation_cache_fresh(validation: ProviderValidation) -> bool:
    """Return True when a cached worker or reviewer validation is still fresh."""
    if validation.status == ValidationStatus.VALID:
        return True
    if validation.status != ValidationStatus.INVALID or validation.checked_at is None:
        return False
    return (time.time() - validation.checked_at.timestamp()) < _INVALID_VALIDATION_RETRY_SECONDS


def _sanitize_probe_error(raw: Any, key: str | None, max_chars: int | None = None) -> str:
    """Normalize a raw probe error to single-line text with the key masked."""
    if isinstance(raw, str):
        text = raw
    else:
        try:
            text = json.dumps(raw, ensure_ascii=False, default=str)
        except Exception:
            text = str(raw)
    if key:
        text = text.replace(key, "***")
    text = " ".join(text.split())
    if max_chars is not None and len(text) > max_chars:
        text = text[:max_chars] + "..."
    return text


def _reviewer_http_status_error(status: int) -> str:
    """Translate an HTTP status from a reviewer probe into a diagnostic message."""
    if status in (401, 403):
        return f"Reviewer authentication failed (HTTP {status})."
    if status == 404:
        return "Reviewer Anthropic Messages endpoint not found (HTTP 404)."
    if status == 429:
        return "Reviewer rate limited (HTTP 429)."
    if status >= 500:
        return f"Reviewer provider error (HTTP {status})."
    return f"Reviewer request rejected (HTTP {status})."


def _normalize_reviewer_probe_error(raw_error: str) -> str:
    """Normalize raw reviewer HTTP probe errors into stable diagnostic messages."""
    from workflow_controller.driver.claude.anthropic_http import (
        ANTHROPIC_MESSAGES_FORMAT_ERROR,
    )

    known_errors = {
        ANTHROPIC_MESSAGES_FORMAT_ERROR,
        "output reached max_tokens",
        "thinking response has no text block",
        "response has no text content",
        "reviewer response has no text content",
    }
    if raw_error in known_errors:
        return raw_error
    status_match = re.search(r"\bHTTP (\d{3})\b", raw_error)
    if status_match:
        return _reviewer_http_status_error(int(status_match.group(1)))
    lowered = raw_error.lower()
    if "token" in lowered and "required" in lowered:
        return "Reviewer credentials are required."
    for marker in ("timeout", "timed out", "connecterror", "connection"):
        if marker in lowered:
            return "Reviewer provider unreachable."
    return "Reviewer request failed."


async def _probe_provider_kind_http(
    cache: dict[str, tuple[str, float]],
    key: str,
    base_url: str,
    model: str = "",
) -> str | None:
    """对 base_url 实测协议，返回 opencode 应用的 ai-sdk 包名。

    两种协议打不同路径（OpenAI 兼容 → POST {base}/chat/completions，
    Bearer；Anthropic 兼容 → POST {base}/messages，x-api-key——base_url
    惯例已含版本段 /v1，直接拼 /messages，与 @ai-sdk/anthropic 的拼接
    规则一致）。各发一个 1-token 最小请求，先试 OpenAI 风格再试
    Anthropic（自建网关多为 OpenAI 风格，先试可省一次往返）；2xx 须响应体
    形状与协议匹配（网关把错误包成 200 + 错误 JSON 时状态码不代言协议），
    401/403（端点在、key 问题）即判定协议成立，401 场景注入后 opencode
    行为一致。都失败返回 None（不猜，调用方不注入/报错）。

    成功结果按 key/base_url/model 短 TTL 缓存：test-key 刚实测的协议
    在随后保存同一条目（无显式 kind 的候选）时直接复用，不再二次外网
    探测——否则瞬时失败（429/超时）会让刚测试通过的条目无法保存
    （kind=None 不注入 → worker 验证失败）。失败不缓存，可立即重试。
    """
    import httpx

    cache_key = hashlib.sha256(
        "\0".join([key, base_url, model]).encode("utf-8"),
    ).hexdigest()
    now = time.time()
    cached_kind = _fresh_probed_kind(cache, cache_key, now)
    if cached_kind is not None:
        return cached_kind

    bare_model = model.split("/", 1)[-1] if "/" in model else (model or "gpt-4o-mini")
    probes = _build_kind_probes(base_url, key, bare_model)

    for npm, url, headers, body in probes:
        try:
            async with httpx.AsyncClient(timeout=10.0, trust_env=False) as client:
                resp = await client.post(url, json=body, headers=headers)
            # 401/403 = 端点存在但鉴权失败 → 端点在，协议对，key 问题
            # 仍视为协议判定成功（注入后 opencode 会带同样的 key，行为一致）
            confirmed = resp.status_code in (401, 403) or (
                200 <= resp.status_code < 300 and _probe_body_confirms(npm, resp)
            )
            if confirmed:
                cache[cache_key] = (npm, now + _PROBE_KIND_TTL_SECONDS)
                return npm
        except Exception:
            logger.debug("provider kind 探测失败（npm 包 %s），尝试下一候选", npm)
    return None


async def _run_worker_probe(
    provider: AuthProvider,
    *,
    runtime: str,
    fingerprint: str,
    cwd: str | None,
    binding: SubscriptionBinding | None,
    consume: Callable[
        [AuthProvider, str, dict[str, Any], SubscriptionBinding | None], Awaitable[None]
    ],
) -> ProviderValidation:
    """Run one bounded worker probe (3-minute cap) and summarize it as a validation."""
    # driver/error/saw_success 经 dict 传出：超时取消协程后宿主仍能拿到
    # 已创建的 driver 做清理、保留取消前已记录的成功信号
    state: dict[str, Any] = {"driver": None, "error": "", "saw_success": False}
    checked_at = datetime.now(tz=UTC)
    try:
        if cwd:
            await asyncio.wait_for(
                consume(provider, cwd, state, binding), timeout=_WORKER_PROBE_TIMEOUT_S
            )
        else:
            with tempfile.TemporaryDirectory(
                prefix="workflow-controller-provider-probe-",
                ignore_cleanup_errors=True,
            ) as tmp:
                await asyncio.wait_for(
                    consume(provider, tmp, state, binding), timeout=_WORKER_PROBE_TIMEOUT_S
                )
    except TimeoutError:
        state["error"] = f"worker validation timed out after {_WORKER_PROBE_TIMEOUT_S}s"
    except Exception as exc:
        state["error"] = _sanitize_probe_error(str(exc), provider.key)
    finally:
        await _stop_probe_driver(state["driver"])

    if not state["saw_success"] and not state["error"]:
        state["error"] = "worker validation ended without a successful step"
    return ProviderValidation(
        capability=f"worker/{runtime}",
        status=ValidationStatus.VALID if state["saw_success"] else ValidationStatus.INVALID,
        fingerprint=fingerprint,
        checked_at=checked_at,
        quota_exhausted=bool(state.get("quota_exhausted")),
        error=state["error"],
    )


async def _stop_probe_driver(driver: Any) -> None:
    """Stop and kill a temporary probe driver; cleanup failures only leave a log."""
    if driver is None:
        return
    try:
        await driver.stop()
        await driver.kill()
    except Exception:
        logger.debug("provider probe cleanup failed", exc_info=True)


def _confirmed_quota(data: dict[str, Any]) -> bool:
    """仅采信结构化拒绝信号及供应商错误码；不能仅从 429 或消息文本推断。"""
    signal = data.get("limit_signal")
    raw = data.get("raw")
    if (
        not isinstance(signal, dict)
        or signal.get("kind") != "rejected"
        or not isinstance(raw, dict)
    ):
        return False
    payload = raw.get("data", raw)
    if not isinstance(payload, dict):
        return False
    body = payload.get("responseBody", payload)
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except (ValueError, RecursionError):
            return False
    if not isinstance(body, dict):
        return False
    error = body.get("error", body)
    if not isinstance(error, dict):
        return False
    code = error.get("code") or error.get("type")
    return code in (
        "insufficient_quota",
        "quota_exhausted",
        "insufficient_balance",
        "insufficient_credits",
    )


async def _consume_worker_probe_stream(
    provider: AuthProvider,
    *,
    runtime: str,
    settings: ProviderSettings,
    probe_cwd: str,
    state: dict[str, Any],
    binding: SubscriptionBinding | None,
) -> None:
    """执行一次 worker 探测查询；进度经 state 传出（超时取消后宿主仍可见）。"""
    from workflow_controller.driver.factory import create_driver
    from workflow_controller.session.events import EventType

    driver = create_driver(runtime, driver_id=runtime, for_provider_probe=True)
    state["driver"] = driver
    model, driver_env = driver.prepare_model_and_env(
        provider.model or "",
        settings=settings,
        host_env={},
        for_provider_probe=True,
    )
    async for event in driver.query_for_worker_probe(
        "Reply with exactly OK. Do not use tools.",
        model=model,
        cwd=probe_cwd,
        env=driver_env,
        **({"provider_binding": binding} if binding is not None else {}),
    ):
        if event.event_type in (EventType.ERROR, EventType.RATE_LIMIT):
            if event.event_type == EventType.RATE_LIMIT:
                state["quota_exhausted"] = _confirmed_quota(event.data)
            raw_error = event.data.get("error", event.data)
            state["error"] = _sanitize_probe_error(raw_error, provider.key)
            break
        if event.event_type == EventType.STEP_FINISH:
            if event.data.get("is_error"):
                state["error"] = _sanitize_probe_error(event.data, provider.key)
                break
            state["saw_success"] = True
        elif event.event_type == EventType.ASSISTANT_MESSAGE:
            state["saw_success"] = True


async def _probe_reviewer_mode_http(
    provider: AuthProvider,
    env: dict[str, str],
    model: str,
    mode: str,
) -> str:
    """Probe one reviewer thinking mode via AnthropicHttpClient."""
    from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient

    try:
        result = await AnthropicHttpClient(timeout=45).request(
            prompt="Reply with exactly OK.",
            model=model,
            env=env,
            thinking_type=mode,
            thinking_budget_tokens=2048,
        )
        if result.is_error:
            return _sanitize_probe_error(result.error, provider.key)
        if not result.text.strip():
            return "reviewer response has no text content"
    except Exception as exc:
        return _sanitize_probe_error(str(exc), provider.key)
    return ""


async def _run_reviewer_probe(
    provider: AuthProvider,
    *,
    fingerprint: str,
    env: dict[str, str],
    model: str,
    probe_mode: Callable[[AuthProvider, dict[str, str], str, str], Awaitable[str]],
) -> ProviderValidation:
    """Probe every reviewer thinking mode and summarize the supported set."""
    from workflow_controller.driver.claude.anthropic_http import (
        ANTHROPIC_MESSAGES_FORMAT_ERROR,
    )

    checked_at = datetime.now(tz=UTC)
    errors: list[str] = []
    supported_modes: list[str] = []
    for mode in ("disabled", "enabled", "adaptive", "omitted"):
        raw_error = await probe_mode(provider, env, model, mode)
        if not raw_error:
            supported_modes.append(mode)
            continue
        error = _normalize_reviewer_probe_error(raw_error)
        logger.debug(
            "reviewer probe mode=%s failed: %s",
            mode,
            raw_error,
        )
        errors.append(error)
    error = errors[-1] if errors else ""
    if error.startswith("Reviewer request rejected") and ANTHROPIC_MESSAGES_FORMAT_ERROR in errors:
        error = ANTHROPIC_MESSAGES_FORMAT_ERROR
    if supported_modes:
        error = ""
    return ProviderValidation(
        capability="anthropic_http",
        status=ValidationStatus.VALID if supported_modes else ValidationStatus.INVALID,
        fingerprint=fingerprint,
        checked_at=checked_at,
        error=error,
        thinking_mode=supported_modes[0] if supported_modes else "",
        thinking_modes=supported_modes,
    )


def _compute_provider_fingerprint(
    provider: AuthProvider,
    *,
    fingerprint_version: str,
    default_runtime: str,
    get_default_url: Callable[[], str],
    include_kind: bool,
    binding: SubscriptionBinding | None,
    driver_id: str | None = None,
) -> str:
    """Compute the capability cache fingerprint for a provider lazily reading default_url."""
    from workflow_controller.driver.factory import resolve_driver_id

    runtime = resolve_driver_id(provider.runtime or default_runtime, driver_id=driver_id)
    base_url = provider.base_url or ("" if runtime == "codex_cli" else get_default_url())
    model_catalog_path = provider.model_catalog_path or "" if runtime == "codex_cli" else ""
    parts = [
        provider.key or "",
        provider.model or "",
        base_url,
        runtime,
        model_catalog_path,
    ]
    if include_kind:
        parts.append(provider.provider_kind or "")
    if binding is not None:
        parts.extend((provider.provider_type.value, str(binding.home)))
    material = [fingerprint_version, *parts]
    return hashlib.sha256("\0".join(material).encode("utf-8")).hexdigest()


def _validation_payload(
    provider: AuthProvider,
    fingerprint: str,
    *,
    default_runtime: str,
) -> dict[str, Any]:
    """Serialize persisted worker and reviewer validations into an API response dict."""
    success = (
        provider.worker_validation.status == ValidationStatus.VALID
        or provider.reviewer_validation.status == ValidationStatus.VALID
    )
    return {
        "success": success,
        "runtime": provider.runtime or default_runtime,
        "fingerprint": fingerprint,
        "worker": provider.worker_validation.to_dict(),
        "reviewer": provider.reviewer_validation.to_dict(),
        "provider_kind": provider.provider_kind,
        "error": provider.worker_validation.error,
    }


def _match_old_provider_index(
    old_providers: list[AuthProvider],
    pk: ParsedKey,
    used_old: set[int],
    position: int,
    *,
    default_runtime: str,
) -> int | None:
    """按下标优先、其次配置形状匹配旧条目，命中即登记 used_old。"""
    for index, provider in enumerate(old_providers):
        if index in used_old or provider.provider_type != pk.provider_type:
            continue
        if provider.effective_key_fingerprint() != key_fingerprint(pk.key):
            continue
        same_shape = (
            provider.model,
            provider.base_url,
            provider.runtime or default_runtime,
            provider.model_catalog_path,
        ) == (pk.model, pk.base_url, pk.runtime or default_runtime, pk.model_catalog_path)
        same_subscription = provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION
        if same_subscription or index == position or same_shape:
            used_old.add(index)
            return index
    return None


def _apply_synced_provider_kind(
    existing: AuthProvider,
    pk: ParsedKey,
    kind_url: str | None,
) -> None:
    """把 settings.conf 条目的显式 kind 或探测 kind 缓存语义合并进已有 provider。"""
    if pk.provider_kind:
        existing.provider_kind = pk.provider_kind
        existing.provider_kind_url = kind_url
        existing.provider_kind_source = "explicit"
    elif (existing.provider_kind_url or "") != (
        kind_url or ""
    ) or existing.provider_kind_source == "explicit":
        existing.provider_kind = None
        existing.provider_kind_url = None
        existing.provider_kind_source = None


def _resolve_thinking_type(modes: list[str], requested_mode: str = "disabled") -> str:
    """Resolve a requested reviewer thinking shape against supported modes."""
    if not modes:
        if requested_mode in ("disabled", "enabled", "adaptive", "omitted"):
            return requested_mode
        return "disabled"
    requested = requested_mode or "disabled"
    if requested in modes:
        return requested
    preference = _THINKING_PREFERENCES.get(requested, _THINKING_PREFERENCES["disabled"])
    return next(mode for mode in preference if mode in modes)


def _entry_matches_provider(
    entry: dict[str, str],
    provider: AuthProvider,
    *,
    default_runtime: str,
) -> bool:
    """Return True when a settings.conf entry matches an existing provider slot."""
    explicit_kind = provider.provider_kind if provider.provider_kind_source == "explicit" else None
    entry_key = (
        entry.get("key") or None,
        entry.get("type") or AuthProviderType.API_KEY.value,
        entry.get("model") or "",
        entry.get("base_url") or "",
        entry.get("runtime") or default_runtime,
        entry.get("provider_kind") or None,
    )
    provider_key = (
        provider.key,
        provider.provider_type.value,
        provider.model or "",
        provider.base_url or "",
        provider.runtime or default_runtime,
        explicit_kind,
    )
    return entry_key == provider_key


def _probe_result_payload(
    provider: AuthProvider,
    worker: ProviderValidation,
    reviewer: ProviderValidation,
    *,
    runtime: str,
    fingerprint: str,
    catalog_status: str | None,
    catalog_name: str | None,
) -> dict[str, Any]:
    """Assemble the candidate validation result from both probe outcomes."""
    payload: dict[str, Any] = {
        "success": (
            worker.status == ValidationStatus.VALID or reviewer.status == ValidationStatus.VALID
        ),
        "runtime": runtime,
        "catalog_status": catalog_status,
        "model_catalog_name": catalog_name,
        "model_catalog_path": provider.model_catalog_path,
        "fingerprint": fingerprint,
        "worker": worker.to_dict(),
        "reviewer": reviewer.to_dict(),
        "provider_kind": provider.provider_kind,
        "error": worker.error,
    }
    # 未设置的可选字段（非 codex/opencode 时为 None）不返回 key：typed 响应的
    # exclude_unset 才能真正省略；能力项内部的显式 null（如 checked_at）仍保留。
    return {key: value for key, value in payload.items() if value is not None}


def _catalog_invalid_payload(
    provider: AuthProvider,
    reviewer: ProviderValidation,
    *,
    effective_runtime: str,
    catalog_status: str,
) -> dict[str, Any]:
    """Build the candidate result when the Codex catalog preflight fails."""
    from workflow_controller.driver.codex.catalog import (
        INVALID_MODEL_CATALOG_ERROR,
        MODEL_CATALOG_ERROR,
    )

    catalog_error = (
        MODEL_CATALOG_ERROR if catalog_status == "custom_required" else INVALID_MODEL_CATALOG_ERROR
    )
    worker = ProviderValidation(
        capability=f"worker/{effective_runtime}",
        status=ValidationStatus.INVALID,
        fingerprint=reviewer.fingerprint,
        checked_at=reviewer.checked_at,
        error=catalog_error,
    )
    payload: dict[str, Any] = {
        "success": reviewer.status == ValidationStatus.VALID,
        "runtime": effective_runtime,
        "catalog_status": catalog_status,
        "fingerprint": reviewer.fingerprint,
        "worker": worker.to_dict(),
        "reviewer": reviewer.to_dict(),
        "provider_kind": provider.provider_kind,
        "error": catalog_error,
    }
    return {key: value for key, value in payload.items() if value is not None}


def _fresh_probed_kind(
    cache: dict[str, tuple[str, float]],
    cache_key: str,
    now: float,
) -> str | None:
    """命中未过期缓存时返回 kind；过期则清掉该缓存项。"""
    cached = cache.get(cache_key)
    if cached is None:
        return None
    kind, expires_at = cached
    if expires_at > now:
        return kind
    cache.pop(cache_key, None)
    return None


def _build_kind_probes(
    base_url: str,
    key: str,
    bare_model: str,
) -> list[tuple[str, str, dict[str, str], dict[str, Any]]]:
    """两种协议的最小探测请求定义（OpenAI 兼容在前）。"""
    return [
        (
            "@ai-sdk/openai-compatible",
            f"{base_url.rstrip('/')}/chat/completions",
            {"Authorization": f"Bearer {key}"},
            {
                "model": bare_model,
                "max_tokens": 1,
                "messages": [{"role": "user", "content": "1"}],
            },
        ),
        (
            "@ai-sdk/anthropic",
            f"{base_url.rstrip('/')}/messages",
            {"x-api-key": key, "anthropic-version": "2023-06-01"},
            {
                "model": bare_model,
                "max_tokens": 1,
                "messages": [{"role": "user", "content": "1"}],
            },
        ),
    ]


def _probe_body_confirms(npm: str, resp: Any) -> bool:
    """2xx 应答的响应体形状核对。

    部分网关把路由/鉴权错误包成 HTTP 200 + 错误 JSON（如
    bigmodel 的 ``{"code":500,"msg":"404 NOT_FOUND"}``）——只看状态码
    会把任意路径都判成「协议成立」，选错 npm 注入即坏。按各自协议
    的成功响应体特征核对：OpenAI 兼容有 ``choices``，Anthropic 有
    ``content``/``type=="message"``。
    """
    try:
        payload = resp.json()
    except ValueError:
        return False
    if not isinstance(payload, dict):
        return False
    if npm == "@ai-sdk/openai-compatible":
        return isinstance(payload.get("choices"), list)
    return payload.get("type") == "message" or "content" in payload


def _provider_catalog_digest(raw_path: str | None) -> str | None:
    """Read the digest of a local model catalog when its file is available."""
    if not raw_path:
        return None
    try:
        path = Path(raw_path).expanduser()
        if path.is_absolute() and path.is_file():
            with path.open("rb") as catalog:
                return hashlib.file_digest(catalog, "sha256").hexdigest()
    except (OSError, RuntimeError):
        pass
    return None


def _candidate_provider(
    key: str,
    model: str,
    base_url: str,
    runtime: str,
    provider_kind: str | None,
    model_catalog_path: str | None,
    *,
    provider_type: AuthProviderType = AuthProviderType.API_KEY,
) -> AuthProvider:
    """Build the candidate AuthProvider for a validation round."""
    return AuthProvider(
        provider_type=provider_type,
        key=None if provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION else key,
        model=model or None,
        base_url=base_url or None,
        runtime=runtime,
        provider_kind=provider_kind or None,
        model_catalog_path=model_catalog_path or None,
    )


def _draft_fingerprint(
    provider_type: str,
    key: str,
    model: str,
    base_url: str,
    runtime: str,
    model_catalog_path: str,
) -> str:
    """Hash one save draft so repeated tests of the same draft replace each other."""
    draft = json.dumps((provider_type, key, model, base_url, runtime, model_catalog_path))
    return hashlib.sha256(draft.encode("utf-8")).hexdigest()


def _forget_tested_draft(tested: dict[str, _TestedProvider], fingerprint: str) -> None:
    """Drop the token issued for an earlier test of the same draft."""
    for token, tested_provider in tested.items():
        if tested_provider.draft_fingerprint == fingerprint:
            del tested[token]
            return


def _issue_save_token(tested: dict[str, _TestedProvider], tested_provider: _TestedProvider) -> str:
    """Register a successful test and return its token; evict the oldest when full."""
    if len(tested) >= _MAX_PROVIDER_SAVE_TOKENS:
        del tested[next(iter(tested))]
    token = secrets.token_urlsafe(32)
    tested[token] = tested_provider
    return token


def _tested_entry(
    provider_type: str,
    key: str,
    model: str,
    base_url: str,
    runtime: str,
    catalog_path: str,
) -> dict[str, str]:
    """The settings.conf entry a tested provider will be saved as."""
    return {
        "type": provider_type,
        "key": key,
        "model": model,
        "base_url": base_url,
        "runtime": runtime,
        "model_catalog_path": catalog_path,
    }


def _ensure_candidate_defaults_unchanged(
    defaults: GlobalSettings,
    current: GlobalSettings,
    *,
    model: str,
    base_url: str,
) -> None:
    """Reject a save token when the global defaults the candidate relied on moved."""
    default_model_changed = not model and defaults.default_model != current.default_model
    if default_model_changed or (not base_url and defaults.default_url != current.default_url):
        raise ValueError("供应商的生效配置已变更，请重新测试")


def _save_candidate_catalog_path(result: dict[str, Any], catalog_digest: str | None) -> str:
    """Catalog path to save for a tested candidate; reject when its file changed."""
    catalog_path = (
        (result.get("model_catalog_path") or "") if result.get("runtime") == "codex_cli" else ""
    )
    if catalog_path and (
        catalog_digest is None or catalog_digest != _provider_catalog_digest(catalog_path)
    ):
        raise ValueError("供应商的模型目录已变更，请重新测试")
    return catalog_path


def _check_subscription_candidate(
    provider: AuthProvider,
    *,
    runtime: str | None,
    effective_runtime: str,
    model: str,
    key: str,
    base_url: str,
    provider_kind: str | None,
    model_catalog_path: str | None,
) -> None:
    """Validate a subscription candidate against the settings entry rules."""
    from workflow_controller.core.auth_rotator.key_store import parse_key_entry

    parse_key_entry(
        {
            "type": provider.provider_type.value,
            "runtime": runtime or "",
            "model": model,
            "key": key,
            "base_url": base_url,
            "provider_kind": provider_kind or "",
            "model_catalog_path": model_catalog_path or "",
        }
    )
    if effective_runtime != "codex_cli":
        raise ValueError("chatgpt_subscription requires effective runtime codex_cli")


async def _resolve_codex_catalog_entry(
    *,
    model: str,
    config_dir: Path,
    provided_path: str,
) -> tuple[str, str | None, str | None]:
    """to_thread 解析 Codex model catalog，返回 (status, 解析路径, preset 名)。"""
    from workflow_controller.driver.codex.catalog import resolve_codex_catalog

    resolution = await asyncio.to_thread(
        resolve_codex_catalog,
        model=model,
        config_dir=config_dir,
        provided_path=provided_path,
    )
    resolved_path = (
        str(resolution.model_catalog_path) if resolution.model_catalog_path is not None else None
    )
    return resolution.status, resolved_path, resolution.preset_display_name


async def _resolve_settings_entry(
    raw: dict[str, str],
    *,
    config_dir: Path,
    default_runtime: str,
) -> tuple[str, dict[str, str], AuthProvider] | None:
    """解析一条待保存条目：catalog 路径、settings.conf entry 与候选 provider。"""
    provider_type = AuthProviderType(raw.get("type") or AuthProviderType.API_KEY.value)
    key = str(raw.get("key") or "").strip()
    if provider_type == AuthProviderType.API_KEY and not key:
        return None
    runtime = str(raw.get("runtime") or default_runtime).strip()
    model_catalog_path = (
        str(raw.get("model_catalog_path") or "").strip() if runtime == "codex_cli" else ""
    )
    if runtime == "codex_cli" and provider_type == AuthProviderType.API_KEY:
        _catalog_status, resolved_path, _ = await _resolve_codex_catalog_entry(
            model=str(raw.get("model") or "").strip(),
            config_dir=config_dir,
            provided_path=model_catalog_path,
        )
        model_catalog_path = resolved_path or ""
    entry = {
        "type": raw.get("type") or "",
        "key": key,
        "model": str(raw.get("model") or "").strip(),
        "base_url": str(raw.get("base_url") or "").strip(),
        "runtime": runtime,
        "custom_name": str(raw.get("custom_name") or "").strip(),
        "model_catalog_path": model_catalog_path,
        # 条目里的 kind 只应是 settings.conf 的显式配置（端点风格
        # 特殊时手工纠偏），原样持久化；探测出的 kind 只落
        # auth_state.json 的 provider（保存后写回），不写
        # settings.conf——探测值混进 conf 后与显式配置无法区分，
        # 换 URL 时会被 sync 当显式值重新绑定到新端点而不是清空
        # 重探测（Anthropic→OpenAI 可稳定复现注入错包）。
        "provider_kind": str(raw.get("provider_kind") or "").strip(),
    }
    candidate = _candidate_provider(
        key,
        entry["model"],
        entry["base_url"],
        runtime,
        entry["provider_kind"],
        model_catalog_path,
        provider_type=provider_type,
    )
    return key, entry, candidate


def _resolve_custom_name(
    existing: AuthProvider | None,
    entry: dict[str, str],
    position: int,
    claimed_custom_names: set[str],
) -> str:
    """解析条目自定义名并登记占用：重复即拒，缺省时继承旧名或自动命名。

    整池提交：已有条目优先继承旧名（旧客户端未回传时不重测不重名）；
    新条目模型名未被任何自定义名占用即自动命名，否则要求手动输入。
    模型是可选字段：空模型以条目序号命名，不强制手动输入。
    """
    custom_name = entry["custom_name"]
    if custom_name:
        if custom_name in claimed_custom_names:
            raise ValueError(f"自定义名重复：{custom_name}")
    else:
        inherited = (existing.custom_name or "").strip() if existing else ""
        model_name = entry["model"].strip()
        auto_name = model_name or f"provider-{position + 1}"
        if inherited and inherited not in claimed_custom_names:
            custom_name = inherited
        elif auto_name not in claimed_custom_names:
            custom_name = auto_name
        elif model_name:
            raise ValueError(f"模型名 {auto_name} 已被自定义名占用，请输入自定义名")
        else:
            raise ValueError(f"自动命名 {auto_name} 已被占用，请输入自定义名")
    claimed_custom_names.add(custom_name)
    return custom_name


def _report_validation_outcome(
    result: dict[str, Any], existing: AuthProvider | None, entry: dict[str, str]
) -> None:
    """校验结果处置：新条目失败即拒；已有条目保存态降级为告警日志。"""
    if not result.get("success"):
        error = (
            result["worker"].get("error")
            or result["reviewer"].get("error")
            or "no usable worker or reviewer capability"
        )
        if existing is None:
            raise ValueError(f"provider validation failed: {error}")
        logger.warning(
            "existing provider %s validation failed (saved state): %s",
            entry["model"] or "provider",
            error,
        )
    elif result["worker"].get("status") != ValidationStatus.VALID.value:
        logger.warning(
            "provider %s worker validation failed (saved reviewer-only): %s",
            entry["model"] or "provider",
            result.get("error") or "unknown error",
        )


def _existing_validations_match(existing: AuthProvider, fingerprint: str) -> bool:
    """已有条目任一可用能力的验证指纹与候选一致时可复用其结果。

    保存入口会整池提交（新增条目也会携带全部已有条目）。若只有双 VALID
    才复用，历史上一侧失败的条目在每次保存新增 Provider 时都会被重测；
    重测失败会中断整池保存，令用户误以为正在添加的新条目不可用。历史
    至少一侧 VALID 已证明该条目具备可用能力，且配置指纹未变，复用其
    结果；需要重新检测时用户可用行级「重新测试」强制执行。
    """
    worker = existing.worker_validation
    reviewer = existing.reviewer_validation
    return (worker.fingerprint == fingerprint and worker.status == ValidationStatus.VALID) or (
        reviewer.fingerprint == fingerprint and reviewer.status == ValidationStatus.VALID
    )


def _new_provider_from_entry(pk: ParsedKey, kind_url: str | None) -> AuthProvider:
    """settings.conf 新条目对应的初始 UNUSED provider。"""
    return AuthProvider(
        provider_type=pk.provider_type,
        key=pk.key,
        model=pk.model,
        base_url=pk.base_url,
        runtime=pk.runtime,
        custom_name=pk.custom_name,
        model_catalog_path=pk.model_catalog_path,
        provider_kind=pk.provider_kind,
        provider_kind_url=kind_url if pk.provider_kind else None,
        provider_kind_source="explicit" if pk.provider_kind else None,
        status=KeyStatus.UNUSED,
    )


def _free_backup_name(base: str, used: set[str]) -> str:
    """取第一个空闲的 <base>-backup-<N>（N 从 2 递增）。"""
    n = 2
    while f"{base}-backup-{n}" in used:
        n += 1
    return f"{base}-backup-{n}"


def _mask_key(key: str | None) -> str | None:
    """Mask an API key for display while keeping the first and last 4 chars."""
    if not key:
        return None
    if len(key) <= 8:
        return "****"
    return f"{key[:4]}...{key[-4:]}"


def _mask_key_for_display(raw: str) -> str:
    """Mask the key portion of a 'key | model' line for UI display."""
    key_part = raw.split("|")[0].strip()
    masked = _mask_key(key_part)
    if "|" in raw:
        return f"{masked} | {raw.split('|', 1)[1].strip()}"
    return masked or ""
