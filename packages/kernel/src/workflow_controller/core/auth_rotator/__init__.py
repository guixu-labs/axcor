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

"""API key rotation."""

from __future__ import annotations

__all__ = [
    "AuthMode",
    "AuthProvider",
    "AuthProviderType",
    "AuthRotator",
    "AuthStateSnapshot",
    "AuthStateStore",
    "KeyStatus",
    "ProviderValidation",
    "ValidationStatus",
    "WorkerQuotaExhaustedError",
    "default_config_dir",
]

import asyncio
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.core.auth_rotator.persistence import (
    MAX_PERSISTED_ERROR_CHARS,
    APIKeyStore,
    AuthMode,
    AuthProvider,
    AuthProviderType,
    AuthStateSnapshot,
    AuthStateStore,
    KeyStatus,
    ProviderValidation,
    ValidationStatus,
)
from workflow_controller.core.auth_rotator.probing import (
    _apply_synced_provider_kind,
    _candidate_provider,
    _catalog_invalid_payload,
    _check_subscription_candidate,
    _compute_provider_fingerprint,
    _consume_worker_probe_stream,
    _draft_fingerprint,
    _ensure_candidate_defaults_unchanged,
    _entry_matches_provider,
    _existing_validations_match,
    _forget_tested_draft,
    _free_backup_name,
    _issue_save_token,
    _mask_key,
    _mask_key_for_display,
    _match_old_provider_index,
    _new_provider_from_entry,
    _normalize_reviewer_probe_error,
    _probe_provider_kind_http,
    _probe_result_payload,
    _probe_reviewer_mode_http,
    _provider_catalog_digest,
    _report_validation_outcome,
    _resolve_codex_catalog_entry,
    _resolve_custom_name,
    _resolve_settings_entry,
    _resolve_thinking_type,
    _run_reviewer_probe,
    _run_worker_probe,
    _sanitize_probe_error,
    _save_candidate_catalog_path,
    _tested_entry,
    _TestedProvider,
    _validation_cache_fresh,
    _validation_payload,
)
from workflow_controller.driver.factory import canonical_driver_id, resolve_driver_id
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.driver.provider_env_builder import (
    ProviderSettings,
    filter_driver_env,
)

logger = logging.getLogger(__name__)

_RESET_BUFFER_SECONDS: float = 60.0
if TYPE_CHECKING:
    from collections.abc import Callable

    from workflow_controller.core.auth_rotator.key_store import ParsedKey
    from workflow_controller.core.auth_rotator.settings import GlobalSettings
    from workflow_controller.core.auth_rotator.signal import LimitMatch
    from workflow_controller.session.events import Event


class WorkerQuotaExhaustedError(ValueError):
    """启动前 Worker 探测已确认额度耗尽，尚未发出业务查询。"""


class ProviderListChangedError(ValueError):
    """The provider list changed during a pending write."""


class AuthRotator:
    """Multi-provider auth state manager.

    Builds env for claude CLI subprocesses based on current active provider.
    Rotates providers on rate limit. Persists everything to auth_state.json.
    """

    # Probe semantics are part of the fingerprint so persisted caches do not outlive changes.
    _FINGERPRINT_VERSION = "provider-capability-v4"

    def __init__(
        self,
        state_path: Path,
        env_path: Path,
        *,
        runtime: str = "claude_sdk",
    ) -> None:
        self._runtime = runtime
        self._state_store = AuthStateStore(state_path)
        self._key_store = APIKeyStore(env_path)
        self._config_dir = state_path.parent
        self._subscription_home = (
            Path(os.environ.get("CODEX_HOME") or "~/.codex").expanduser().absolute()
        )

        self._quota_warning_callbacks: list[Callable[..., None]] = []
        self._loop_engine_hook: Callable[[], None] | None = None

        snapshot = self._state_store.load()
        self._mode: AuthMode = snapshot.mode
        self._reset_at: datetime | None = snapshot.reset_at
        self._active_index: int = snapshot.active_provider_index
        self._providers: list[AuthProvider] = snapshot.providers or []
        self._reset_tasks: dict[int, asyncio.Task[None]] = {}
        self._last_limit_event_at: float = -999.0
        self._dedup_window_seconds: float = 60.0
        self._last_auth_check_ok: bool = True
        self._last_auth_check_error: str = ""
        self._last_oauth_ok: bool = False
        self._last_oauth_error: str = "not checked"
        self._probe_cache: dict[str, tuple[ProviderValidation, ProviderValidation]] = {}
        self._tested_providers: dict[str, _TestedProvider] = {}
        self._pending_provider_tests: dict[str, object] = {}
        # probe_provider_kind 成功结果的短 TTL 缓存（key/base_url/model 绑定）
        self._probed_kinds: dict[str, tuple[str, float]] = {}

        # Load settings.conf keys into providers (merges with persisted state)
        self.sync_providers_from_config()

    @property
    def _active_provider(self) -> AuthProvider:
        if 0 <= self._active_index < len(self._providers):
            return self._providers[self._active_index]
        return AuthProvider(
            provider_type=AuthProviderType.API_KEY, key=None, status=KeyStatus.UNUSED
        )

    # --- Public API --------------------------------------------------------

    _validation_cache_fresh = staticmethod(_validation_cache_fresh)
    _sanitize_probe_error = staticmethod(_sanitize_probe_error)
    _normalize_reviewer_probe_error = staticmethod(_normalize_reviewer_probe_error)

    def schedule_pending_resets(self) -> None:
        """Re-schedule reset tasks for providers whose rate limit hasn't expired.

        Called after the asyncio event loop is running to restore reset
        tasks that were lost on server restart.
        """
        now = datetime.now(tz=UTC)
        for index, p in enumerate(self._providers):
            if p.status == KeyStatus.EXHAUSTED and p.reset_at and p.reset_at > now:
                self._schedule_provider_reset(index, p.reset_at)
                logger.info(
                    "AuthRotator: re-scheduled reset for %s (reset_at=%s)",
                    p.provider_type.value,
                    p.reset_at.isoformat(),
                )
        active = self._active_provider
        self._reset_at = (
            active.reset_at
            if 0 <= self._active_index < len(self._providers)
            and active.status == KeyStatus.EXHAUSTED
            else None
        )

    def get_mode(self) -> AuthMode:
        return self._mode

    def get_reset_at(self) -> datetime | None:
        return self._reset_at

    def get_key_store_path(self) -> Path:
        return self._key_store.path

    def has_key(self) -> bool:
        """Backward compat: check if any key is available via legacy store or providers."""
        return self.has_available_provider()

    def has_available_provider(self) -> bool:
        """Check if any provider is available (not exhausted/invalid)."""
        return any(p.status in (KeyStatus.UNUSED, KeyStatus.ACTIVE) for p in self._providers)

    def get_active_provider(self) -> AuthProvider:
        if 0 <= self._active_index < len(self._providers):
            return self._providers[self._active_index]
        return AuthProvider(
            provider_type=AuthProviderType.API_KEY, key=None, status=KeyStatus.UNUSED
        )

    def get_active_provider_index(self) -> int:
        return self._active_index

    def get_default_provider_index(
        self,
        runtime: str | None = None,
        capability: str = "worker",
    ) -> int | None:
        candidates: list[int] = [self._active_index, *range(len(self._providers))]
        seen: set[int] = set()
        for index in candidates:
            if index in seen or not (0 <= index < len(self._providers)):
                continue
            seen.add(index)
            if self._provider_usable(self._providers[index], runtime, capability):
                return index
        return None

    def get_provider_count(self) -> int:
        return len(self._providers)

    def get_available_count(self, *, provider_type: str | None = None) -> int:
        """Count available providers, optionally restricted to an authentication type."""
        count = 0
        for p in self._providers:
            type_matches = provider_type is None or p.provider_type.value == provider_type
            if type_matches and p.status in (KeyStatus.UNUSED, KeyStatus.ACTIVE):
                count += 1
        return count

    def get_exhausted_count(self) -> int:
        return sum(
            1 for p in self._providers if p.status in (KeyStatus.EXHAUSTED, KeyStatus.INVALID)
        )

    def get_providers(self) -> list[AuthProvider]:
        return list(self._providers)

    def get_key_status_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable status dict for API/UI consumption."""
        providers_info = []
        for i, p in enumerate(self._providers):
            info = {
                "index": i,
                "type": p.provider_type.value,
                "status": p.status.value,
                "model": p.model,
                "base_url": p.base_url,
                "runtime": p.runtime or self._runtime,
                "custom_name": p.custom_name,
                "model_catalog_path": p.model_catalog_path,
                "worker_validation": p.worker_validation.to_dict(),
                "reviewer_validation": p.reviewer_validation.to_dict(),
                "is_active": i == self._active_index,
            }
            if p.provider_type == AuthProviderType.API_KEY:
                info["key"] = _mask_key(p.key) if p.key else None
            if p.exhausted_at:
                info["exhausted_at"] = p.exhausted_at.isoformat()
            if p.reset_at:
                info["reset_at"] = p.reset_at.isoformat()
            if p.scope:
                info["scope"] = p.scope
            providers_info.append(info)
        return {
            "mode": self._mode.value,
            "reset_at": self._reset_at.isoformat() if self._reset_at else None,
            "active_provider_index": self._active_index,
            "provider_count": len(self._providers),
            "available_count": self.get_available_count(),
            "exhausted_count": self.get_exhausted_count(),
            "has_api_key": self.get_available_count(provider_type=AuthProviderType.API_KEY.value)
            > 0,
            "auth_ok": self._last_auth_check_ok,
            "auth_error": self._last_auth_check_error,
            "oauth_ok": self._last_oauth_ok,
            "oauth_error": self._last_oauth_error,
            "providers": providers_info,
        }

    def build_env(
        self,
        base: dict[str, str],
        provider_index: int | None = None,
    ) -> dict[str, str]:
        """Build env with an explicitly bound provider or the UI default."""
        out = dict(base)
        provider = self.get_provider(provider_index)
        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION and (
            provider_index is None or not 0 <= provider_index < len(self._providers)
        ):
            return out
        return self._build_api_env(out, provider)

    def resolve_provider_binding(
        self, provider_index: int | None, *, recorded_home: str | None = None
    ) -> SubscriptionBinding | None:
        """Resolve a typed subscription binding only for an explicitly selected slot."""
        if provider_index is None or not 0 <= provider_index < len(self._providers):
            return None
        binding = self._build_subscription_binding(self._providers[provider_index])
        if binding is not None and recorded_home:
            return SubscriptionBinding(Path(recorded_home))
        return binding

    def get_provider(self, provider_index: int | None = None) -> AuthProvider:
        if provider_index is not None and 0 <= provider_index < len(self._providers):
            return self._providers[provider_index]
        return self._active_provider

    def rotate_bound_provider(
        self,
        provider_index: int,
        *,
        scope: str,
        reset_at: datetime | None = None,
        runtime: str | None = None,
        capability: str = "worker",
        error: str = "",
    ) -> int | None:
        """Exhaust one bound provider and return a replacement index.

        The UI active provider is only changed when it points at the exhausted
        entry. Other session bindings remain untouched.
        """
        if not (0 <= provider_index < len(self._providers)):
            return None
        provider = self._providers[provider_index]
        if scope == "auth_error":
            self._probe_cache.pop(self._provider_fingerprint(provider), None)
            validation = (
                provider.worker_validation
                if capability == "worker"
                else provider.reviewer_validation
            )
            self._probe_cache.pop(validation.fingerprint, None)
            validation.status = ValidationStatus.INVALID
            validation.checked_at = datetime.now(tz=UTC)
            validation.error = self._sanitize_probe_error(
                error or "authentication failed during runtime execution",
                provider.key,
                MAX_PERSISTED_ERROR_CHARS,
            )
        else:
            provider.status = KeyStatus.EXHAUSTED
            provider.exhausted_at = datetime.now(tz=UTC)
            provider.reset_at = reset_at
            provider.scope = scope
            if reset_at is not None:
                self._schedule_provider_reset(provider_index, reset_at)
            if self._active_index == provider_index:
                self._reset_at = reset_at if provider.status == KeyStatus.EXHAUSTED else None
        replacement = self._replacement_provider(
            provider_index, provider.provider_type, runtime, capability
        )
        if replacement is not None and self._active_index == provider_index:
            self._set_active(replacement)
            self._reset_at = None
        else:
            self._persist()
        return replacement

    def invalidate_provider_capability(
        self,
        provider_index: int,
        capability: str,
        error: str,
    ) -> None:
        """Invalidate one execution capability without changing quota state."""
        if not (0 <= provider_index < len(self._providers)):
            return
        provider = self._providers[provider_index]
        self._probe_cache.pop(self._provider_fingerprint(provider), None)
        validation = (
            provider.worker_validation if capability == "worker" else provider.reviewer_validation
        )
        self._probe_cache.pop(validation.fingerprint, None)
        validation.status = ValidationStatus.INVALID
        validation.checked_at = datetime.now(tz=UTC)
        validation.error = self._sanitize_probe_error(
            error,
            provider.key,
            MAX_PERSISTED_ERROR_CHARS,
        )
        self._persist()

    def resolve_available_provider(
        self,
        provider_index: int,
        runtime: str | None = None,
        capability: str = "worker",
        *,
        recorded_home: str | None = None,
    ) -> int | None:
        """Return the binding when usable, otherwise select an available replacement."""
        if 0 <= provider_index < len(self._providers):
            provider = self._providers[provider_index]
            if self._provider_usable(provider, runtime, capability, recorded_home=recorded_home):
                return provider_index
        replacement = self.find_alternative_provider(provider_index, runtime, capability)
        if replacement is not None and self._active_index == provider_index:
            self._set_active(replacement)
        return replacement

    def find_alternative_provider(
        self,
        provider_index: int,
        runtime: str | None = None,
        capability: str = "worker",
    ) -> int | None:
        """Find another usable provider in the same authentication mode."""
        provider_type = (
            self._providers[provider_index].provider_type
            if 0 <= provider_index < len(self._providers)
            else AuthProviderType.API_KEY
        )
        return self._replacement_provider(provider_index, provider_type, runtime, capability)

    def env_for_driver(
        self,
        base: dict[str, str],
        provider_index: int | None = None,
    ) -> dict[str, str]:
        """SDK env for a driver query — the four ANTHROPIC_* keys.

        SDK runtime uses this dict as a REPLACEMENT env (no os.environ
        inheritance), so this whitelist is the ONLY path keys travel to
        the SDK. GLM / third-party endpoints authenticate via
        ANTHROPIC_AUTH_TOKEN (Bearer) rather than ANTHROPIC_API_KEY
        (x-api-key); that token is populated by _build_api_env only when a
        custom base_url is set (so native Anthropic keys keep using
        x-api-key). ANTHROPIC_MODEL rides along for CLI/GUI drivers.
        OPENCODE_CONFIG_CONTENT 与 Codex 的 model_catalog_path 是内部 provider
        字段而非进程环境变量，也经此透传；对应 driver 负责消费并在 spawn 前剥离。
        """
        base_env = {key: value for key, value in base.items() if key != "model_catalog_path"}
        merged_env = self.build_env(base_env, provider_index)
        return filter_driver_env(merged_env)

    def provider_settings(self, provider_index: int | None = None) -> ProviderSettings | None:
        """Supply the bound provider and defaults without selecting a driver."""
        provider = self.get_provider(provider_index)
        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION and (
            provider_index is None or not 0 <= provider_index < len(self._providers)
        ):
            return None
        return self._snapshot_provider_settings(provider)

    async def probe_provider_kind(
        self,
        key: str,
        base_url: str,
        model: str = "",
    ) -> str | None:
        """对 base_url 实测协议，返回 opencode 应用的 ai-sdk 包名并按短 TTL 缓存。"""
        return await _probe_provider_kind_http(self._probed_kinds, key, base_url, model)

    async def check_auth(self, runtime: str | None = None) -> tuple[bool, str | None]:
        """Health check. Tests API key (always) and OAuth (CLI only)."""
        self._last_auth_check_ok = False
        self._last_auth_check_error = ""
        self._last_oauth_ok = False
        self._last_oauth_error = ""

        provider = self._active_provider
        settings = self._load_global_settings()
        # The provider's own persisted runtime describes its model format, so it
        # wins over the caller-provided session runtime; both fall back to the
        # boot-time global when absent (legacy entries / env-only setups).
        effective_runtime = provider.runtime or runtime or self._runtime

        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION:
            result = await self.validate_provider(self._active_index, force=True)
            self._last_auth_check_ok = bool(result["success"])
            self._last_auth_check_error = result.get("error") or ""
            return self._last_auth_check_ok, self._last_auth_check_error or None

        await self._check_auth_api_key(provider, settings, effective_runtime)

        # --- test OAuth (CLI only) ---
        if effective_runtime == "claude_cli":
            await self._check_auth_oauth_cli(provider, settings)

        return self._last_auth_check_ok, self._last_auth_check_error or None

    async def test_key(
        self,
        key: str,
        model: str,
        base_url: str,
        runtime: str | None = None,
    ) -> tuple[bool, str | None, str]:
        """Test a specific key/model/base_url combination without affecting providers.

        Returns (success, error_message, response_text).
        """
        from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient

        if not key:
            return False, "Key is required", ""

        # Build environment for this specific key
        sdk_env: dict[str, str] = {"ANTHROPIC_API_KEY": key}
        if base_url:
            sdk_env["ANTHROPIC_BASE_URL"] = base_url
            sdk_env["ANTHROPIC_AUTH_TOKEN"] = key

        # Use provided model or fall back to default
        settings = self._load_global_settings()
        test_model = self._direct_test_model(
            model or settings.default_model or "claude-sonnet-4-6", runtime
        )

        test_prompt = "你好，请直接回答：你的模型名称、版本、开发公司分别是什么？"

        client = AnthropicHttpClient()
        try:
            result = await client.request(prompt=test_prompt, model=test_model, env=sdk_env)
            if result.is_error:
                return False, result.error, ""
            return True, None, result.text.strip()
        except Exception as e:
            return False, str(e), ""

    async def test_candidate_for_save(
        self,
        key: str,
        model: str,
        base_url: str,
        runtime: str,
        *,
        model_catalog_path: str,
        provider_type: str,
    ) -> dict[str, Any]:
        """Run a fresh candidate check and issue an opaque token for successful results."""
        defaults = self._load_global_settings()
        draft_fp = _draft_fingerprint(
            provider_type, key, model, base_url, runtime, model_catalog_path
        )
        _forget_tested_draft(self._tested_providers, draft_fp)
        result, latest = await self._run_pending_candidate_test(
            draft_fp,
            key=key,
            model=model,
            base_url=base_url,
            runtime=runtime,
            model_catalog_path=model_catalog_path,
            provider_type=provider_type,
        )
        if not latest:
            raise ValueError("供应商已有更新的测试请求，请使用最新测试结果")
        catalog_digest = result.pop("_catalog_digest", None)
        if not result.get("success") or result.get("catalog_status") == "custom_invalid":
            # 目录校验失败的候选不发凭证：重建 provider 无法还原无效 catalog
            # 路径，保存时指纹必不相等，签发只会让调用方陷入重新测试死循环。
            return result
        _ensure_candidate_defaults_unchanged(
            defaults, self._load_global_settings(), model=model, base_url=base_url
        )
        catalog_path = _save_candidate_catalog_path(result, catalog_digest)
        entry = _tested_entry(provider_type, key, model, base_url, runtime, catalog_path)
        token = self._register_tested_provider(entry, result, defaults, catalog_digest, draft_fp)
        return {**result, "save_token": token}

    def save_provider(self, save_token: str, custom_name: str = "") -> int:
        """Append the tested provider and consume its token after the settings write."""
        from workflow_controller.core.auth_rotator.key_store import parse_keys

        tested = self._tested_providers.get(save_token)
        if tested is None:
            raise ValueError("供应商测试凭证无效，请重新测试")

        settings = self._load_global_settings()
        provider = tested.provider
        fingerprint = self._provider_fingerprint(provider)
        provider_settings_changed = fingerprint != tested.fingerprint or (
            not provider.model and tested.default_model != settings.default_model
        )
        if (
            provider_settings_changed
            or _provider_catalog_digest(provider.model_catalog_path) != tested.catalog_digest
        ):
            del self._tested_providers[save_token]
            raise ValueError("供应商的生效配置已变更，请重新测试")
        identity = self._provider_fingerprint(provider, include_kind=False)
        if any(
            self._provider_fingerprint(saved, include_kind=False) == identity
            for saved in self._providers
        ):
            raise ValueError("duplicate provider configuration")
        index = len(self._providers)
        if len(parse_keys(settings.api_keys)) != index or self.find_changed_provider_slots(
            settings.api_keys
        ):
            raise ProviderListChangedError("供应商列表已变更，请刷新后重试")

        entry = {**tested.entry, "custom_name": custom_name.strip()}
        claimed_names = {saved.custom_name for saved in self._providers if saved.custom_name}
        entry["custom_name"] = _resolve_custom_name(None, entry, index, claimed_names)
        settings.api_keys.append({key: value for key, value in entry.items() if value})
        parse_keys(settings.api_keys)
        settings.save(self._config_dir / "settings.conf")
        provider.custom_name = entry["custom_name"]
        self._providers.append(provider)
        if provider.worker_validation.status != ValidationStatus.VALID:
            logger.warning(
                "provider %s worker validation failed (saved reviewer-only): %s",
                tested.entry.get("model") or "provider",
                provider.worker_validation.error or "unknown error",
            )
        self._reconcile_after_sync()
        del self._tested_providers[save_token]
        return index

    async def validate_candidate(
        self,
        key: str,
        model: str,
        base_url: str,
        runtime: str | None,
        *,
        force: bool = False,
        snapshot_catalog: bool = False,
        driver_id: str | None = None,
        cwd: str | None = None,
        provider_kind: str | None = None,
        model_catalog_path: str | None = None,
        provider_type: str | None = None,
    ) -> dict[str, Any]:
        """Validate the two execution paths used by workers and reviewers."""
        # 仅新候选按环境选择驱动。恢复会话时的驱动已选定，协议探测、缓存和实际请求都沿用它。
        effective_runtime = resolve_driver_id(runtime or self._runtime, driver_id=driver_id)
        provider = _candidate_provider(
            key,
            model,
            base_url,
            effective_runtime,
            provider_kind,
            model_catalog_path,
            provider_type=AuthProviderType(provider_type or AuthProviderType.API_KEY.value),
        )
        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION:
            return await self._validate_subscription_candidate(
                provider,
                runtime=runtime,
                effective_runtime=effective_runtime,
                model=model,
                key=key,
                base_url=base_url,
                provider_kind=provider_kind,
                model_catalog_path=model_catalog_path,
                force=force,
                cwd=cwd,
            )
        return await self._validate_api_key_candidate(
            provider,
            key=key,
            model=model,
            effective_runtime=effective_runtime,
            model_catalog_path=model_catalog_path,
            force=force,
            snapshot_catalog=snapshot_catalog,
            cwd=cwd,
        )

    async def validate_provider(
        self,
        provider_index: int,
        *,
        force: bool = False,
        driver_id: str | None = None,
        cwd: str | None = None,
    ) -> dict[str, Any]:
        if not (0 <= provider_index < len(self._providers)):
            raise ValueError(f"invalid provider index: {provider_index}")
        provider = self._providers[provider_index]
        provider.runtime = provider.runtime or self._runtime
        requested_runtime = provider.runtime
        fingerprint = self._provider_fingerprint(provider, driver_id=driver_id)
        cached_current = (
            provider.worker_validation.fingerprint == fingerprint
            and self._validation_cache_fresh(provider.worker_validation)
            and (
                provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION
                or (
                    provider.reviewer_validation.fingerprint == fingerprint
                    and self._validation_cache_fresh(provider.reviewer_validation)
                )
            )
        )
        if cached_current and not force:
            return _validation_payload(provider, fingerprint, default_runtime=self._runtime)
        entry_kind = provider.provider_kind
        result = await self.validate_candidate(
            provider.key or "",
            provider.model or "",
            provider.base_url or "",
            requested_runtime,
            force=force,
            driver_id=driver_id,
            cwd=cwd,
            provider_kind=entry_kind,
            model_catalog_path=provider.model_catalog_path,
            provider_type=provider.provider_type.value,
        )
        if not (
            0 <= provider_index < len(self._providers)
            and self._providers[provider_index] is provider
            and provider.runtime == requested_runtime
            and self._provider_fingerprint(provider, driver_id=driver_id) == fingerprint
        ):
            raise ValueError(f"provider {provider_index} changed during validation")
        # 探测写回持久化 provider：本次 worker 验证依赖的临时 kind 必须落到
        # provider 上，否则后续 opencode session 的注入会因无 kind 被跳过；
        # kind 只对该次验证解析的 effective URL 有效，一并记录。入参无 kind
        # 时结果是本次实测所得，来源记 "probe"——sync 据此把它当探测缓存
        # （显式配置被删除时可清掉）而非不可撤销的显式值。
        self._apply_candidate_result(provider_index, provider, result, entry_kind)
        if result.get("success") and provider.status == KeyStatus.EXHAUSTED:
            self._restore_exhausted_provider(provider_index)
        self._persist()
        return result

    async def ensure_provider_capability(
        self,
        provider_index: int,
        capability: str,
        *,
        runtime: str | None = None,
        cwd: str | None = None,
        provider_binding: SubscriptionBinding | None = None,
    ) -> None:
        """校验供应商能力。传入 runtime 时，Worker 和 Reviewer 均须匹配该驱动。"""
        provider = self.get_provider(provider_index)
        if (
            capability != "worker"
            and provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION
        ):
            raise ValueError("chatgpt_subscription supports Codex workers only")
        driver_id = canonical_driver_id(runtime) if runtime else None
        if driver_id and canonical_driver_id(provider.runtime or self._runtime) != driver_id:
            raise ValueError(
                f"provider {provider_index} is bound to {provider.runtime or self._runtime}, not {runtime}"
            )
        default_binding = self.resolve_provider_binding(provider_index)
        if provider_binding is not None and provider_binding != default_binding:
            if default_binding is None:
                raise ValueError(
                    "Codex session belongs to a different authentication configuration"
                )
            # A probe for a recorded home must not update the default home's validation.
            fingerprint = self._provider_fingerprint(
                provider, provider_binding=provider_binding, driver_id=driver_id
            )
            probe = await self._probe_worker(provider, cwd=cwd, provider_binding=provider_binding)
            if self.resolve_provider_binding(provider_index) != default_binding or (
                self.get_provider(provider_index) is not provider
                or self._provider_fingerprint(
                    provider, provider_binding=provider_binding, driver_id=driver_id
                )
                != fingerprint
            ):
                raise ValueError(f"provider {provider_index} changed during validation")
            validation = probe.to_dict()
        else:
            result = await self.validate_provider(provider_index, cwd=cwd, driver_id=driver_id)
            validation = result["worker" if capability == "worker" else "reviewer"]
        if validation.get("status") != ValidationStatus.VALID.value:
            error = validation.get("error") or f"{capability} validation failed"
            if (
                capability == "worker"
                and provider.provider_type == AuthProviderType.API_KEY
                and provider_binding is None
                and validation.get("quota_exhausted") is True
            ):
                raise WorkerQuotaExhaustedError(f"provider {provider_index} worker quota exhausted")
            raise ValueError(f"provider {provider_index} {capability} validation failed: {error}")

    async def set_keys_validated(self, keys: list[dict[str, str]]) -> None:
        """Validate entries independently before replacing settings.conf."""
        from workflow_controller.core.auth_rotator.key_store import parse_keys
        from workflow_controller.core.auth_rotator.settings import normalize_keys

        parse_keys(normalize_keys(keys))
        previous_settings = self._load_global_settings()
        validated: list[dict[str, Any]] = []
        normalized: list[dict[str, str]] = []
        kind_sources: list[str | None] = []
        used_existing: set[int] = set()
        seen_fingerprints: set[str] = set()
        claimed_custom_names: set[str] = set()
        for position, raw in enumerate(keys):
            resolved = await _resolve_settings_entry(
                raw, config_dir=self._config_dir, default_runtime=self._runtime
            )
            if resolved is None:
                continue
            _, entry, candidate = resolved
            existing, kind_source, fingerprint = self._entry_kind_context(
                candidate, entry, used_existing, seen_fingerprints
            )
            entry["custom_name"] = _resolve_custom_name(
                existing, entry, position, claimed_custom_names
            )
            if existing is not None and _existing_validations_match(existing, fingerprint):
                result = _validation_payload(existing, fingerprint, default_runtime=self._runtime)
            else:
                result = await self.validate_candidate(
                    entry["key"],
                    entry["model"],
                    entry["base_url"],
                    entry["runtime"],
                    provider_kind=candidate.provider_kind,
                    model_catalog_path=candidate.model_catalog_path,
                    provider_type=entry.get("type"),
                )
            if result.get("provider_kind") and kind_source is None:
                # 候选验证时无 kind，结果里的 kind 是本次实测探测所得
                kind_source = "probe"
            _report_validation_outcome(result, existing, entry)
            validated.append(result)
            kind_sources.append(kind_source)
            normalized.append({k: v for k, v in entry.items() if v})

        if self._load_global_settings() != previous_settings:
            raise ProviderListChangedError("供应商设置已变更，请刷新后重试")
        self.set_keys(normalized)
        self._writeback_probed_kinds(validated, kind_sources)
        self._persist()

    def activate_provider(self, index: int) -> bool:
        """Directly activate the provider at the given index.

        Only providers with status UNUSED or ACTIVE can be activated.
        Returns True if the switch was successful.
        """
        if not (0 <= index < len(self._providers)):
            return False
        p = self._providers[index]
        if p.status not in (KeyStatus.UNUSED, KeyStatus.ACTIVE):
            return False
        if index == self._active_index:
            return True  # already active
        self._set_active(index)
        logger.info(
            "activate_provider: switched to %d (%s | %s)",
            index,
            p.provider_type.value,
            p.model or "(default)",
        )
        return True

    def rotate_to_first_available(self) -> bool:
        """Scan all providers, skip current, switch to the first available one.

        Scans from index 0 upwards. Skips the active index. Any provider
        with status UNUSED or ACTIVE qualifies.
        Returns True if a rotation occurred, False if no other provider
        is available (stuck on current).
        """
        if not self._providers:
            return False
        current = self._active_index
        for i, p in enumerate(self._providers):
            if i == current or p.provider_type != self._active_provider.provider_type:
                continue
            if p.status in (KeyStatus.UNUSED, KeyStatus.ACTIVE):
                self._set_active(i)
                logger.info(
                    "rotate_to_first_available: %d (%s) → %d (%s)",
                    current,
                    self._providers[current].provider_type.value,
                    i,
                    p.provider_type.value,
                )
                return True
        logger.warning(
            "rotate_to_first_available: %d stuck — no other provider available",
            current,
        )
        return False

    def sync_providers_from_config(self) -> None:
        """Rebuild the providers list from settings.conf (the single source of
        truth for keys/models), preserving per-key runtime status.

        Keys absent from settings.conf are dropped — auth_state.json never
        revives a key the user has removed. First-run migration of a legacy
        .env key is handled once by GlobalSettings.load().
        """
        from workflow_controller.core.auth_rotator.key_store import parse_keys
        from workflow_controller.core.auth_rotator.settings import GlobalSettings

        settings_path = self._config_dir / "settings.conf"
        settings = GlobalSettings.load(settings_path)
        try:
            parsed = parse_keys(settings.api_keys)
        except ValueError as exc:
            raise ValueError(f"invalid provider entry in {settings_path}: {exc}") from exc

        old_providers = list(self._providers)
        used_old: set[int] = set()
        new_providers: list[AuthProvider] = []

        for position, pk in enumerate(parsed):
            existing_index = _match_old_provider_index(
                old_providers, pk, used_old, position, default_runtime=self._runtime
            )
            existing = old_providers[existing_index] if existing_index is not None else None
            kind_url = (pk.base_url or settings.default_url) or None
            if existing is not None and existing_index is not None:
                new_providers.append(self._synced_provider(existing, pk, kind_url))
            else:
                new_providers.append(_new_provider_from_entry(pk, kind_url))

        self._cancel_reset_task()
        self._providers = new_providers
        self._ensure_unique_custom_names()
        self._reconcile_after_sync()
        self.schedule_pending_resets()

    def delete_provider(self, provider_index: int) -> bool:
        """Remove one configured provider without probing the remaining pool."""
        if not 0 <= provider_index < len(self._providers):
            return False
        from workflow_controller.core.auth_rotator.settings import GlobalSettings

        settings = GlobalSettings.load(self._config_dir / "settings.conf")
        if provider_index >= len(settings.api_keys):
            return False
        entry = settings.api_keys[provider_index]
        provider = self._providers[provider_index]
        entry_matches = _entry_matches_provider(entry, provider, default_runtime=self._runtime)
        if not entry_matches:
            return False
        settings.api_keys.pop(provider_index)
        settings.save(self._config_dir / "settings.conf")
        if provider_index < self._active_index:
            self._active_index -= 1
        elif provider_index == self._active_index:
            self._active_index = 0
        self.sync_providers_from_config()
        return True

    def rotate_to_next_key(self) -> bool:
        """Rotate to the next available provider. Returns False if none available."""
        provider_type = self._active_provider.provider_type
        # Forward from current+1 to end
        for i in range(self._active_index + 1, len(self._providers)):
            p = self._providers[i]
            if p.status in (KeyStatus.UNUSED,) and p.provider_type == provider_type:
                self._set_active(i)
                return True

        # Wrap from 0 back to current
        for i in range(0, self._active_index):
            p = self._providers[i]
            if p.status in (KeyStatus.UNUSED,) and p.provider_type == provider_type:
                self._set_active(i)
                return True

        # Stale exhausted with passed reset_at
        for i, p in enumerate(self._providers):
            same_type_exhausted = (
                p.provider_type == provider_type and p.status == KeyStatus.EXHAUSTED
            )
            if same_type_exhausted and p.reset_at and p.reset_at < datetime.now(tz=UTC):
                p.scope = None
                p.reset_at = None
                self._set_active(i)
                return True

        return False

    def set_keys(self, keys: list[dict[str, str]]) -> None:
        """Save new key list, reset exhausted state.

        Each entry is a dict with 'key' (required), 'model' (required), 'base_url' (required).
        """
        from workflow_controller.core.auth_rotator.key_store import parse_keys
        from workflow_controller.core.auth_rotator.settings import GlobalSettings, normalize_keys

        parse_keys(normalize_keys(keys))
        settings = GlobalSettings.load(self._config_dir / "settings.conf")
        settings.api_keys = keys
        settings.save(self._config_dir / "settings.conf")
        if not keys:
            self._key_store.set("")
            self._key_store.set_model(None)
        self.sync_providers_from_config()

    def set_api_key(self, key: str) -> None:
        """Persist a single key (backward compat)."""
        self._key_store.set(key)
        self.sync_providers_from_config()

    # --- Key / provider management -----------------------------------------

    def set_global_settings(self, **kwargs: Any) -> None:
        """Update global settings.conf fields."""
        from workflow_controller.core.auth_rotator.key_store import parse_keys
        from workflow_controller.core.auth_rotator.settings import GlobalSettings, normalize_keys

        settings = GlobalSettings.load(self._config_dir / "settings.conf")
        keys = kwargs.pop("api_keys", None)
        if keys is not None:
            if not isinstance(keys, list):
                raise ValueError("api_keys must be a list")
            settings.api_keys = normalize_keys(keys)
            parse_keys(settings.api_keys)
        for k, v in kwargs.items():
            if hasattr(settings, k) and v is not None:
                setattr(settings, k, v)
        settings.save(self._config_dir / "settings.conf")
        if keys is not None or "default_url" in kwargs:
            # default_url 是省略 base_url 条目的 effective URL 组成部分：
            # 变了即可能换端点/换协议——sync 按 provider_kind_url 清失效
            # kind，指纹含 effective URL 使旧 VALID 验证不再复用。
            self.sync_providers_from_config()

    def find_changed_provider_slots(self, keys: Any) -> list[int]:
        """Identify existing slots that an update would change or remove."""
        from workflow_controller.core.auth_rotator.key_store import parse_keys
        from workflow_controller.core.auth_rotator.settings import normalize_keys

        if not isinstance(keys, list):
            raise ValueError("api_keys must be a list")
        parsed = parse_keys(normalize_keys(keys))
        return [
            index
            for index, provider in enumerate(self._providers)
            if index >= len(parsed) or not self._matches_provider_entry(provider, parsed[index])
        ]

    def get_global_settings_dict(self) -> dict[str, Any]:
        s = self._load_global_settings()
        masked_keys = []
        provider_index = 0
        for entry in s.api_keys:
            key = entry.get("key", "")
            masked_entry: dict[str, str] = {"key": _mask_key_for_display(key)}
            if entry.get("model"):
                masked_entry["model"] = entry["model"]
            if entry.get("base_url"):
                masked_entry["base_url"] = entry["base_url"]
            if entry.get("runtime"):
                masked_entry["runtime"] = entry["runtime"]
            custom_name = entry.get("custom_name")
            if entry.get("type"):
                masked_entry["type"] = entry["type"]
            if key.strip() or entry.get("type") == AuthProviderType.CHATGPT_SUBSCRIPTION.value:
                if not custom_name:
                    provider = (
                        self._providers[provider_index]
                        if provider_index < len(self._providers)
                        else None
                    )
                    custom_name = provider.custom_name if provider is not None else None
                provider_index += 1
            if custom_name:
                masked_entry["custom_name"] = custom_name
            masked_keys.append(masked_entry)
        return {
            "api_keys": masked_keys,
            "default_model": s.default_model,
            "default_url": s.default_url,
        }

    def get_api_keys_for_ui(self) -> list[dict[str, Any]]:
        """Return structured key list for settings UI."""
        from workflow_controller.core.auth_rotator.settings import GlobalSettings

        settings = GlobalSettings.load(self._config_dir / "settings.conf")
        result = []
        provider_index = 0
        for entry in settings.api_keys:
            key = entry.get("key", "")
            if not key.strip() and entry.get("type") != AuthProviderType.CHATGPT_SUBSCRIPTION.value:
                continue
            item: dict[str, Any] = {
                "key": key,
                "masked": _mask_key_for_display(key),
                "provider_index": provider_index,
            }
            if entry.get("type"):
                item["type"] = entry["type"]
            if entry.get("model"):
                item["model"] = entry["model"]
            if entry.get("base_url"):
                item["base_url"] = entry["base_url"]
            if entry.get("runtime"):
                item["runtime"] = entry["runtime"]
            if entry.get("model_catalog_path"):
                item["model_catalog_path"] = entry["model_catalog_path"]
            if entry.get("provider_kind"):
                item["provider_kind"] = entry["provider_kind"]
            provider = (
                self._providers[provider_index] if provider_index < len(self._providers) else None
            )
            # conf 未回写回填名时以 provider 侧（auth_state.json）为准。
            if entry.get("custom_name") or (provider is not None and provider.custom_name):
                item["custom_name"] = entry.get("custom_name") or provider.custom_name
            if provider is not None:
                item["worker_validation"] = provider.worker_validation.to_dict()
                item["reviewer_validation"] = provider.reviewer_validation.to_dict()
            result.append(item)
            provider_index += 1
        return result

    def rotate_key(self) -> bool:
        """Rotate to next available API key. Returns True if rotated."""
        self._reset_at = None
        for i in range(1, len(self._providers)):
            idx = (self._active_index + i) % len(self._providers)
            provider = self._providers[idx]
            if (
                provider.provider_type == self._active_provider.provider_type
                and provider.status in (KeyStatus.UNUSED, KeyStatus.ACTIVE)
            ):
                self._set_active(idx)
                self._fire_loop_engine_hook()
                return True
        return False

    def set_loop_engine_hook(self, hook: Callable[[], None] | None) -> None:
        self._loop_engine_hook = hook

    def set_quota_warning_callback(self, cb: Callable[..., None]) -> None:
        self._quota_warning_callbacks.append(cb)

    def on_quota_warning(
        self, *, utilization: float, scope: str, reset_at: datetime | None
    ) -> None:
        for cb in list(self._quota_warning_callbacks):
            try:
                cb(utilization=utilization, scope=scope, reset_at=reset_at)
            except Exception:
                logger.exception("quota_warning_callback failed")

    def on_limit_detected(self, match: LimitMatch, *, reset_at: datetime | None) -> None:
        now = time.monotonic()
        if now - self._last_limit_event_at < self._dedup_window_seconds:
            logger.info("AuthRotator: limit dedup window active — ignoring")
            return
        self._last_limit_event_at = now

        if match.scope == "rate_limit":
            logger.warning("AuthRotator: API rate_limit hit — staying on %s", self._mode.value)
            return

        if match.scope == "auth_error":
            self.rotate_bound_provider(
                self._active_index,
                scope="auth_error",
                runtime=self._active_provider.runtime or self._runtime,
                error=match.source,
            )
            return

        if match.scope in ("weekly", "5h"):
            self._handle_limit_detected(scope=match.scope, reset_at=reset_at)
            return

    # --- Mode control ------------------------------------------------------

    def on_rate_limit(self, *, scope: str, reset_at: datetime | None) -> None:
        now = time.monotonic()
        if now - self._last_limit_event_at < self._dedup_window_seconds:
            return
        self._last_limit_event_at = now

        if scope in ("5h", "weekly"):
            self._handle_limit_detected(scope=scope, reset_at=reset_at)
            return

        logger.warning("AuthRotator.on_rate_limit: unknown scope=%r", scope)

    def reviewer_model(self, provider_index: int | None, fallback: str = "") -> str:
        provider = self.get_provider(provider_index)
        return self._direct_test_model(
            provider.model or fallback,
            provider.runtime or self._runtime,
        )

    def reviewer_thinking_type(
        self,
        provider_index: int | None,
        *,
        requested_mode: str = "disabled",
    ) -> str | None:
        """Resolve a requested thinking shape against the provider capability set."""
        validation = self.get_provider(provider_index).reviewer_validation
        return _resolve_thinking_type(validation.thinking_modes, requested_mode)

    def _build_subscription_binding(self, provider: AuthProvider) -> SubscriptionBinding | None:
        """Construct the local login binding used by queries and candidate probes."""
        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION:
            return SubscriptionBinding(self._subscription_home)
        return None

    def _matches_provider_entry(self, provider: AuthProvider, entry: ParsedKey) -> bool:
        """Compare provider settings that affect execution."""
        return (
            entry.provider_type == provider.provider_type
            and entry.key == provider.key
            and entry.model == provider.model
            and entry.base_url == provider.base_url
            and (entry.runtime or self._runtime) == (provider.runtime or self._runtime)
            and entry.model_catalog_path == provider.model_catalog_path
            and entry.provider_kind
            == (provider.provider_kind if provider.provider_kind_source == "explicit" else None)
        )

    def _snapshot_provider_settings(self, provider: AuthProvider) -> ProviderSettings:
        """Snapshot provider fields with the current global defaults."""
        settings = self._load_global_settings()
        return ProviderSettings(
            key=provider.key,
            model=provider.model,
            is_subscription=provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION,
            base_url=provider.base_url,
            default_model=settings.default_model,
            default_url=settings.default_url,
            model_catalog_path=provider.model_catalog_path,
            provider_kind=provider.provider_kind,
            provider_kind_url=provider.provider_kind_url,
        )

    def _build_api_env(
        self, out: dict[str, str], provider: AuthProvider, *, driver_id: str | None = None
    ) -> dict[str, str]:
        from workflow_controller.driver.factory import get_provider_env_builder

        settings = self._snapshot_provider_settings(provider)
        if not settings.key and not settings.is_subscription:
            return out
        runtime = resolve_driver_id(provider.runtime or self._runtime, driver_id=driver_id)
        return get_provider_env_builder(runtime).apply_provider_settings(out, settings)

    def _persist_provider_catalog_path(
        self,
        provider_index: int,
        provider: AuthProvider,
        model_catalog_path: str,
    ) -> None:
        """Persist a resolved catalog only while its settings slot still matches."""
        from workflow_controller.core.auth_rotator.key_store import parse_key_entry
        from workflow_controller.core.auth_rotator.settings import GlobalSettings

        settings_path = self._config_dir / "settings.conf"
        settings = GlobalSettings.load(settings_path)
        if not 0 <= provider_index < len(settings.api_keys):
            logger.warning(
                "cannot persist Codex catalog path for missing provider %s",
                provider_index,
            )
            return
        entry = settings.api_keys[provider_index]
        parsed = parse_key_entry(entry)
        if parsed is None or not self._matches_provider_entry(provider, parsed):
            return
        if entry.get("model_catalog_path") == model_catalog_path:
            return
        entry["model_catalog_path"] = model_catalog_path
        settings.save(settings_path)

    # --- Rate limit handling -----------------------------------------------

    def _register_tested_provider(
        self,
        entry: dict[str, str],
        result: dict[str, Any],
        defaults: GlobalSettings,
        catalog_digest: str | None,
        draft_fp: str,
    ) -> str:
        """把通过测试的候选条目写回验证结果并签发保存凭证。"""
        provider = _candidate_provider(
            entry["key"],
            entry["model"],
            entry["base_url"],
            entry["runtime"],
            None,
            entry["model_catalog_path"],
            provider_type=AuthProviderType(entry["type"]),
        )
        self._writeback_provider_validation(provider, result, "probe")
        tested = _TestedProvider(
            entry,
            provider,
            result["fingerprint"],
            defaults.default_model,
            catalog_digest,
            draft_fp,
        )
        return _issue_save_token(self._tested_providers, tested)

    async def _run_pending_candidate_test(
        self,
        draft_fingerprint: str,
        *,
        key: str,
        model: str,
        base_url: str,
        runtime: str,
        model_catalog_path: str,
        provider_type: str,
    ) -> tuple[dict[str, Any], bool]:
        """登记后跑一次强制候选验证并在结束时注销；返回 (结果, 本次是否仍是该草稿的最新测试)。"""
        attempt = object()
        self._pending_provider_tests[draft_fingerprint] = attempt
        try:
            result = await self.validate_candidate(
                key,
                model,
                base_url,
                runtime,
                model_catalog_path=model_catalog_path,
                provider_type=provider_type,
                force=True,
                snapshot_catalog=True,
            )
        finally:
            latest = self._pending_provider_tests.get(draft_fingerprint) is attempt
            if latest:
                del self._pending_provider_tests[draft_fingerprint]
        return result, latest

    async def _validate_subscription_candidate(
        self,
        provider: AuthProvider,
        *,
        runtime: str | None,
        effective_runtime: str,
        model: str,
        key: str,
        base_url: str,
        provider_kind: str | None,
        model_catalog_path: str | None,
        force: bool,
        cwd: str | None,
    ) -> dict[str, Any]:
        """校验 ChatGPT 订阅候选配置并探测其 worker 能力。"""
        _check_subscription_candidate(
            provider,
            runtime=runtime,
            effective_runtime=effective_runtime,
            model=model,
            key=key,
            base_url=base_url,
            provider_kind=provider_kind,
            model_catalog_path=model_catalog_path,
        )
        return await self._probe_validations(
            provider,
            runtime=effective_runtime,
            catalog_status=None,
            catalog_name=None,
            force=force,
            cwd=cwd,
        )

    async def _validate_api_key_candidate(
        self,
        provider: AuthProvider,
        *,
        key: str,
        model: str,
        effective_runtime: str,
        model_catalog_path: str | None,
        force: bool,
        snapshot_catalog: bool,
        cwd: str | None,
    ) -> dict[str, Any]:
        """API key 候选：codex 先解析模型目录，opencode 先实测端点协议，再探测两项能力。"""
        # opencode 运行时先实测端点协议（OpenAI 兼容 vs Anthropic），写回
        # provider_kind——注入只信这个事实，不做 URL 猜测。探测失败不拦
        # 整体验证（端点可能只支持其中一种协议而模型探测走另一路），
        # kind=None 时 _build_api_env 会跳过注入并在日志提示。
        # 探测先于 fingerprint/缓存：kind 参与 fingerprint，未显式给 kind 的
        # 候选每次先实测再查缓存，协议不同即指纹不同、VALID 缓存不串。
        # base_url 与 _build_api_env 同规则解析 effective 值；Codex 必须显式
        # 绑定 provider base_url，不继承全局默认 URL。
        effective_base_url = provider.base_url or (
            "" if effective_runtime == "codex_cli" else self._load_global_settings().default_url
        )
        catalog_status, catalog_name = await self._resolve_candidate_catalog(
            provider,
            model=model,
            effective_runtime=effective_runtime,
            provided_path=model_catalog_path or "",
        )
        if catalog_status in ("custom_required", "custom_invalid"):
            return await self._catalog_invalid_payload(
                provider,
                effective_runtime,
                catalog_status,
            )
        if effective_runtime == "opencode":
            await self._maybe_probe_kind(
                provider, key=key, model=model, base_url=effective_base_url
            )
        catalog_digest = (
            _provider_catalog_digest(provider.model_catalog_path)
            if snapshot_catalog and effective_runtime == "codex_cli"
            else None
        )
        result = await self._probe_validations(
            provider,
            runtime=effective_runtime,
            catalog_status=catalog_status,
            catalog_name=catalog_name,
            force=force,
            cwd=cwd,
        )
        if catalog_digest is not None:
            result["_catalog_digest"] = catalog_digest
        return result

    async def _resolve_candidate_catalog(
        self,
        provider: AuthProvider,
        *,
        model: str,
        effective_runtime: str,
        provided_path: str,
    ) -> tuple[str | None, str | None]:
        """codex 候选解析模型目录并把解析路径写回 provider；其余运行时无目录状态。"""
        if effective_runtime != "codex_cli":
            return None, None
        catalog_status, catalog_path, catalog_display = await _resolve_codex_catalog_entry(
            model=model, config_dir=self._config_dir, provided_path=provided_path
        )
        if catalog_status in ("custom_required", "custom_invalid"):
            return catalog_status, None
        if catalog_path is not None:
            provider.model_catalog_path = catalog_path
            return catalog_status, catalog_display
        return catalog_status, None

    async def _probe_worker(
        self,
        provider: AuthProvider,
        *,
        cwd: str | None = None,
        provider_binding: SubscriptionBinding | None = None,
    ) -> ProviderValidation:
        binding = provider_binding or self._build_subscription_binding(provider)
        fingerprint = self._provider_fingerprint(
            provider, provider_binding=binding, driver_id=provider.runtime
        )
        return await _run_worker_probe(
            provider,
            runtime=provider.runtime or self._runtime,
            fingerprint=fingerprint,
            cwd=cwd,
            binding=binding,
            consume=self._consume_worker_probe,
        )

    async def _consume_worker_probe(
        self,
        provider: AuthProvider,
        probe_cwd: str,
        state: dict[str, Any],
        binding: SubscriptionBinding | None,
    ) -> None:
        """执行一次 worker 探测查询；进度经 state 传出（超时取消后宿主仍可见）。"""
        await _consume_worker_probe_stream(
            provider,
            runtime=provider.runtime or self._runtime,
            settings=self._snapshot_provider_settings(provider),
            probe_cwd=probe_cwd,
            state=state,
            binding=binding,
        )

    async def _probe_reviewer(
        self,
        provider: AuthProvider,
    ) -> ProviderValidation:
        fingerprint = self._provider_fingerprint(provider, driver_id=provider.runtime)
        env = self._build_api_env({}, provider, driver_id=provider.runtime)
        model = self._direct_test_model(
            provider.model or env.get("ANTHROPIC_MODEL", ""),
            provider.runtime,
        )
        return await _run_reviewer_probe(
            provider,
            fingerprint=fingerprint,
            env=env,
            model=model,
            probe_mode=self._probe_reviewer_mode,
        )

    async def _probe_reviewer_mode(
        self,
        provider: AuthProvider,
        env: dict[str, str],
        model: str,
        mode: str,
    ) -> str:
        return await _probe_reviewer_mode_http(provider, env, model, mode)

    def _provider_fingerprint(
        self,
        provider: AuthProvider,
        *,
        include_kind: bool = True,
        provider_binding: SubscriptionBinding | None = None,
        driver_id: str | None = None,
    ) -> str:
        # provider_kind 决定 opencode 实际加载的 ai-sdk 包（npm/provider 行为
        # 不同），必须入指纹：显式改 kind 不能命中旧 VALID 缓存。base_url 与
        # _build_api_env 同规则取 effective 值：依赖默认 URL 的非 Codex 条目
        # 在 default_url 变化后指纹必须变化，否则旧验证跨端点复用。
        # 同一提供方可同时服务已绑定的会话和被环境覆盖的新候选。按实际驱动区分验证结果。
        # include_kind=False 供「配置身份」匹配（set_keys_validated 复用
        # 已有条目）：探测 kind 只存 auth_state，条目回传不带它。
        binding = provider_binding or self._build_subscription_binding(provider)
        return _compute_provider_fingerprint(
            provider,
            fingerprint_version=self._FINGERPRINT_VERSION,
            default_runtime=self._runtime,
            get_default_url=lambda: self._load_global_settings().default_url,
            include_kind=include_kind,
            binding=binding,
            driver_id=driver_id,
        )

    async def _check_auth_api_key(
        self,
        provider: AuthProvider,
        settings: GlobalSettings,
        effective_runtime: str,
    ) -> None:
        """Test the API key path of check_auth; results land on the _last_auth_check_* flags."""
        from workflow_controller.driver.claude.anthropic_http import AnthropicHttpClient

        # --- test API key ---
        # Providers (settings.conf) OR env credentials (ANTHROPIC_AUTH_TOKEN /
        # ANTHROPIC_API_KEY) both qualify — env_for_driver passes the latter to
        # the SDK, so a host with only GLM/third-party env set (no settings.conf)
        # still gets tested here instead of being short-circuited to "No API key".
        if (
            self._providers
            or os.environ.get("ANTHROPIC_AUTH_TOKEN")
            or os.environ.get("ANTHROPIC_API_KEY")
        ):
            env = dict(os.environ)
            built = self.build_env(env)
            sdk_env: dict[str, str] = {}
            for k in (
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_BASE_URL",
                "ANTHROPIC_MODEL",
            ):
                if built.get(k):
                    sdk_env[k] = built[k]
            model = (
                provider.model or settings.default_model or os.environ.get("ANTHROPIC_MODEL") or ""
            )
            model = self._direct_test_model(model, effective_runtime)
            client = AnthropicHttpClient()
            try:
                result = await client.request(prompt="hi", model=model, env=sdk_env)
                if result.is_error:
                    self._last_auth_check_error = result.error
                else:
                    self._last_auth_check_ok = True
                    self._last_auth_check_error = ""
                    self._reactivate_exhausted_active()
            except Exception as e:
                self._last_auth_check_error = str(e)
        else:
            self._last_auth_check_error = "No API key configured"

    async def _check_auth_oauth_cli(
        self,
        provider: AuthProvider,
        settings: GlobalSettings,
    ) -> None:
        """claude_cli runtime 的 OAuth 健康探测：一次 hi 查询按 STEP_FINISH 判定。"""
        from workflow_controller.driver.factory import create_driver
        from workflow_controller.session.events import EventType

        cli_driver = create_driver(driver_id="claude_cli", permission_mode="bypassPermissions")
        model = provider.model or settings.default_model or "claude-sonnet-4-6"
        try:
            async for event in cli_driver.query(prompt="hi", model=model, max_turns=1, env={}):
                if event.event_type == EventType.STEP_FINISH:
                    self._record_oauth_step(event)
                    break
        except Exception as e:
            self._last_oauth_error = str(e)

    def _record_oauth_step(self, event: Event) -> None:
        """按 STEP_FINISH 事件的 is_error 记录 OAuth 探测结果。"""
        if event.data.get("is_error"):
            self._last_oauth_error = str(event.data.get("result") or "unknown")
        else:
            self._last_oauth_ok = True

    def _reactivate_exhausted_active(self) -> None:
        """Restore the active provider after a successful key check."""
        self._restore_exhausted_provider(self._active_index)
        if not (0 <= self._active_index < len(self._providers)):
            return
        provider = self._providers[self._active_index]
        if provider.status != KeyStatus.INVALID or provider.scope != "auth_error":
            return
        self._cancel_provider_reset(self._active_index)
        provider.status = KeyStatus.ACTIVE
        provider.exhausted_at = None
        provider.reset_at = None
        provider.scope = None
        self._persist()

    async def _maybe_probe_kind(
        self,
        provider: AuthProvider,
        *,
        key: str,
        model: str,
        base_url: str,
    ) -> None:
        """opencode 候选无显式 kind 且有 base_url 时实测端点协议并写回。"""
        if not base_url or provider.provider_kind:
            return
        probed = await self.probe_provider_kind(key, base_url, model)
        if probed:
            provider.provider_kind = probed
            logger.info("probed provider_kind for %s: %s", base_url, probed)

    async def _probe_validations(
        self,
        provider: AuthProvider,
        *,
        runtime: str,
        catalog_status: str | None,
        catalog_name: str | None,
        force: bool,
        cwd: str | None,
    ) -> dict[str, Any]:
        """按指纹取缓存或并发实测 worker/reviewer，组装候选验证结果。"""
        fingerprint = self._provider_fingerprint(provider, driver_id=runtime)
        cached = self._probe_cache.get(fingerprint)
        if provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION:
            worker = await self._probe_worker(provider, cwd=cwd)
            reviewer = ProviderValidation(
                capability="anthropic_http",
                status=ValidationStatus.INVALID,
                fingerprint=fingerprint,
                checked_at=worker.checked_at,
                error="chatgpt_subscription supports Codex workers only",
            )
        elif cached is not None and not force:
            worker, reviewer = cached
        else:
            worker, reviewer = await asyncio.gather(
                self._probe_worker(provider, cwd=cwd),
                self._probe_reviewer(provider),
            )
            if (
                worker.status == ValidationStatus.VALID
                and reviewer.status == ValidationStatus.VALID
            ):
                self._probe_cache[fingerprint] = (worker, reviewer)
        return _probe_result_payload(
            provider,
            worker,
            reviewer,
            runtime=runtime,
            fingerprint=fingerprint,
            catalog_status=catalog_status,
            catalog_name=catalog_name,
        )

    async def _catalog_invalid_payload(
        self,
        provider: AuthProvider,
        effective_runtime: str,
        catalog_status: str,
    ) -> dict[str, Any]:
        """Codex catalog preflight 失败时仍独立给出 Reviewer 探测结果。"""
        reviewer = await self._probe_reviewer(provider)
        return _catalog_invalid_payload(
            provider,
            reviewer,
            effective_runtime=effective_runtime,
            catalog_status=catalog_status,
        )

    def _apply_candidate_result(
        self,
        provider_index: int,
        provider: AuthProvider,
        result: dict[str, Any],
        entry_kind: str | None,
    ) -> None:
        """把 validate_candidate 结果写回 provider（kind/catalog 路径/两项验证）。"""
        if result.get("provider_kind"):
            provider.provider_kind = result["provider_kind"]
            provider.provider_kind_url = (
                provider.base_url or self._load_global_settings().default_url
            ) or None
            if not entry_kind:
                provider.provider_kind_source = "probe"
        if result.get("model_catalog_path"):
            catalog_path = str(result["model_catalog_path"])
            self._persist_provider_catalog_path(
                provider_index,
                provider,
                catalog_path,
            )
            provider.model_catalog_path = catalog_path
        provider.worker_validation = ProviderValidation.from_dict(
            result["worker"],
            f"worker/{provider.runtime}",
        )
        provider.reviewer_validation = ProviderValidation.from_dict(
            result["reviewer"],
            "anthropic_http",
        )

    def _entry_kind_context(
        self,
        candidate: AuthProvider,
        entry: dict[str, str],
        used_existing: set[int],
        seen_fingerprints: set[str],
    ) -> tuple[AuthProvider | None, str | None, str]:
        """匹配已有条目、继承仍有效的探测 kind 并登记候选指纹。"""
        # 已有条目按不含 kind 的配置身份匹配：探测 kind 只存 auth_state，
        # UI 回传条目不带它，若按含 kind 的指纹匹配，每次保存都会因
        # 「条目无 kind vs provider 有 kind」触发无谓的重新探测。
        existing = self._claim_existing_provider(candidate, used_existing)
        # 无显式 kind 时继承仍新鲜（provider_kind_url == 当前
        # effective URL）的探测缓存：kind 对该 URL 依旧是实测事实，
        # 继承后即可复用其 VALID 验证；URL 已变则不继承，
        # validate_candidate 对新 URL 重新实测协议。显式来源
        # （provider_kind_source == "explicit"）的旧 kind 不继承——
        # 条目不带 kind 保存即用户删除了显式纠偏，须重新探测而非沿用。
        inherited = self._try_inherit_probed_kind(candidate, existing, entry["base_url"])
        if entry["provider_kind"]:
            kind_source: str | None = "explicit"
        elif inherited:
            kind_source = (existing.provider_kind_source if existing else None) or "probe"
        else:
            kind_source = None
        fingerprint = self._provider_fingerprint(candidate)
        if fingerprint in seen_fingerprints:
            raise ValueError(
                "duplicate provider configuration: key, model, base_url and runtime must be unique"
            )
        seen_fingerprints.add(fingerprint)
        return existing, kind_source, fingerprint

    def _claim_existing_provider(
        self, candidate: AuthProvider, used_existing: set[int]
    ) -> AuthProvider | None:
        """按不含 kind 的配置身份认领首个未占用的已有 provider。"""
        candidate_fp = self._provider_fingerprint(candidate, include_kind=False)
        for index, provider in enumerate(self._providers):
            if index not in used_existing and (
                self._provider_fingerprint(provider, include_kind=False) == candidate_fp
            ):
                used_existing.add(index)
                return provider
        return None

    def _try_inherit_probed_kind(
        self,
        candidate: AuthProvider,
        existing: AuthProvider | None,
        entry_base_url: str,
    ) -> bool:
        """候选未显式指定 kind 时，若已有条目的探测 kind 针对同一有效 URL，则继承之。"""
        if candidate.provider_kind or existing is None or not existing.provider_kind:
            return False
        if existing.provider_kind_source == "explicit":
            return False
        effective_url = (entry_base_url or self._load_global_settings().default_url) or ""
        if (existing.provider_kind_url or "") != effective_url:
            return False
        candidate.provider_kind = existing.provider_kind
        return True

    def _writeback_probed_kinds(
        self,
        validated: list[dict[str, Any]],
        kind_sources: list[str | None],
    ) -> None:
        """把探测/继承出的 kind 与两项验证结果写回保存后的 provider。"""
        # 探测/继承出的 kind 写回 provider（auth_state.json，含其生效
        # URL 与来源）：后续 opencode 注入与指纹以 provider 上的值为准，
        # settings.conf 条目保持无 kind（显式配置除外）。无 kind 事实
        # 来源时清空旧值：显式纠偏被删除且未重新探测出 kind，残留会被
        # validate_provider 当已知协议跳过 probe。
        for provider, saved_result, kind_source in zip(
            self._providers,
            validated,
            kind_sources,
            strict=True,
        ):
            self._writeback_provider_validation(provider, saved_result, kind_source)

    def _writeback_provider_validation(
        self, provider: AuthProvider, result: dict[str, Any], kind_source: str | None
    ) -> None:
        """Apply protocol metadata and both probe results to one provider."""
        provider.provider_kind = result.get("provider_kind")
        provider.provider_kind_url = None
        provider.provider_kind_source = None
        if provider.provider_kind:
            provider.provider_kind_url = (
                provider.base_url or self._load_global_settings().default_url or None
            )
            provider.provider_kind_source = kind_source
        provider.worker_validation = ProviderValidation.from_dict(
            result["worker"], f"worker/{provider.runtime}"
        )
        provider.reviewer_validation = ProviderValidation.from_dict(
            result["reviewer"], "anthropic_http"
        )

    def _synced_provider(
        self,
        existing: AuthProvider,
        pk: ParsedKey,
        kind_url: str | None,
    ) -> AuthProvider:
        """把 settings.conf 条目合并进匹配到的旧 provider，保留探测 kind 缓存语义。"""
        # 明文 key 只在 settings.conf：落盘恢复的 provider 先回填 key，配置指纹才与持久化时一致
        existing.key = pk.key
        old_fingerprint = self._provider_fingerprint(existing)
        worker_fingerprint_current = existing.worker_validation.fingerprint == old_fingerprint
        reviewer_fingerprint_current = existing.reviewer_validation.fingerprint == old_fingerprint
        existing.model = pk.model
        existing.base_url = pk.base_url
        existing.runtime = pk.runtime or existing.runtime
        existing.model_catalog_path = pk.model_catalog_path
        # conf 条目未写自定义名时保留旧值（存量回填/手动命名不因 sync 丢失）。
        existing.custom_name = pk.custom_name or existing.custom_name
        # settings.conf 里的 kind 一律是显式配置（探测值只存
        # auth_state.json 的 provider，set_keys_validated 不写回
        # conf）：显式配置直接按当前 effective URL 生效。conf 未写
        # kind 时保留 provider 上已探测的值，避免一次 sync 把探测
        # 结果抹掉；但 kind 是对特定 effective URL（条目 base_url
        # 或全局 default_url）的实测事实：URL 变了旧 kind 即失效——
        # 保留它会让 validate_provider 把非空旧 kind 当显式值跳过重
        # 探测，新 URL 被注入成旧 npm 包。provider_kind_url 记录
        # kind 生效时的 URL，据此比较即可同时覆盖省略 base_url、
        # 改 default_url 的条目。此时清空，等验证重新探测。
        # URL 未变也可能要清：provider_kind_source == "explicit"
        # 说明旧 kind 来自显式配置，conf 不再写它即配置被删除——
        # 不能当探测缓存保留（否则错误的人工纠偏删不掉，验证会把
        # 非空旧 kind 当已知协议跳过 probe）。只有来源为探测
        # （或历史未记录来源）且 URL 未变的 kind 才作为缓存继承。
        _apply_synced_provider_kind(existing, pk, kind_url)
        if (
            self._provider_fingerprint(existing) != old_fingerprint
            or not worker_fingerprint_current
        ):
            existing.worker_validation = ProviderValidation(
                capability=f"worker/{existing.runtime}",
            )
        if (
            self._provider_fingerprint(existing) != old_fingerprint
            or not reviewer_fingerprint_current
        ):
            existing.reviewer_validation = ProviderValidation(
                capability="anthropic_http",
            )
        if existing.status == KeyStatus.INVALID and existing.scope == "auth_error":
            existing.status = KeyStatus.UNUSED
            existing.exhausted_at = None
            existing.scope = None
        return existing

    def _reconcile_after_sync(self) -> None:
        """清过期重置、收敛 ACTIVE 唯一性并按需轮转激活条目。"""
        if self._active_index >= len(self._providers):
            self._active_index = 0
        # Clear stale exhaustion for all providers whose reset_at has passed
        now = datetime.now(tz=UTC)
        for p in self._providers:
            if p.reset_at and p.reset_at < now:
                if p.status == KeyStatus.EXHAUSTED:
                    p.status = KeyStatus.UNUSED
                p.reset_at = None
                p.scope = None
        # Ensure exactly one provider is ACTIVE
        for i, p in enumerate(self._providers):
            if p.status == KeyStatus.ACTIVE and i != self._active_index:
                p.status = KeyStatus.UNUSED

        if not self._providers:
            self._persist()
            return

        active = self._providers[self._active_index]
        if active.status in (KeyStatus.EXHAUSTED, KeyStatus.INVALID):
            # Active provider is exhausted/invalid — try to rotate to an available one
            found = False
            for i, p in enumerate(self._providers):
                if (
                    i != self._active_index
                    and p.provider_type == active.provider_type
                    and p.status == KeyStatus.UNUSED
                ):
                    self._set_active(i)
                    found = True
                    break
            if not found:
                # No available provider; leave the exhausted one as-is and persist
                self._persist()
        else:
            active.status = KeyStatus.ACTIVE
            self._persist()

    def _ensure_unique_custom_names(self) -> None:
        """加载期回填/收敛自定义名，保证池内全局唯一。

        显式名先到先得；缺失时取模型名，被占用则取第一个空闲的
        <模型名>-backup-<N>（N 从 2 递增），模型也缺失时以
        provider-<序号> 为基底。按池内顺序确定性分配，多次加载结果
        一致；结果随 _persist 写 auth_state.json，settings.conf 不回写，
        下次 sync 由同规则重现（显式名仍从条目带出）。
        """
        used: set[str] = set()
        for index, provider in enumerate(self._providers):
            requested = (provider.custom_name or "").strip()
            if requested and requested not in used:
                name = requested
            else:
                base = (provider.model or "").strip() or f"provider-{index + 1}"
                name = base if base not in used else _free_backup_name(base, used)
            used.add(name)
            provider.custom_name = name

    # --- Internal ----------------------------------------------------------

    def _handle_limit_detected(self, *, scope: str, reset_at: datetime | None) -> None:
        """Handle 5h or weekly limit — mark exhausted, rotate, or fallback."""
        logger.info(
            "AuthRotator: limit detected scope=%s reset=%s active=%d mode=%s",
            scope,
            reset_at,
            self._active_index,
            self._mode.value,
        )
        original_active_index = self._active_index
        self._mark_exhausted(scope=scope, reset_at=reset_at)
        if reset_at is not None:
            self._schedule_provider_reset(self._active_index, reset_at)
        provider = (
            self._providers[original_active_index]
            if (0 <= original_active_index < len(self._providers))
            else None
        )
        if scope == "5h":
            self._reset_at = (
                reset_at if provider and provider.status == KeyStatus.EXHAUSTED else None
            )
        else:
            self._reset_at = None

        if self._try_rotate_or_fallback() and self._active_index != original_active_index:
            self._reset_at = None

    def _try_rotate_or_fallback(self) -> bool:
        """Try rotate; returns True if key was rotated."""
        return self._try_rotate()

    def _direct_test_model(self, model: str, runtime: str | None = None) -> str:
        """Drop the opencode provider route prefix for direct API probes.

        provider/model（如 zhipuai-coding-plan/glm-5.2）的前缀只是给 opencode
        CLI 的路由标记，仅 opencode runtime 采用该约定；其他 runtime 的模型
        ID 可能合法含 /（如 OpenRouter 的 anthropic/claude-sonnet-4），
        必须原样直传，否则探测打到错误模型上、误标 provider exhausted。

        runtime 优先级：provider 持久化 runtime（模型格式归 provider 自己
        定，check_auth 按 active provider 取）> 显式传入（web 侧按用户/会话
        选择的运行时，test_key 用）> 启动时的全局 runtime——会话 runtime
        逐会话可选，与全局值无关。
        """
        if (runtime or self._runtime) == "opencode" and "/" in model:
            return model.split("/", 1)[1]
        return model

    def _set_active(self, index: int) -> None:
        if self._active_index < len(self._providers):
            old = self._providers[self._active_index]
            if old.status == KeyStatus.ACTIVE:
                old.status = KeyStatus.UNUSED
        self._active_index = index
        if 0 <= index < len(self._providers):
            self._providers[index].status = KeyStatus.ACTIVE
        self._persist()

    def _try_rotate(self) -> bool:
        """Try to rotate to next key. If Plan index 0, try API keys first."""
        return self.rotate_to_next_key()

    def _mark_exhausted(
        self,
        *,
        scope: str,
        reset_at: datetime | None = None,
    ) -> None:
        p = self._active_provider
        p.status = KeyStatus.EXHAUSTED if scope != "auth_error" else KeyStatus.INVALID
        p.exhausted_at = datetime.now(tz=UTC)
        p.reset_at = reset_at
        p.scope = scope
        self._persist()

    def _load_global_settings(self) -> GlobalSettings:
        from workflow_controller.core.auth_rotator.settings import GlobalSettings

        return GlobalSettings.load(self._config_dir / "settings.conf")

    def _schedule_provider_reset(self, provider_index: int, reset_at: datetime | None) -> None:
        """Schedule one provider's quota restoration after the reset buffer."""
        self._cancel_provider_reset(provider_index)
        if reset_at is None or not (0 <= provider_index < len(self._providers)):
            return
        delay_seconds = (reset_at - datetime.now(tz=UTC)).total_seconds() + _RESET_BUFFER_SECONDS
        if delay_seconds <= 0:
            self._restore_exhausted_provider(provider_index)
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._reset_tasks[provider_index] = loop.create_task(
            self._sleep_and_reset(provider_index, delay_seconds)
        )

    async def _sleep_and_reset(self, provider_index: int, delay_seconds: float) -> None:
        try:
            await asyncio.sleep(delay_seconds)
        except asyncio.CancelledError:
            return
        self._reset_tasks.pop(provider_index, None)
        self._restore_exhausted_provider(provider_index)

    def _cancel_reset_task(self) -> None:
        for task in self._reset_tasks.values():
            if not task.done():
                task.cancel()
        self._reset_tasks.clear()

    def _cancel_provider_reset(self, provider_index: int) -> None:
        task = self._reset_tasks.pop(provider_index, None)
        if task is not None and not task.done():
            task.cancel()

    def _restore_exhausted_provider(self, provider_index: int) -> None:
        """Restore one exhausted provider's quota state without touching INVALID."""
        if not (0 <= provider_index < len(self._providers)):
            return
        provider = self._providers[provider_index]
        if provider.status != KeyStatus.EXHAUSTED:
            return
        reset_at = provider.reset_at
        self._cancel_provider_reset(provider_index)
        provider.status = (
            KeyStatus.ACTIVE if provider_index == self._active_index else KeyStatus.UNUSED
        )
        provider.exhausted_at = None
        provider.reset_at = None
        provider.scope = None
        if self._reset_at is not None and self._reset_at == reset_at:
            self._reset_at = None
        self._persist()

    def _persist(self) -> None:
        snap = AuthStateSnapshot(
            mode=self._mode,
            reset_at=self._reset_at,
            active_provider_index=self._active_index,
            providers=self._providers,
        )
        try:
            self._state_store.save(snap)
        except OSError as exc:
            logger.warning("Failed to persist auth_state: %s", exc)

    def _provider_usable(
        self,
        provider: AuthProvider,
        runtime: str | None,
        capability: str,
        *,
        recorded_home: str | None = None,
    ) -> bool:
        if capability == "worker":
            effective_runtime = runtime or self._runtime
            if canonical_driver_id(provider.runtime or self._runtime) != canonical_driver_id(
                effective_runtime
            ):
                return False
            if (
                recorded_home
                and provider.provider_type == AuthProviderType.CHATGPT_SUBSCRIPTION
                and Path(recorded_home) != self._subscription_home
            ):
                # A resumed session passed activation against its recorded home.
                return True
        if provider.status not in (KeyStatus.UNUSED, KeyStatus.ACTIVE):
            return False
        if capability == "worker":
            return provider.worker_validation.status != ValidationStatus.INVALID
        return (
            provider.provider_type == AuthProviderType.API_KEY
            and provider.reviewer_validation.status != ValidationStatus.INVALID
        )

    def _replacement_provider(
        self,
        provider_index: int,
        provider_type: AuthProviderType,
        runtime: str | None,
        capability: str,
    ) -> int | None:
        """Scan for another usable provider of the same authentication type."""
        for idx, candidate in enumerate(self._providers):
            if idx == provider_index or candidate.provider_type != provider_type:
                continue
            if self._provider_usable(candidate, runtime, capability):
                return idx
        return None

    def _fire_loop_engine_hook(self) -> None:
        """轮换生效后触发 LoopEngine 回调（回调失败只记日志不阻断）。"""
        if self._loop_engine_hook is not None:
            try:
                self._loop_engine_hook()
            except Exception:
                logger.exception("LoopEngine hook failed")


def default_config_dir() -> Path:
    from platformdirs import user_config_dir

    return Path(user_config_dir("workflow-controller", appauthor=False))
