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

"""Auth 领域路由 — key 状态、激活、验证与全局认证设置。"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, Literal

from fastapi import APIRouter, HTTPException, Request
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from workflow_controller.api.auth_api import (
    AuthRotatorUnavailableError,
    ProviderInUseError,
    ProviderListChangedError,
)
from workflow_controller.api.http.routes.common import get_core_api

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from starlette.responses import Response

logger = logging.getLogger(__name__)


class _AuthRoute(APIRoute):
    """Map an unavailable rotator consistently across authentication endpoints."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        """Wrap the FastAPI handler with the auth availability mapping."""
        handle = super().get_route_handler()

        async def handle_auth(request: Request) -> Response:
            """Convert the CoreAPI availability error into an HTTP response."""
            try:
                return await handle(request)
            except AuthRotatorUnavailableError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc

        return handle_auth


router = APIRouter(
    route_class=_AuthRoute, responses={503: {"description": "Auth rotator unavailable"}}
)


@router.get("/auth/status")
async def auth_status(request: Request) -> dict[str, Any]:
    return get_core_api(request).auth.key_status()


@router.get("/auth/keys")
async def auth_get_keys(request: Request) -> dict[str, Any]:
    return get_core_api(request).auth.keys_for_ui()


@router.post(
    "/auth/keys",
    responses={
        400: {"description": "Invalid provider entries"},
        409: {"description": "Provider is in use or settings changed"},
    },
)
async def auth_set_keys(body: dict[str, Any], request: Request) -> dict[str, Any]:
    try:
        return await get_core_api(request).auth.set_keys_validated(body.get("keys", []))
    except (ProviderInUseError, ProviderListChangedError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.delete("/auth/keys/{provider_index}")
async def auth_delete_key(provider_index: int, request: Request) -> dict[str, Any]:
    try:
        deleted = await get_core_api(request).auth.delete_provider(provider_index)
    except ProviderInUseError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    if not deleted:
        raise HTTPException(status_code=404, detail="provider not found or configuration changed")
    return {"ok": True}


@router.post("/auth/activate")
async def auth_activate(body: dict[str, Any], request: Request) -> dict[str, Any]:
    """按序号直接激活 provider。"""
    return get_core_api(request).auth.activate_provider(body.get("index", -1))


@router.post("/auth/test")
async def auth_test(request: Request) -> dict[str, Any]:
    """重跑当前 provider 的 worker/reviewer 校验。"""
    return await get_core_api(request).auth.test_active()


@router.post("/auth/keys/{provider_index}/test")
async def auth_test_provider(provider_index: int, request: Request) -> dict[str, Any]:
    """强制重测一行 Provider。"""
    try:
        return await get_core_api(request).auth.test_provider(provider_index)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


class AuthTestKeyRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "key": "your-provider-key",
                    "model": "claude-opus-5-5",
                    "base_url": "https://provider.example.com/anthropic",
                    "runtime": "claude_cli",
                },
                {
                    "type": "chatgpt_subscription",
                    "model": "gpt-5.3-codex",
                    "runtime": "codex_cli",
                },
            ]
        }
    )

    type: Literal["api_key", "chatgpt_subscription"] = Field(
        "api_key", description="供应商认证类型。"
    )
    key: str = Field("", description="供应商 API 密钥，仅 API 类型使用。")
    model: str = Field("", description="供应商模型 ID。")
    base_url: str = Field("", description="供应商 API 基础地址，Codex CLI API 类型必须显式填写。")
    runtime: str | None = Field(
        None, description="Worker 运行时，例如 claude_cli。探测时必须提供。"
    )
    model_catalog_path: str | None = Field(
        None, description="Codex CLI 自定义模型目录 JSON 的绝对路径。"
    )


class AuthTestCapability(BaseModel):
    capability: str = Field(examples=["worker/claude_cli"])
    status: Literal["untested", "valid", "invalid"]
    fingerprint: str
    checked_at: str | None = Field(json_schema_extra={"format": "date-time"})
    error: str
    thinking_mode: str
    thinking_modes: list[str]


class AuthTestKeyResponse(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "success": True,
                    "runtime": "claude_cli",
                    "worker": {
                        "capability": "worker/claude_cli",
                        "status": "valid",
                        "fingerprint": "example-fingerprint",
                        "checked_at": "2026-11-18T01:00:00Z",
                        "error": "",
                        "thinking_mode": "",
                        "thinking_modes": [],
                    },
                    "reviewer": {
                        "capability": "reviewer",
                        "status": "invalid",
                        "fingerprint": "example-fingerprint",
                        "checked_at": "2026-11-18T01:00:00Z",
                        "error": "Reviewer probe failed",
                        "thinking_mode": "",
                        "thinking_modes": [],
                    },
                    "error": "",
                }
            ]
        }
    )

    success: bool | None = Field(None, description="Worker 或 Reviewer 任一通过即为 true。")
    runtime: str | None = Field(None, description="实际用于 Worker 探测的运行时。")
    worker: AuthTestCapability | None = Field(None, description="Worker 探测结果。")
    reviewer: AuthTestCapability | None = Field(None, description="Reviewer 探测结果。")
    error: str = Field("", description="Worker 错误或探测无法执行的原因。")
    fingerprint: str | None = None
    provider_kind: str | None = None
    catalog_status: (
        Literal["builtin", "preset", "custom_required", "custom_invalid", "custom"] | None
    ) = None
    model_catalog_name: str | None = None
    model_catalog_path: str | None = None
    save_token: str | None = Field(None, description="单条保存使用的一次性测试凭证。")


@router.post(
    "/auth/test-key",
    response_model_exclude_unset=True,
    response_description="供应商测试结果",
    responses={
        400: {"description": "测试失败"},
    },
)
async def auth_test_key(body: AuthTestKeyRequest, request: Request) -> AuthTestKeyResponse:
    """试测 provider 认证与模型配置，不写入 provider 列表。"""
    try:
        result = await get_core_api(request).auth.validate_candidate(
            body.key.strip(),
            body.model.strip(),
            body.base_url.strip(),
            (body.runtime or "").strip() or None,
            model_catalog_path=(body.model_catalog_path or "").strip(),
            provider_type=body.type,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    try:
        return AuthTestKeyResponse.model_validate(result)
    except ValidationError as exc:
        logger.exception("auth test-key response contract validation failed")
        raise HTTPException(
            status_code=500,
            detail="供应商试测结果与响应结构不匹配，请查看服务端日志。",
        ) from exc


class AuthSaveProviderRequest(BaseModel):
    """Carry the opaque test token and an optional provider display name."""

    model_config = ConfigDict(extra="forbid")
    save_token: str = Field("", max_length=128)
    custom_name: str = Field("", max_length=128)


@router.post(
    "/auth/save-provider",
    responses={
        400: {"description": "Invalid test token or provider entry"},
        409: {"description": "Provider list changed"},
    },
)
async def auth_save_provider(body: AuthSaveProviderRequest, request: Request) -> dict[str, Any]:
    """Append the tested provider using its one-time token."""
    try:
        return get_core_api(request).auth.save_provider(body.save_token, body.custom_name)
    except ProviderListChangedError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.get("/auth/settings")
async def auth_get_settings(request: Request) -> dict[str, Any]:
    return get_core_api(request).auth.global_settings()


@router.put(
    "/auth/settings",
    responses={
        400: {"description": "Invalid provider entries"},
        409: {"description": "Provider is in use"},
    },
)
async def auth_set_settings(body: dict[str, Any], request: Request) -> dict[str, Any]:
    try:
        return get_core_api(request).auth.set_global_settings(body)
    except ProviderInUseError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
