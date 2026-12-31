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

"""stable API 约定测试 — 内核应用路由面与 manifest 清单互锁，登记状态码逐条行为断言。"""

from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi.testclient import TestClient

import workflow_controller.api.http.routes as kernel_route_modules
from workflow_controller.api.auth_api import AuthAPI, ProviderInUseError, ProviderListChangedError
from workflow_controller.api.http.app import create_app
from workflow_controller.api.http.mounting import KERNEL_OPENAPI_TAGS
from workflow_controller.api.run_api import RunApiInvalidStateError, RunApiNotFoundError
from workflow_controller.api.session_api import WorkflowSessionOperationError

from .manifest import kernel_routes, routes_by_class

if TYPE_CHECKING:
    from fastapi import FastAPI

# 桩改写：对假 CoreAPI 的某个子面方法注入抛错行为
CoreApiMutation = Callable[[SimpleNamespace], None]


def _reject(sub_api: str, method: str, exc: Exception) -> CoreApiMutation:
    """构造桩改写：让 api.<sub_api>.<method> 抛出 exc。"""

    def mutate(api: SimpleNamespace) -> None:
        getattr(getattr(api, sub_api), method).side_effect = exc

    return mutate


def _seed_export_task(
    task_id: str,
    run_id: str,
    *,
    status: str,
    zip_path: str | None = None,
) -> CoreApiMutation:
    """改写：向导出注册表登记一个任务，供进度/下载/取消端点行为断言。"""
    from workflow_controller.api.http.routes import runs_routes as rr

    def mutate(api: SimpleNamespace) -> None:
        getattr(rr, "_EXPORT_TASKS")[task_id] = {
            "run_id": run_id,
            "status": status,
            "done": 0,
            "total": 0,
            "error": None,
            "result": None,
            "zip_path": zip_path,
            "cancel": False,
            "done_at": None,
        }

    return mutate


def _refuse_export(reason: str) -> CoreApiMutation:
    """改写：让 run.export_refusal_reason 返回非空拒绝原因（导出 409）。"""

    def mutate(api: SimpleNamespace) -> None:
        api.run.export_refusal_reason.return_value = reason

    return mutate


def _fake_core_api() -> SimpleNamespace:
    """覆盖断言触达的 CoreAPI 面：各方法默认成功，由用例改写为抛错。"""
    run_record = SimpleNamespace(status="running")
    run = SimpleNamespace(
        create=AsyncMock(
            return_value=SimpleNamespace(run_id="r1", status="created", format="", kind="container")
        ),
        get_run=AsyncMock(return_value=SimpleNamespace(run_id="r1")),
        state=AsyncMock(return_value={}),
        pause=AsyncMock(return_value=run_record),
        resume=AsyncMock(return_value=run_record),
        restart=AsyncMock(return_value=run_record),
        stop=AsyncMock(return_value=run_record),
        steer=AsyncMock(return_value=None),
        request_driver_op=AsyncMock(return_value={}),
        delete=AsyncMock(return_value=None),
        list_run_scopes=AsyncMock(return_value=[]),
        get_run_operation=AsyncMock(return_value={}),
        export_run=AsyncMock(return_value={}),
        export_refusal_reason=MagicMock(return_value=None),
        fetch_events=AsyncMock(return_value=([], "6", 50)),
        pause_session=AsyncMock(return_value=None),
        resume_session=AsyncMock(return_value=None),
        stop_session=AsyncMock(return_value=None),
        inject_session=AsyncMock(return_value=None),
        send_session=AsyncMock(return_value=False),
    )
    session = SimpleNamespace(
        start=AsyncMock(return_value={"session_id": "s1"}),
        stop=AsyncMock(return_value=None),
        pause=AsyncMock(return_value=None),
        play=AsyncMock(return_value=None),
        resume=AsyncMock(return_value=None),
        restart=AsyncMock(return_value=None),
        inject_prompt=AsyncMock(return_value=None),
        send_message=AsyncMock(return_value=False),
        delete=AsyncMock(return_value={"ok": True}),
        set_session_reviewer_mode=AsyncMock(return_value=None),
        set_session_reviewer_task_goal=AsyncMock(return_value="新目标"),
    )
    config = SimpleNamespace(
        update_config=MagicMock(return_value={}),
    )
    auth = SimpleNamespace(
        set_keys_validated=AsyncMock(return_value={}),
        validate_candidate=AsyncMock(return_value={}),
        save_provider=MagicMock(return_value={}),
        delete_provider=AsyncMock(return_value=True),
        set_global_settings=MagicMock(return_value={}),
    )
    return SimpleNamespace(run=run, session=session, config=config, auth=auth)


_HTTP_METHODS = frozenset({"get", "post", "put", "delete", "patch", "head", "options", "trace"})


def _openapi_surface(app: FastAPI) -> set[tuple[str, str]]:
    """内核应用正式路由面的 {(方法, 路径)}，按 OpenAPI 路径表枚举。

    FastAPI 0.141 起 include_router 把子 router 包成单个对象、不再逐条展开到
    app.router.routes；OpenAPI 路径表在各版本下形态一致。
    """
    surface: set[tuple[str, str]] = set()
    for path, operations in app.openapi()["paths"].items():
        if path.startswith("/api/v1"):
            surface.update((method.upper(), path) for method in operations.keys() & _HTTP_METHODS)
    return surface


def _operation_tags(operation) -> list[str]:
    """单个 OpenAPI 操作的标签表；非字典形态按无标签处理。"""
    return operation.get("tags", []) if isinstance(operation, dict) else []


def _kernel_app(api: SimpleNamespace) -> FastAPI:
    """生产装配的内核应用（CoreAPI 用桩；不进 lifespan）。"""
    app = create_app()
    app.state.api = api
    return app


def _run_action_rejections() -> dict[
    tuple[str, str, int], tuple[str, dict[str, Any] | None, CoreApiMutation | None]
]:
    """运行控制端点的拒绝应答：未知 Run 登记为 404，状态不允许登记为 409。"""
    cases: dict[
        tuple[str, str, int], tuple[str, dict[str, Any] | None, CoreApiMutation | None]
    ] = {}
    for action in ("pause", "resume", "stop"):
        for status, error in (
            (404, RunApiNotFoundError("r1")),
            (409, ValueError("invalid run state")),
        ):
            cases[("POST", f"/api/v1/runs/{{run_id}}/{action}", status)] = (
                f"/api/v1/runs/r1/{action}",
                None,
                _reject("run", action, error),
            )
    return cases


# (方法, 文档路径, 登记码) → (请求路径, 请求体, 桩改写)；与文档登记的码集互锁
_STATUS_CASES: dict[
    tuple[str, str, int], tuple[str, dict[str, Any] | None, CoreApiMutation | None]
] = {
    ("POST", "/api/v1/runs", 201): ("/api/v1/runs", {}, None),
    ("POST", "/api/v1/runs", 422): ("/api/v1/runs", {"format": "fake@1"}, None),
    ("POST", "/api/v1/runs/{run_id}/resume", 422): (
        "/api/v1/runs/r1/resume",
        {"payload": []},
        None,
    ),
    **_run_action_rejections(),
    ("GET", "/api/v1/runs/{run_id}", 404): (
        "/api/v1/runs/r0",
        None,
        _reject("run", "get_run", RunApiNotFoundError("r0")),
    ),
    ("GET", "/api/v1/runs/{run_id}/state", 404): (
        "/api/v1/runs/r0/state",
        None,
        _reject("run", "state", RunApiNotFoundError("r0")),
    ),
    # B6：作用域与操作查询
    ("GET", "/api/v1/runs/{run_id}/scopes", 404): (
        "/api/v1/runs/r0/scopes",
        None,
        _reject("run", "list_run_scopes", RunApiNotFoundError("r0")),
    ),
    ("GET", "/api/v1/runs/{run_id}/operations/{operation_id}", 404): (
        "/api/v1/runs/r0/operations/op-1",
        None,
        _reject("run", "get_run_operation", RunApiNotFoundError("r0")),
    ),
    ("GET", "/api/v1/runs/{run_id}/operations/{operation_id}", 409): (
        "/api/v1/runs/r1/operations/op-1",
        None,
        _reject("run", "get_run_operation", RunApiInvalidStateError("run r1 无可用驱动运行时")),
    ),
    ("GET", "/api/v1/runs/{run_id}/operations/{operation_id}", 503): (
        "/api/v1/runs/r1/operations/op-1",
        None,
        _reject("run", "get_run_operation", RuntimeError("driver down")),
    ),
    ("GET", "/api/v1/runs/{run_id}/events", 404): (
        "/api/v1/runs/r0/events",
        None,
        _reject("run", "fetch_events", RunApiNotFoundError("r0")),
    ),
    ("GET", "/api/v1/runs/{run_id}/events", 422): (
        # 422 由 core 的 ValueError 映射产生；cursor 在路由层不校验，不带该 query
        "/api/v1/runs/r1/events",
        None,
        _reject("run", "fetch_events", ValueError("cursor")),
    ),
    ("POST", "/api/v1/runs/{run_id}/driver/op", 404): (
        "/api/v1/runs/r0/driver/op",
        {"op": "go"},
        _reject("run", "request_driver_op", RunApiNotFoundError("r0")),
    ),
    ("POST", "/api/v1/runs/{run_id}/driver/op", 422): ("/api/v1/runs/r1/driver/op", {}, None),
    ("POST", "/api/v1/runs/{run_id}/driver/op", 503): (
        "/api/v1/runs/r1/driver/op",
        {"op": "go"},
        _reject("run", "request_driver_op", RuntimeError("driver down")),
    ),
    # restart：非终态重开 / 带状态导出进行中均为 409（同一登记码，与 pause/resume/stop 同走 _control）
    ("POST", "/api/v1/runs/{run_id}/restart", 409): (
        "/api/v1/runs/r1/restart",
        None,
        _reject("run", "restart", ValueError("run r1 非终态（running），无从 reopen")),
    ),
    # 带状态导出进行中：协调器抛 RunStateExportingError(ValueError)，DELETE 映射 409
    ("DELETE", "/api/v1/runs/{run_id}", 409): (
        "/api/v1/runs/r1",
        None,
        _reject("run", "delete", ValueError("带状态导出进行中，稍后再试：r1")),
    ),
    ("POST", "/api/v1/runs/{run_id}/export", 404): (
        "/api/v1/runs/r0/export",
        None,
        _reject("run", "get_run", RunApiNotFoundError("r0")),
    ),
    ("POST", "/api/v1/runs/{run_id}/export", 409): (
        "/api/v1/runs/r1/export",
        None,
        _refuse_export("隐式 run 不支持导出"),
    ),
    # B2：with_state 须为布尔值（运行中 + with_state 的同步 409 另有专项用例：
    # test_export_with_state_running_run_rejected_synchronously，同一登记码不重复入表）
    ("POST", "/api/v1/runs/{run_id}/export", 422): (
        "/api/v1/runs/r1/export",
        {"with_state": "yes"},
        None,
    ),
    ("GET", "/api/v1/runs/{run_id}/export/{task_id}", 404): (
        "/api/v1/runs/r1/export/missing",
        None,
        None,
    ),
    ("POST", "/api/v1/runs/{run_id}/export/{task_id}/cancel", 404): (
        "/api/v1/runs/r1/export/missing/cancel",
        None,
        None,
    ),
    ("GET", "/api/v1/runs/{run_id}/export/{task_id}/download", 404): (
        "/api/v1/runs/r1/export/missing/download",
        None,
        None,
    ),
    ("GET", "/api/v1/runs/{run_id}/export/{task_id}/download", 409): (
        "/api/v1/runs/r1/export/t1/download",
        None,
        _seed_export_task("t1", "r1", status="running"),
    ),
    ("GET", "/api/v1/runs/{run_id}/export/{task_id}/download", 410): (
        "/api/v1/runs/r1/export/t2/download",
        None,
        _seed_export_task("t2", "r1", status="done", zip_path="/nonexistent/bundle.zip"),
    ),
    ("POST", "/api/v1/sessions/start", 400): (
        "/api/v1/sessions/start",
        {"project_dir": "/p"},
        _reject("session", "start", ValueError("bad dir")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/stop", 409): (
        "/api/v1/sessions/s1/stop",
        None,
        _reject("session", "stop", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/pause", 409): (
        "/api/v1/sessions/s1/pause",
        None,
        _reject("session", "pause", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/play", 400): (
        "/api/v1/sessions/s1/play",
        None,
        _reject("session", "play", ValueError("hook trust required")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/play", 409): (
        "/api/v1/sessions/s1/play",
        None,
        _reject("session", "play", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/resume", 400): (
        "/api/v1/sessions/s1/resume",
        None,
        _reject("session", "resume", RuntimeError("not pausable")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/resume", 409): (
        "/api/v1/sessions/s1/resume",
        None,
        _reject("session", "resume", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("PUT", "/api/v1/sessions/{session_id}/reviewer-mode", 400): (
        "/api/v1/sessions/s1/reviewer-mode",
        {"mode": "x"},
        _reject("session", "set_session_reviewer_mode", ValueError("bad mode")),
    ),
    ("PUT", "/api/v1/sessions/{session_id}/reviewer-task-goal", 400): (
        "/api/v1/sessions/s1/reviewer-task-goal",
        {"task_goal": " "},
        _reject("session", "set_session_reviewer_task_goal", ValueError("blank goal")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/restart", 400): (
        "/api/v1/sessions/s1/restart",
        None,
        _reject("session", "restart", ValueError("cannot restart")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/restart", 409): (
        "/api/v1/sessions/s1/restart",
        None,
        _reject("session", "restart", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("DELETE", "/api/v1/sessions/{session_id}", 400): (
        "/api/v1/sessions/s1?clean_reconstruct=bogus",
        None,
        None,
    ),
    ("DELETE", "/api/v1/sessions/{session_id}", 500): (
        "/api/v1/sessions/s1",
        None,
        _reject("session", "delete", RuntimeError("cleanup failed")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/inject", 409): (
        "/api/v1/sessions/s1/inject",
        {"text": "hi"},
        _reject("session", "inject_prompt", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/send", 400): (
        "/api/v1/sessions/s1/send",
        {"text": "hi"},
        _reject("session", "send_message", ValueError("no session")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/send", 409): (
        "/api/v1/sessions/s1/send",
        {"text": "hi"},
        _reject("session", "send_message", WorkflowSessionOperationError("s1", "r9")),
    ),
    ("POST", "/api/v1/sessions/{session_id}/send", 422): (
        "/api/v1/sessions/s1/send",
        {"text": ""},
        None,
    ),
    ("PUT", "/api/v1/config", 400): (
        "/api/v1/config",
        {},
        _reject("config", "update_config", ValueError("bad value")),
    ),
    ("POST", "/api/v1/auth/keys", 400): (
        "/api/v1/auth/keys",
        {},
        _reject("auth", "set_keys_validated", ValueError("empty key")),
    ),
    ("POST", "/api/v1/auth/keys", 409): (
        "/api/v1/auth/keys",
        {},
        _reject("auth", "set_keys_validated", ProviderInUseError("provider in use")),
    ),
    ("DELETE", "/api/v1/auth/keys/{provider_index}", 404): (
        "/api/v1/auth/keys/0",
        None,
        lambda api: setattr(api.auth, "delete_provider", AsyncMock(return_value=False)),
    ),
    ("DELETE", "/api/v1/auth/keys/{provider_index}", 409): (
        "/api/v1/auth/keys/0",
        None,
        _reject("auth", "delete_provider", ProviderInUseError("provider in use")),
    ),
    ("POST", "/api/v1/auth/test-key", 400): (
        "/api/v1/auth/test-key",
        {},
        _reject("auth", "validate_candidate", ValueError("bad key")),
    ),
    ("POST", "/api/v1/auth/save-provider", 400): (
        "/api/v1/auth/save-provider",
        {"save_token": "expired"},
        _reject("auth", "save_provider", ValueError("invalid test token")),
    ),
    ("POST", "/api/v1/auth/save-provider", 409): (
        "/api/v1/auth/save-provider",
        {"save_token": "valid"},
        _reject("auth", "save_provider", ProviderListChangedError("provider list changed")),
    ),
    ("PUT", "/api/v1/auth/settings", 400): (
        "/api/v1/auth/settings",
        {"api_keys": []},
        _reject("auth", "set_global_settings", ValueError("invalid provider entries")),
    ),
    ("PUT", "/api/v1/auth/settings", 409): (
        "/api/v1/auth/settings",
        {"api_keys": []},
        _reject("auth", "set_global_settings", ProviderInUseError("provider in use")),
    ),
}

# 202 受理族：run 组控与成员控制，受理即返回；请求路径用具体 session_id，
# 占位符字面量会被路径参数原样绑定，不反映真实输入
_ACTION_INPUTS = (
    ("pause", "pause", None),
    ("resume", "resume", None),
    ("stop", "stop", None),
    ("restart", "restart", None),
    ("steer", "steer", {"message": "转向"}),
    ("sessions/{session_id}/pause", "sessions/s1/pause", None),
    ("sessions/{session_id}/resume", "sessions/s1/resume", None),
    ("sessions/{session_id}/stop", "sessions/s1/stop", None),
    ("sessions/{session_id}/inject", "sessions/s1/inject", {"prompt": "hi"}),
    ("sessions/{session_id}/send", "sessions/s1/send", {"prompt": "hi"}),
)
_STATUS_CASES.update(
    (
        ("POST", f"/api/v1/runs/{{run_id}}/{doc_tail}", 202),
        (f"/api/v1/runs/r1/{request_tail}", body, None),
    )
    for doc_tail, request_tail, body in _ACTION_INPUTS
)


def _without_auth_rotator(api: SimpleNamespace) -> None:
    """Use the real auth facade with an orchestrator that has no rotator."""
    api.auth = AuthAPI(SimpleNamespace(auth_rotator=None))


_AUTH_REQUESTS = (
    ("GET", "status", None),
    ("GET", "keys", None),
    ("POST", "keys", {"keys": []}),
    ("DELETE", "keys/{provider_index}", None),
    ("POST", "activate", {"index": 0}),
    ("POST", "test", None),
    ("POST", "keys/{provider_index}/test", None),
    ("POST", "test-key", {"key": "k", "runtime": "claude_sdk"}),
    ("POST", "save-provider", {"save_token": "token"}),
    ("GET", "settings", None),
    ("PUT", "settings", {}),
)
_STATUS_CASES.update(
    (
        (method, f"/api/v1/auth/{tail}", 503),
        (f"/api/v1/auth/{tail.format(provider_index=0)}", body, _without_auth_rotator),
    )
    for method, tail, body in _AUTH_REQUESTS
)


def test_kernel_route_surface_interlocks_with_manifest() -> None:
    """生产装配后的正式路由面必须与清单三分类并集完全一致，Swagger 分组与路由域表一致。"""
    app = _kernel_app(_fake_core_api())
    actual = _openapi_surface(app)
    documented = kernel_routes()
    undocumented = actual - documented
    missing = documented - actual
    assert not undocumented and not missing, (
        f"未登记端点={sorted(undocumented)}，缺失端点={sorted(missing)}"
    )
    schema = app.openapi()
    used_tags: set[str] = set()
    for path, operations in schema["paths"].items():
        if path.startswith("/api/v1"):
            for operation in operations.values():
                used_tags.update(_operation_tags(operation))
    assert used_tags == {entry["name"] for entry in KERNEL_OPENAPI_TAGS}
    assert [tag["name"] for tag in schema["tags"]] == [tag["name"] for tag in KERNEL_OPENAPI_TAGS]


def test_transcript_source_openapi_describes_both_http_200_bodies() -> None:
    """成功和业务失败各有明确的字段和布尔标记。"""
    schema = _kernel_app(_fake_core_api()).openapi()
    endpoint = schema["paths"]["/api/v1/sessions/{session_id}/transcript-source"]["get"]
    alternatives = endpoint["responses"]["200"]["content"]["application/json"]["schema"]["anyOf"]
    models = [
        schema["components"]["schemas"][item["$ref"].rsplit("/", 1)[-1]] for item in alternatives
    ]
    assert {model["properties"]["ok"]["const"]: set(model["required"]) for model in models} == {
        True: {"ok", "source", "sessionId", "filePath"},
        False: {"ok", "error"},
    }


def test_kernel_routes_stay_in_openapi_schema() -> None:
    """路由面互锁经 OpenAPI 枚举：路由退出 schema 会让未登记端点被漏检。"""
    routes_dir = Path(kernel_route_modules.__file__).parent
    hidden = [
        path.name
        for path in sorted(routes_dir.glob("*.py"))
        if re.search(r"include_in_schema\s*=\s*False", path.read_text(encoding="utf-8"))
    ]
    assert not hidden, f"内核路由不得设置 include_in_schema=False：{hidden}"


def test_status_cases_cover_documented_stable_codes() -> None:
    """stable 登记的每个状态码都有行为用例，用例也不得多出登记。"""
    documented = {
        (method, path, code)
        for (method, path), codes in routes_by_class()["stable"].items()
        for code in codes
    }
    missing = documented - set(_STATUS_CASES)
    extra = set(_STATUS_CASES) - documented
    assert not missing and not extra, f"缺用例={sorted(missing)}，多用例={sorted(extra)}"


def test_export_with_state_running_run_rejected_synchronously(monkeypatch) -> None:
    """B2：运行中 + with_state 的 409 在 POST 时同步返回（同一登记码的第二种触发条件）——不入队、不登记任务；
    暂停态同请求受理为 200 + task_id。"""
    from workflow_controller.api.http.routes import runs_routes as rr
    from workflow_controller.api.run_api import RunAPI
    from workflow_controller.core.run_export import export_state_refusal_reason
    from workflow_controller.core.runs import RunKind, RunStatus

    monkeypatch.setattr(rr, "_run_export_task", lambda *a, **k: None)
    monkeypatch.setattr(rr, "_start_exports_janitor_locked", lambda: None)
    api = _fake_core_api()
    api.run.export_refusal_reason = RunAPI.export_refusal_reason
    api.run.export_state_refusal_reason = export_state_refusal_reason  # 有私有仓的 run
    client = TestClient(_kernel_app(api))
    before = set(rr._EXPORT_TASKS)  # 注册表是模块级共享状态：只看本用例的差集
    try:
        api.run.get_run.return_value = SimpleNamespace(
            run_id="r1", kind=RunKind.WORKFLOW, status=RunStatus.RUNNING
        )
        resp = client.post("/api/v1/runs/r1/export", json={"with_state": True})
        assert resp.status_code == 409 and "running" in resp.json()["detail"]
        assert set(rr._EXPORT_TASKS) == before
        api.run.get_run.return_value = SimpleNamespace(
            run_id="r1", kind=RunKind.WORKFLOW, status=RunStatus.PAUSED
        )
        resp = client.post("/api/v1/runs/r1/export", json={"with_state": True})
        assert resp.status_code == 200 and resp.json()["task_id"] in set(rr._EXPORT_TASKS) - before
    finally:
        for task_id in set(rr._EXPORT_TASKS) - before:
            rr._EXPORT_TASKS.pop(task_id, None)


def test_export_with_state_without_workspace_tree_rejected_synchronously(monkeypatch) -> None:
    """B3：暂停态但没有私有仓（未开启工作区隔离）+ with_state 的 409 同样在 POST 时同步返回（同一登记码的
    第三种触发条件），detail 是指向 traceback.enabled 的固定文案；不入队、不登记任务。"""
    from workflow_controller.api.http.routes import runs_routes as rr
    from workflow_controller.api.run_api import RunAPI
    from workflow_controller.core.run_export import (
        STATE_EXPORT_NO_WORKSPACE_REASON,
        STATE_EXPORT_REFUSAL_TEXT,
    )
    from workflow_controller.core.runs import RunKind, RunStatus

    monkeypatch.setattr(rr, "_run_export_task", lambda *a, **k: None)
    monkeypatch.setattr(rr, "_start_exports_janitor_locked", lambda: None)
    api = _fake_core_api()
    api.run.export_refusal_reason = RunAPI.export_refusal_reason
    api.run.export_state_refusal_reason = lambda run: STATE_EXPORT_NO_WORKSPACE_REASON
    api.run.get_run.return_value = SimpleNamespace(
        run_id="r1", kind=RunKind.WORKFLOW, status=RunStatus.PAUSED
    )
    client = TestClient(_kernel_app(api))
    before = set(rr._EXPORT_TASKS)
    resp = client.post("/api/v1/runs/r1/export", json={"with_state": True})
    assert resp.status_code == 409
    assert resp.json()["detail"] == STATE_EXPORT_REFUSAL_TEXT[STATE_EXPORT_NO_WORKSPACE_REASON]
    assert set(rr._EXPORT_TASKS) == before


@pytest.mark.parametrize(
    ("method", "code", "request_path", "body", "mutate"),
    [(method, code, *case) for (method, _path, code), case in sorted(_STATUS_CASES.items())],
    ids=[f"{method}-{path}-{code}" for method, path, code in sorted(_STATUS_CASES)],
)
def test_documented_status_code_stays_pinned(
    method: str,
    code: int,
    request_path: str,
    body: dict[str, Any] | None,
    mutate: CoreApiMutation | None,
) -> None:
    """按登记状态码发真实请求：错误映射或受理码漂移即红。"""
    api = _fake_core_api()
    if mutate is not None:
        mutate(api)
    client = TestClient(_kernel_app(api))
    assert client.request(method, request_path, json=body).status_code == code
