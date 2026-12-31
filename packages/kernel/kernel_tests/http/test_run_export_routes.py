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

"""run 导出路由面：错误码映射、后台任务登记与进度/取消/下载约定；with_state 的同步 409 与入参校验。"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
from fastapi import HTTPException

from workflow_controller.api.http.routes import runs_routes as rr
from workflow_controller.api.http.routes.runs_routes import (
    export_cancel,
    export_download,
    export_progress,
    export_run,
)
from workflow_controller.api.run_api import RunAPI, RunApiNotFoundError
from workflow_controller.core.run_export import (
    STATE_EXPORT_NO_WORKSPACE_REASON,
    STATE_EXPORT_REFUSAL_TEXT,
    export_state_refusal_reason,
)
from workflow_controller.core.runs import RunKind, RunStatus

if TYPE_CHECKING:
    from pathlib import Path


def _export_task_row(
    run_id: str, *, status: str, total: int, zip_path: str | None = None, result: Any = None
) -> dict[str, Any]:
    """异步导出任务注册表的最小行；total/zip_path/result 表差异。"""
    return {
        "run_id": run_id,
        "status": status,
        "done": 1,
        "total": total,
        "error": None,
        "result": result,
        "zip_path": zip_path,
        "cancel": False,
        "done_at": None,
    }


def _make_export_zip(tmp_path: Path) -> tuple[Path, Path]:
    """export 目录下铺 zip 与同目录 keep 文件；返回 (zip, keep)。"""
    export_root = tmp_path / "export"
    zip_path = export_root / "r1-bundle.zip"
    zip_path.parent.mkdir(parents=True)
    zip_path.write_bytes(b"PK")
    keep = zip_path.parent / "keep.txt"
    keep.write_text("keep", encoding="utf-8")
    return zip_path, keep


async def test_export_endpoint_rejection_mapping() -> None:
    """路由面：404 不在账 / 409 形态拒绝（复用 core 拒绝策略而非字符串比对）。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    def _invoke(fake_api, body: dict[str, Any] | None = None):
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(api=fake_api)),
            body=AsyncMock(return_value=json.dumps(body).encode() if body is not None else b""),
        )
        return export_run(request, "r1")

    missing_api = SimpleNamespace(
        run=SimpleNamespace(
            get_run=AsyncMock(side_effect=RunApiNotFoundError("r1")),
        ),
    )
    with pytest.raises(HTTPException) as ei:
        await _invoke(missing_api)
    assert ei.value.status_code == 404

    for kind, status in (
        (RunKind.IMPLICIT, RunStatus.COMPLETED),
        (RunKind.WORKFLOW, RunStatus.PENDING),
    ):
        refused_api = SimpleNamespace(
            run=SimpleNamespace(
                get_run=AsyncMock(return_value=SimpleNamespace(kind=kind, status=status)),
                export_refusal_reason=RunAPI.export_refusal_reason,
            )
        )
        with pytest.raises(HTTPException) as ei:
            await _invoke(refused_api)
        assert ei.value.status_code == 409


async def test_export_endpoint_starts_background_task(monkeypatch) -> None:
    """路由面：合法 run 返回 task_id 并登记异步任务（不触真实导出线程）。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    monkeypatch.setattr(rr, "_run_export_task", lambda *a, **k: None)
    monkeypatch.setattr(rr, "_start_exports_janitor_locked", lambda: None)
    ok_api = SimpleNamespace(
        run=SimpleNamespace(
            get_run=AsyncMock(
                return_value=SimpleNamespace(
                    kind=RunKind.WORKFLOW,
                    status=RunStatus.COMPLETED,
                )
            ),
            export_refusal_reason=RunAPI.export_refusal_reason,
        )
    )
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=ok_api)),
        body=AsyncMock(return_value=b""),
    )
    try:
        resp = await export_run(request, "r1")
        assert "task_id" in resp
        assert getattr(rr, "_EXPORT_TASKS")[resp["task_id"]]["run_id"] == "r1"
        assert getattr(rr, "_EXPORT_TASKS")[resp["task_id"]]["status"] == "running"
    finally:
        getattr(rr, "_EXPORT_TASKS").clear()


async def test_export_with_state_running_run_rejected_synchronously(monkeypatch) -> None:
    """B2：运行中 + with_state → 同步 409（不入队、不登记任务）；暂停态同请求受理，后台任务只收
    with_state——已删除的 ``skills`` 字段按未知字段忽略：不 422、不传下去。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    started: list[dict[str, Any]] = []
    monkeypatch.setattr(
        rr, "_run_export_task", lambda *a, **k: started.append({"args": a, "kwargs": k})
    )
    monkeypatch.setattr(rr, "_start_exports_janitor_locked", lambda: None)

    def _invoke(status: RunStatus, body: dict[str, Any]) -> Any:
        api = SimpleNamespace(
            run=SimpleNamespace(
                get_run=AsyncMock(
                    return_value=SimpleNamespace(kind=RunKind.WORKFLOW, status=status)
                ),
                export_refusal_reason=RunAPI.export_refusal_reason,
                export_state_refusal_reason=export_state_refusal_reason,  # 有私有仓的 run
            )
        )
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(api=api)),
            body=AsyncMock(return_value=json.dumps(body).encode()),
        )
        return export_run(request, "r1")

    before = set(getattr(rr, "_EXPORT_TASKS"))  # 注册表是模块级共享状态：只看本用例的差集
    with pytest.raises(HTTPException) as ei:
        await _invoke(RunStatus.RUNNING, {"with_state": True})
    assert ei.value.status_code == 409
    assert ei.value.detail == STATE_EXPORT_REFUSAL_TEXT["running"]
    assert set(getattr(rr, "_EXPORT_TASKS")) == before  # 不入队、不登记任务
    assert started == []

    resp = await _invoke(RunStatus.PAUSED, {"with_state": True, "skills": True})
    assert "task_id" in resp
    assert set(getattr(rr, "_EXPORT_TASKS")) - before == {resp["task_id"]}
    assert getattr(rr, "_EXPORT_TASKS")[resp["task_id"]]["run_id"] == "r1"
    getattr(rr, "_EXPORT_TASKS").pop(resp["task_id"], None)
    task_id = resp["task_id"]
    assert started[0]["args"][0] == task_id and started[0]["args"][1] == "r1"
    assert started[0]["kwargs"] == {"with_state": True}


async def test_export_with_state_without_workspace_tree_rejected_synchronously(monkeypatch) -> None:
    """B3：暂停态但 run 没有私有仓（未开启工作区隔离）+ with_state → POST 时同步 409（同一登记码的
    第三种触发条件，文案指向 traceback.enabled），不入队、不登记任务；不带 with_state 照常受理。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    started: list[dict[str, Any]] = []
    monkeypatch.setattr(
        rr, "_run_export_task", lambda *a, **k: started.append({"args": a, "kwargs": k})
    )
    monkeypatch.setattr(rr, "_start_exports_janitor_locked", lambda: None)

    def _invoke(body: dict[str, Any]) -> Any:
        api = SimpleNamespace(
            run=SimpleNamespace(
                get_run=AsyncMock(
                    return_value=SimpleNamespace(kind=RunKind.WORKFLOW, status=RunStatus.PAUSED)
                ),
                export_refusal_reason=RunAPI.export_refusal_reason,
                export_state_refusal_reason=lambda run: STATE_EXPORT_NO_WORKSPACE_REASON,
            )
        )
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(api=api)),
            body=AsyncMock(return_value=json.dumps(body).encode()),
        )
        return export_run(request, "r1")

    before = set(getattr(rr, "_EXPORT_TASKS"))
    with pytest.raises(HTTPException) as ei:
        await _invoke({"with_state": True})
    assert ei.value.status_code == 409
    assert ei.value.detail == STATE_EXPORT_REFUSAL_TEXT[STATE_EXPORT_NO_WORKSPACE_REASON]
    assert "工作区隔离" in ei.value.detail and "traceback.enabled" in ei.value.detail
    assert set(getattr(rr, "_EXPORT_TASKS")) == before  # 不入队、不登记任务
    assert started == []

    resp = await _invoke({})  # 时点快照不要求私有仓
    assert "task_id" in resp
    getattr(rr, "_EXPORT_TASKS").pop(resp["task_id"], None)


@pytest.mark.parametrize(
    "body",
    [
        {"with_state": "yes"},
        {"with_state": 1},
    ],
)
async def test_export_with_state_body_must_be_boolean(body: dict[str, Any]) -> None:
    """B2：with_state 须为布尔值，否则 422（与 send 的 allow_resume 同约定）。"""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    api = SimpleNamespace(
        run=SimpleNamespace(
            get_run=AsyncMock(
                return_value=SimpleNamespace(kind=RunKind.WORKFLOW, status=RunStatus.COMPLETED)
            ),
            export_refusal_reason=RunAPI.export_refusal_reason,
        )
    )
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=api)),
        body=AsyncMock(return_value=json.dumps(body).encode()),
    )
    with pytest.raises(HTTPException) as ei:
        await export_run(request, "r1")
    assert ei.value.status_code == 422


async def test_export_progress_cancel_download_contract(tmp_path, monkeypatch) -> None:
    """异步导出子端点：404 未登记 / 409 未就绪 / 下载头与注册表回收 / 取消不误删目录。"""
    from fastapi.responses import FileResponse

    with pytest.raises(HTTPException) as ei:
        await export_progress("r1", "missing")
    assert ei.value.status_code == 404
    with pytest.raises(HTTPException) as ei:
        await export_cancel("r1", "missing")
    assert ei.value.status_code == 404
    with pytest.raises(HTTPException) as ei:
        await export_download("r1", "missing")
    assert ei.value.status_code == 404

    getattr(rr, "_EXPORT_TASKS")["t1"] = _export_task_row("r1", status="running", total=3)
    try:
        with pytest.raises(HTTPException) as ei:
            await export_download("r1", "t1")
        assert ei.value.status_code == 409

        zip_path, keep = _make_export_zip(tmp_path)

        getattr(rr, "_EXPORT_TASKS")["t1"]["status"] = "done"
        getattr(rr, "_EXPORT_TASKS")["t1"]["zip_path"] = str(zip_path)
        getattr(rr, "_EXPORT_TASKS")["t1"]["result"] = {"members": 7, "relations": 3, "sessions": 2}

        resp = await export_download("r1", "t1")
        assert isinstance(resp, FileResponse)
        assert resp.headers["X-Export-Members"] == "7"
        assert resp.headers["X-Export-Relations"] == "3"
        assert resp.headers["X-Export-Sessions"] == "2"
        assert resp.headers["X-Export-Complete"] == "false"
        assert "t1" not in getattr(rr, "_EXPORT_TASKS")  # 下载即回收注册表项
        # 单测不发送响应、BackgroundTask 不执行，生产路径下载后会删 zip；
        # 这里只断言不误删整个 export 目录（keep 仍保留）
        assert zip_path.is_file() and keep.is_file()

        # 取消已产出任务：只删 zip 文件，不动同目录其他文件
        getattr(rr, "_EXPORT_TASKS")["t2"] = _export_task_row(
            "r1", status="done", total=1, zip_path=str(zip_path)
        )
        await export_cancel("r1", "t2")
        assert not zip_path.is_file()
        assert keep.is_file()
    finally:
        getattr(rr, "_EXPORT_TASKS").clear()
