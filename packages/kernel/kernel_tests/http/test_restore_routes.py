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

"""恢复端点路由面（B4）：回环检查、body 校验、错误码映射，以及真归档经真协调器恢复的 201 回执；
并发恢复在协调器里全局互斥（同归档串行落 409、不同归档都成功）。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from workflow_controller.api.http.app import create_app
from workflow_controller.api.http.routes.runs_routes import restore_run
from workflow_controller.api.run_api import (
    RunApiRestoreConflictError,
    RunApiRestoreIncompatibleError,
)
from workflow_controller.core.run_restore import (
    JOURNAL_NAME,
    W_ENVIRONMENT_UNVERIFIED,
    RestoreResult,
    RestoreWorkdirError,
)
from workflow_controller.core.run_state_export import STATE_ARCHIVE_NAME

from ..unit.run_plane.test_run_restore import _exporter, _Layout
from .test_run_api_contract import Harness

_LOOPBACK = ("127.0.0.1", 50000)
# 201 回执的字段集（结构快照，防字段意外增删）
_RECEIPT_KEYS = frozenset({"run_id", "parent_run_id", "work_dir", "warnings", "status"})


def _client(api: Any, *, host: str = _LOOPBACK[0]) -> AsyncClient:
    """生产装配的内核应用（CoreAPI 用桩）+ 指定来源地址的客户端；不进 lifespan。"""
    app = create_app()
    app.state.api = api
    return AsyncClient(
        transport=ASGITransport(app=app, client=(host, _LOOPBACK[1])), base_url="http://t"
    )


def _stub_api(error: Exception | None = None) -> SimpleNamespace:
    """run.restore_run 的替身：默认回执，error 给定时抛出。"""
    restore = AsyncMock(
        return_value={
            "run_id": "r2",
            "parent_run_id": "r1",
            "work_dir": "/w",
            "warnings": [],
            "status": "paused",
        },
        side_effect=error,
    )
    return SimpleNamespace(run=SimpleNamespace(restore_run=restore))


async def _archive(tmp_path: Path) -> tuple[str, Path]:
    """A 侧合成 run（真实私有仓）经真实导出器产出的运行包目录；返回 (原 run_id, 包目录)。"""
    layout = _Layout(tmp_path / "a")
    run_id = await layout.seed()
    package = tmp_path / "pkg"
    await _exporter(layout).export(run_id, dest=package / STATE_ARCHIVE_NAME)
    return run_id, package


@pytest.mark.parametrize("host", ["10.0.0.9", "localhost", "testclient"])
async def test_restore_rejects_non_loopback_client(host: str) -> None:
    """403：来源地址不是回环——外网地址、主机名（localhost 也不认）与解析不了的值一律拒绝（fail-closed），
    client 缺失同样 403；都不触恢复服务。"""
    api = _stub_api()
    resp = await _client(api, host=host).post("/api/v1/runs/restore", json={"source": "/pkg"})
    assert resp.status_code == 403 and resp.json() == {"detail": "恢复端点只接受本机回环请求"}
    request = SimpleNamespace(client=None, app=SimpleNamespace(state=SimpleNamespace(api=api)))
    with pytest.raises(HTTPException) as ei:
        await restore_run(request)
    assert ei.value.status_code == 403
    api.run.restore_run.assert_not_awaited()


@pytest.mark.parametrize("host", ["127.0.0.1", "127.0.0.2", "::1", "::ffff:127.0.0.1"])
async def test_restore_accepts_loopback_client(host: str) -> None:
    """回环地址放行：127.0.0.0/8、::1 与 IPv4-mapped 形态（daemon 绑双栈 :: 时本机连接的来源）。"""
    api = _stub_api()
    resp = await _client(api, host=host).post("/api/v1/runs/restore", json={"source": "/pkg"})
    assert resp.status_code == 201 and resp.json() == api.run.restore_run.return_value


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"source": " "},
        {"source": 42},
        {"source": "relative/pkg"},
        {"source": "/pkg", "work_dir": "/w"},
        {"source": "/pkg", "work_dir": {"path": " "}},
        {"source": "/pkg", "work_dir": {"path": 1}},
        {"source": "/pkg", "work_dir": {"reset": "yes"}},
        {"source": "/pkg", "work_dir": {"path": "/w", "reset": 1}},
    ],
    ids=[
        "no-source",
        "blank-source",
        "source-type",
        "relative-source",
        "work_dir-type",
        "blank-path",
        "path-type",
        "reset-type",
        "reset-int",
    ],
)
async def test_restore_body_validation(body: dict[str, Any]) -> None:
    """422：source 须为非空绝对路径字符串，work_dir 须为对象（path 字符串、reset 布尔）；校验不过不触服务。"""
    api = _stub_api()
    resp = await _client(api).post("/api/v1/runs/restore", json=body)
    assert resp.status_code == 422 and isinstance(resp.json()["detail"], str)
    api.run.restore_run.assert_not_awaited()


async def test_restore_forwards_body_and_maps_service_errors() -> None:
    """合法 body 原样转交（work_dir 缺省不带、reset 缺省 False）；服务层错误映射：不兼容 422、冲突 409。"""
    api = _stub_api()
    resp = await _client(api).post(
        "/api/v1/runs/restore", json={"source": "/pkg", "work_dir": {"path": "/w", "reset": True}}
    )
    assert resp.status_code == 201 and set(resp.json()) == _RECEIPT_KEYS
    api.run.restore_run.assert_awaited_once_with(Path("/pkg"), work_dir="/w", reset=True)
    resp = await _client(api).post("/api/v1/runs/restore", json={"source": "/pkg"})
    assert resp.status_code == 201
    assert api.run.restore_run.await_args.kwargs == {"work_dir": None, "reset": False}

    for error, status in (
        (RunApiRestoreIncompatibleError("找不到 state.tar.gz"), 422),
        (ValueError("work_dir 不得位于 run 数据根内"), 422),
        (RunApiRestoreConflictError("成员会话 s1 已存在于本库"), 409),
    ):
        resp = await _client(_stub_api(error)).post("/api/v1/runs/restore", json={"source": "/pkg"})
        assert resp.status_code == status and resp.json() == {"detail": str(error)}


async def test_restore_creates_paused_run_from_real_archive(tmp_path: Path) -> None:
    """201：真归档经真协调器五步恢复为暂停态的新 run；回执附 status，labels 记父 run 且经 GET /runs/{id} 原样可见，
    用户提示落在新目录。"""
    run_id, package = await _archive(tmp_path)
    h = Harness(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    try:
        resp = await h.client.post(
            "/api/v1/runs/restore", json={"source": str(package), "work_dir": {"path": str(work)}}
        )
        assert resp.status_code == 201, resp.text
        body = resp.json()
        assert set(body) == _RECEIPT_KEYS
        assert (body["parent_run_id"], body["status"], body["warnings"]) == (
            run_id,
            "paused",
            ["environment_unverified"],
        )
        assert body["work_dir"] == str(work.resolve()) and body["run_id"] != run_id
        run = await h.store.get(body["run_id"])
        assert run.status == "paused" and run.labels["parent_run_id"] == run_id
        shown = await h.client.get(f"/api/v1/runs/{body['run_id']}")
        assert shown.status_code == 200 and shown.json()["run"]["labels"] == run.labels
        assert (
            work / ".workflow" / body["run_id"] / "user_prompt.md"
        ).read_text() == "do the thing\n"
    finally:
        await h.coord.shutdown()


async def test_restore_refuses_incompatible_or_conflicting(tmp_path: Path) -> None:
    """422：目录里没有 state.tar.gz、归档被篡改一字节；409：同一归档二次恢复（成员会话已在库）、脏工作目录；
    拒绝后新 run 不在库、脏目录不残留私有仓。"""
    run_id, package = await _archive(tmp_path)
    h = Harness(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    try:
        empty = tmp_path / "empty"
        empty.mkdir()
        resp = await h.client.post("/api/v1/runs/restore", json={"source": str(empty)})
        assert resp.status_code == 422 and "state.tar.gz" in resp.json()["detail"]

        tampered = tmp_path / "tampered"
        tampered.mkdir()
        data = bytearray((package / STATE_ARCHIVE_NAME).read_bytes())
        data[len(data) // 2] ^= 0xFF
        (tampered / STATE_ARCHIVE_NAME).write_bytes(data)
        resp = await h.client.post(
            "/api/v1/runs/restore", json={"source": str(tampered), "work_dir": {"path": str(work)}}
        )
        assert resp.status_code == 422
        assert await h.store.list_runs(include_implicit=True) == []
        assert not work.exists()

        work.mkdir(parents=True)
        (work / "README.md").write_text("edited\n")
        resp = await h.client.post(
            "/api/v1/runs/restore", json={"source": str(package), "work_dir": {"path": str(work)}}
        )
        assert resp.status_code == 409 and "未提交改动" in resp.json()["detail"]
        assert not (work / ".workflow-controller").exists()

        resp = await h.client.post(
            "/api/v1/runs/restore",
            json={"source": str(package), "work_dir": {"path": str(work), "reset": True}},
        )
        assert resp.status_code == 201 and resp.json()["parent_run_id"] == run_id
        resp = await h.client.post(
            "/api/v1/runs/restore",
            json={"source": str(package), "work_dir": {"path": str(tmp_path / "b" / "wd2")}},
        )
        assert resp.status_code == 409 and "成员会话" in resp.json()["detail"]
        assert len(await h.store.list_runs(include_implicit=True)) == 1
    finally:
        await h.coord.shutdown()


async def test_restore_reports_unrecoverable_driver_as_incompatible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """步 5 的驱动重建失败（协调器 recover_run 抛 RuntimeError，例如本机没有该格式的驱动工厂）→
    422 {"detail"}，不是纯文本 500；回滚后新 run 不在库、run 根与树目录已清，journal 留下死尝试。"""
    _, package = await _archive(tmp_path)
    h = Harness(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    monkeypatch.setattr(
        h.coord, "recover_run", AsyncMock(side_effect=RuntimeError("格式 fake@1 没有驱动工厂"))
    )
    try:
        resp = await h.client.post(
            "/api/v1/runs/restore", json={"source": str(package), "work_dir": {"path": str(work)}}
        )
        assert resp.status_code == 422, resp.text
        assert resp.json()["detail"].startswith("驱动无法重建：格式 fake@1 没有驱动工厂")
        assert await h.store.list_runs(include_implicit=True) == []
        assert not (work / ".workflow-controller").exists()
        attempts = _journal(h)
        assert len(attempts) == 1 and not Path(attempts[0]["run_root"]).exists()
    finally:
        await h.coord.shutdown()


def _journal(h: Harness) -> list[dict[str, Any]]:
    """runs 根的恢复 journal（每行一次尝试）。"""
    path = h.coord.runs_data_root() / JOURNAL_NAME
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


# ── 并发恢复：协调器全局互斥 ──────────────────────────────────────────


async def test_concurrent_restores_of_same_archive_to_same_dir_are_serialized(
    tmp_path: Path,
) -> None:
    """同一归档并发恢复到同一目录：协调器全局互斥让两个请求串行——恰一个成功，另一个等第一个完成后
    落到既有的占用检查（工作目录已被活动 run 占用 → 409），不是两个请求同时通过检查、交错检出
    根目录与重写 status.json 后的底层冲突；runs 根、树目录、提示目录只有成功那个的残留，journal
    只有一条且是活的（不串行时两个请求都在导入前各记一条）。"""
    _, package = await _archive(tmp_path)
    h = Harness(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    try:
        outcomes = await asyncio.gather(
            h.coord.restore_run(package, work_dir=str(work)),
            h.coord.restore_run(package, work_dir=str(work)),
            return_exceptions=True,
        )
        [done] = [o for o in outcomes if isinstance(o, RestoreResult)]
        [refused] = [o for o in outcomes if o is not done]
        assert isinstance(refused, RestoreWorkdirError) and "占用" in str(refused), refused
        assert done.warnings == (W_ENVIRONMENT_UNVERIFIED,)
        assert [r.run_id for r in await h.store.list_runs(include_implicit=True)] == [done.run_id]
        runs_root = h.coord.runs_data_root()
        assert [p.name for p in runs_root.iterdir() if not p.name.startswith(".")] == [done.run_id]
        assert [p.name for p in (work / ".workflow-controller" / "scopes").iterdir()] == [
            done.run_id
        ]
        assert sorted(p.name for p in (work / ".workflow").iterdir()) == [
            done.run_id,
            "status.json",
        ]
        assert [e["new_run_id"] for e in _journal(h)] == [done.run_id]
    finally:
        await h.coord.shutdown()


async def test_concurrent_restores_of_different_archives_both_succeed(tmp_path: Path) -> None:
    """两份不同归档（成员会话 id 不同）并发恢复到不同目录：串行执行互不破坏，都成功、都落暂停态，
    journal 两条都是活的。"""
    packages = []
    for name, session_id in (("a1", "s1"), ("a2", "s2")):
        layout = _Layout(tmp_path / name, session_id=session_id)
        run_id = await layout.seed()
        package = tmp_path / f"pkg-{name}"
        await _exporter(layout).export(run_id, dest=package / STATE_ARCHIVE_NAME)
        packages.append(package)
    h = Harness(tmp_path / "b")
    try:
        results = await asyncio.gather(
            *(
                h.coord.restore_run(package, work_dir=str(tmp_path / "b" / f"wd-{i}"))
                for i, package in enumerate(packages)
            )
        )
        assert len({r.run_id for r in results}) == 2
        runs = {r.run_id: r for r in await h.store.list_runs(include_implicit=True)}
        assert all(runs[r.run_id].status == "paused" for r in results)
        assert sorted(e["new_run_id"] for e in _journal(h)) == sorted(r.run_id for r in results)
    finally:
        await h.coord.shutdown()


async def test_concurrent_restore_requests_get_201_and_designed_409(tmp_path: Path) -> None:
    """路由级：同一归档并发 POST 两次（不同目录）→ 一个 201 一个 409，detail 是设计文案「成员会话…
    已存在于本库」，不是 500 或底层冲突；被拒的落点目录不出现任何东西，journal 只有 201 那条。"""
    _, package = await _archive(tmp_path)
    h = Harness(tmp_path / "b")
    work_dirs = [tmp_path / "b" / name for name in ("wd1", "wd2")]
    try:
        responses = await asyncio.gather(
            *(
                h.client.post(
                    "/api/v1/runs/restore",
                    json={"source": str(package), "work_dir": {"path": str(work)}},
                )
                for work in work_dirs
            )
        )
        assert sorted(r.status_code for r in responses) == [201, 409], [r.text for r in responses]
        [ok] = [r for r in responses if r.status_code == 201]
        [refused] = [r for r in responses if r.status_code == 409]
        detail = refused.json()["detail"]
        assert "成员会话" in detail and "已存在于本库" in detail, detail
        [refused_dir] = [w for w in work_dirs if w.resolve() != Path(ok.json()["work_dir"])]
        assert not refused_dir.exists()
        assert len(await h.store.list_runs(include_implicit=True)) == 1
        assert [e["new_run_id"] for e in _journal(h)] == [ok.json()["run_id"]]
    finally:
        await h.coord.shutdown()
