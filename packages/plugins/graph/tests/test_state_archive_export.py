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

"""B2：带状态导出的 run 平面端到端——state.tar.gz 的归档条目、确定性、可选块与运行中拒绝。

载体是 X0 的 mini-registry 工作流：跑到 write-design 通过、cp1-hold 停在闸门上时暂停，
经协调器公开面 ``export_run(with_state=True)`` 产出一个 ``state.tar.gz``（设计稿 §8.1）。
断言归档条目、清单与 workflow.json 的可选块；同一暂停 run 连续导出两次字节相同；
运行中带状态导出被拒（路由 409 的核心侧依据）。
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import tarfile
import zipfile
from pathlib import Path
from typing import Any

import jsonschema
import pytest

from workflow_controller.core.run_export import RunExportRefusedError, validate_bundle
from workflow_controller.core.run_state_export import WORKSPACE_FORMAT_VERSION
from workflow_controller.core.runs import SCHEMA_VERSION
from workflow_controller.core.schemas import RUN_STATE_MANIFEST_SCHEMA
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    ROOT_SEED_REF,
    WorkspaceRepository,
    run_git,
)

from . import test_mini_registry_baseline as x0
from .run_plane_helpers import GraphRunPlaneEnv, await_run_status

_TIMEOUT_S = 240.0
_STATE = "state.tar.gz"
_SKILL_DIRS = frozenset(
    ("mini-blackbox-tester", "mini-build-system", "mini-design-template", "mini-registry-invoke")
)
_OPTIONAL_BLOCKS = frozenset(("definition", "lineage", "state"))
_LEDGER_KEYS = frozenset(
    {
        "run",
        "run_sessions",
        "sessions",
        "driver_state",
        "run_events",
        "handoff_relations",
        "scopes",
        "scope_checkpoints",
    }
)
# 树拷贝不带的目录：版本库内部与字节码缓存
_EXCLUDED_DIRS = frozenset((".git", "__pycache__"))


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _tree_files(root: Path) -> set[str]:
    """root 下全部文件的相对路径（不含 .git / __pycache__）。"""
    return {
        path.relative_to(root).as_posix()
        for path in root.rglob("*")
        if path.is_file() and not _EXCLUDED_DIRS & set(path.relative_to(root).parts)
    }


def _read_state(path: Path) -> tuple[dict[str, bytes], list[tarfile.TarInfo]]:
    """读出 state.tar.gz 的逐文件字节与条目元信息。"""
    with tarfile.open(path, "r:gz") as tf:
        infos = tf.getmembers()
        return {info.name: tf.extractfile(info).read() for info in infos}, infos


def _program_digest(files: dict[str, bytes]) -> str:
    """data.definition.program.digest 的算法：program/ 下按路径排序的 `<relpath>\\0<sha256>\\n` 拼接再 sha256。"""
    pairs = sorted(
        (name.removeprefix("program/"), _sha256(data))
        for name, data in files.items()
        if name.startswith("program/")
    )
    return _sha256("".join(f"{rel}\0{sha}\n" for rel, sha in pairs).encode())


def _rows(env: GraphRunPlaneEnv, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """只读连接直读记录库（测试侧核对，不经协调器）。"""
    conn = sqlite3.connect(f"file:{env.store.db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _driver_blob(env: GraphRunPlaneEnv, run_id: str) -> dict[str, Any]:
    """驱动最新快照（记录库里的那份）。"""
    rows = _rows(env, "SELECT blob FROM run_driver_state WHERE run_id = ?", (run_id,))
    assert rows, "run 无驱动快照"
    return json.loads(rows[0]["blob"])


async def _paused_at_gate(env: GraphRunPlaneEnv) -> str:
    """跑到 cp1-hold 停在闸门上后暂停，返回 run_id。"""
    run_id = await x0._start(env)
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    return run_id


async def _git(repo: WorkspaceRepository, *args: str) -> str:
    """测试侧直调私有仓 git（经内核出口 run_git）。"""
    return (await run_git(list(args), git_dir=repo.repo_dir)).decode().strip()


def _cp1_scope(env: GraphRunPlaneEnv, run_id: str) -> dict[str, Any]:
    """cp1-hold 当前的活动作用域记录（带 worktree）。"""
    return next(
        row
        for row in _rows(env, "SELECT * FROM scopes WHERE root_scope_id = ?", (f"{run_id}-root",))
        if row["scope_id"].startswith("cp1-hold") and row["state"] == "active"
    )


def _manifest(files: dict[str, bytes]) -> dict[str, Any]:
    return json.loads(files["manifest.json"])


async def test_export_with_state_archive_layout_and_determinism(tmp_path: Path) -> None:
    """暂停 run 带状态导出：归档条目符合 §8.1、清单过 Schema、format_version 三段、可选块入
    workflow.json；WIP 落 refs/archive/<作用域>/wip 且不动作用域分支；两次导出字节相同。"""
    env = GraphRunPlaneEnv(tmp_path)
    run_id = await _paused_at_gate(env)
    run = await env.store.get(run_id)
    repo = WorkspaceRepository(Path(run.work_dir), run_id)
    scope = _cp1_scope(env, run_id)
    branch = scope["workspace_ref"].rpartition("|")[2]
    branch_head = await _git(repo, "rev-parse", f"refs/heads/{branch}")

    first = await env.coord.export_run(run_id, with_state=True, archive=True)
    bundle_dir = Path(first["path"])
    state_path = bundle_dir / _STATE
    state_bytes = state_path.read_bytes()
    assert first["state"] == {
        "sha256": _sha256(state_bytes),
        "bytes": len(state_bytes),
        "format_version": f"kernel-{SCHEMA_VERSION}/graph-1/ws-{WORKSPACE_FORMAT_VERSION}",
    }
    with zipfile.ZipFile(first["archive"]) as zf:
        assert zf.read(_STATE) == state_bytes

    # ── 归档条目（§8.1）───────────────────────────────────────────
    files, infos = _read_state(state_path)
    names = [info.name for info in infos]
    assert names == sorted(names), "条目须按路径排序"
    assert all(info.isfile() for info in infos)
    assert all(info.mtime == 0 and info.uid == info.gid == 0 for info in infos)
    assert all(info.uname == "" and info.gname == "" for info in infos)
    # definition/ = $SKILLS 根（realpath(入口 yaml).parents[2] = examples/mini-registry/skills）整树
    expected = {
        "manifest.json",
        "ledger.json",
        "program/.workflow-controller-entry",
        "program/mini-op-develop.yaml",
        "user_prompt.md",
        "agents/mini-architect.md",
        "agents/mini-reviewer.md",
        "workspace/repo.bundle",
        "workspace/oplog.json",
        "workspace/tree-config.json",
        *(f"definition/{rel}" for rel in _tree_files(x0.SKILLS_DIR)),
    }
    assert set(names) == expected, "\n".join(sorted(set(names) ^ expected))
    # definition/ 含 4 个目录：入口 skill + 3 个兄弟
    assert {name.split("/")[1] for name in names if name.startswith("definition/")} == _SKILL_DIRS

    # ── 清单 ─────────────────────────────────────────────────────
    manifest = _manifest(files)
    jsonschema.validate(manifest, RUN_STATE_MANIFEST_SCHEMA)
    blob = _driver_blob(env, run_id)
    assert manifest["format_version"] == (
        f"kernel-{SCHEMA_VERSION}/graph-{blob['schema_version']}/ws-{WORKSPACE_FORMAT_VERSION}"
    )
    assert manifest["versions"] == {
        "kernel": SCHEMA_VERSION,
        "graph": blob["schema_version"],
        "workspace": WORKSPACE_FORMAT_VERSION,
    }
    assert (manifest["run_id"], manifest["parent_run_id"], manifest["consistency"]) == (
        run_id,
        None,
        "quiescent",
    )
    # entry 相对 definition/：realpath(entry).parents[2] 落在 definition/，$SKILLS 解析到包内 skills
    assert manifest["entry"] == "mini-registry-invoke/workflows/mini-op-develop.yaml"
    assert manifest["files"] == [
        {"path": name, "sha256": _sha256(files[name]), "bytes": len(files[name])}
        for name in sorted(names)
        if name != "manifest.json"
    ]
    assert "agents_dir_unresolved" not in manifest["warnings"]
    assert manifest["warnings"] == []  # 夹具无令牌、agents 可解析

    # ── ledger.json：8 张表，成员配置剥 env_overrides / hooks ────
    ledger = json.loads(files["ledger.json"])
    assert set(ledger) == _LEDGER_KEYS
    assert ledger["run"]["run_id"] == run_id
    assert len(ledger["scopes"]) == 5 and len(ledger["scope_checkpoints"]) == 7  # B0 实测
    # 纯 bash 工作流无成员；红键以算法断言在内核单测覆盖，这里只断言切片文本不含这两个键名
    assert "env_overrides" not in files["ledger.json"].decode()
    assert '"hooks"' not in files["ledger.json"].decode()

    # ── WIP 进包：活动作用域 cp1-hold 的 WIP 引用落位，作用域分支不动 ──
    wip_ref = f"refs/archive/{scope['scope_id']}/wip"
    wip = await repo.resolve_ref(wip_ref)
    assert wip is not None
    # 闸门上的 cp1-hold 没有未提交改动：WIP 树 == 分支树（B0 实测），但它是独立的归档提交
    assert await _git(repo, "rev-parse", f"{wip}^{{tree}}") == await _git(
        repo, "rev-parse", f"{branch_head}^{{tree}}"
    )
    assert await _git(repo, "rev-parse", f"refs/heads/{branch}") == branch_head
    unpacked = tmp_path / "unpacked-repo.bundle"
    unpacked.write_bytes(files["workspace/repo.bundle"])
    heads = await run_git(["bundle", "list-heads", str(unpacked)])
    assert {line.split(b" ", 1)[1].decode() for line in heads.splitlines()} >= {
        wip_ref,
        ROOT_SEED_REF,
        ROOT_INTEGRATION_REF,
    }

    # ── workflow.json：三个可选块里的两个（本 run 不是恢复产物，无 lineage）────
    document = json.loads((bundle_dir / "workflow.json").read_text(encoding="utf-8"))
    validate_bundle(bundle_dir)
    assert document["data"]["definition"] == {
        "program": {"digest": f"sha256:{_program_digest(files)}", "entry": "mini-op-develop.yaml"}
    }
    assert document["data"]["state"] == first["state"]
    assert "lineage" not in document["data"]

    # ── 确定性：同一暂停 run 再导出一次，state.tar.gz 字节相同 ────
    second = await env.coord.export_run(run_id, with_state=True)
    assert second["state"] == first["state"]
    assert Path(second["path"], _STATE).read_bytes() == state_bytes
    assert await repo.resolve_ref(wip_ref) == wip  # WIP 提交号也不变


async def test_export_without_state_keeps_workflow_json_unchanged(tmp_path: Path) -> None:
    """不带 with_state：运行包没有 state.tar.gz，workflow.json 不加任何可选块，与带状态导出去掉三块后相同。"""
    env = GraphRunPlaneEnv(tmp_path)
    run_id = await _paused_at_gate(env)

    plain = await env.coord.export_run(run_id)
    plain_bytes = Path(plain["path"], "workflow.json").read_bytes()
    plain_doc = json.loads(plain_bytes)
    assert not Path(plain["path"], _STATE).exists()
    assert plain["state"] is None
    assert set(plain_doc["data"]) == {"exportDataComplete", "members", "relations"}

    with_state = await env.coord.export_run(run_id, with_state=True)
    doc = json.loads(Path(with_state["path"], "workflow.json").read_text(encoding="utf-8"))
    stripped = {**doc, "data": {k: v for k, v in doc["data"].items() if k not in _OPTIONAL_BLOCKS}}
    assert stripped == plain_doc

    again = await env.coord.export_run(run_id)
    assert Path(again["path"], "workflow.json").read_bytes() == plain_bytes
    assert not Path(again["path"], _STATE).exists()


async def test_export_with_state_refuses_running_run(tmp_path: Path) -> None:
    """运行中 + with_state → RunExportRefusedError("running")；不带 with_state 的时点快照相常可导。"""
    env = GraphRunPlaneEnv(tmp_path)
    run_id = await x0._start(env)
    assert (await env.store.get(run_id)).status == "running"
    with pytest.raises(RunExportRefusedError, match="running"):
        await env.coord.export_run(run_id, with_state=True)
    plain = await env.coord.export_run(run_id)
    assert not Path(plain["path"], _STATE).exists()
