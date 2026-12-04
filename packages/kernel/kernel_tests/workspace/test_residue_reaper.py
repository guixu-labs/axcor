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

"""工作区残留 TTL 清理器测试：只回收登记在册、会话已消失且超 TTL 的会话树。"""

from __future__ import annotations

import os
import sqlite3
import time
from types import SimpleNamespace
from typing import Any

import pytest

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    ScopeCheckpoint,
    ScopeKind,
)
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workspace.residue_reaper import WorkspaceResidueReaper
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore
from workflow_controller.core.workspace.tree_registry import WorkspaceTreeRegistry

pytestmark = pytest.mark.asyncio


def _make_old(path, days: float = 30.0) -> None:
    """把路径 mtime 拨回 N 天前（模拟闲置超 TTL 的残留）。"""
    stamp = time.time() - days * 86400
    os.utime(path, (stamp, stamp))


def _plant_tree(original, tree_id: str, *, old: bool = False):
    """按真实布局落一棵树：<原目录>/.workflow-controller/scopes/<树标识>/。"""
    tree_dir = original / ".workflow-controller" / "scopes" / tree_id
    (tree_dir / "repo.git").mkdir(parents=True)
    (tree_dir / "tree-config.json").write_text("{}", encoding="utf-8")
    if old:
        _make_old(tree_dir)
    return tree_dir


async def _migrated_db(tmp_path):
    """铺齐统一迁移后的库（检查点表、作用域记录表、树位置登记表）。"""
    db_path = tmp_path / "events.db"
    await RunStore(db_path).list_runs()
    return db_path


async def _plant_tree_rows(db_path, tree_id: str) -> None:
    """给一棵树落作用域记录行（根 + 主写者）与检查点行（根 scope_start、主写者 scope_start / terminal）。"""
    con = sqlite3.connect(db_path)
    for seq, (scope_id, parent, kind) in enumerate(
        [(f"{tree_id}-root", None, "root"), (f"{tree_id}-main", f"{tree_id}-root", "main_writer")],
        start=1,
    ):
        con.execute(
            "INSERT INTO scopes (root_scope_id, scope_id, parent_scope_id, scope_kind,"
            " scope_epoch, root_epoch, gate_state, state, created_at, seq)"
            " VALUES (?, ?, ?, ?, 1, 1, 'running', 'active', '2026-11-20T10:00:00+00:00', ?)",
            (f"{tree_id}-root", scope_id, parent, kind, seq),
        )
    con.commit()
    con.close()
    store = CheckpointStore(db_path)
    base = dict(
        scope_epoch=1,
        root_epoch=1,
        barrier_quality=BarrierQuality.PRECISE,
        workspace_commit="abc123",
        created_at="2026-11-20T10:00:00+00:00",
    )
    for checkpoint_id, scope_id, scope_kind, parent_scope_id, trigger in [
        (
            f"{tree_id}-root:scope_start:e1",
            f"{tree_id}-root",
            ScopeKind.ROOT,
            None,
            CheckpointTrigger.SCOPE_START,
        ),
        (
            f"{tree_id}-main:scope_start:e1",
            f"{tree_id}-main",
            ScopeKind.MAIN_WRITER,
            f"{tree_id}-root",
            CheckpointTrigger.SCOPE_START,
        ),
        (
            f"{tree_id}-main:terminal:e1",
            f"{tree_id}-main",
            ScopeKind.MAIN_WRITER,
            f"{tree_id}-root",
            CheckpointTrigger.TERMINAL,
        ),
    ]:
        await store.record(
            ScopeCheckpoint(
                checkpoint_id=checkpoint_id,
                scope_id=scope_id,
                scope_kind=scope_kind,
                parent_scope_id=parent_scope_id,
                trigger=trigger,
                **base,
            )
        )
    store.close()


async def _rows_left(db_path, tree_id: str) -> tuple[int, int]:
    """该树的检查点行数与作用域记录行数。"""
    root_scope_id = f"{tree_id}-root"
    checkpoints = CheckpointStore(db_path)
    ledger = ScopeLedgerStore(db_path, root_scope_id=root_scope_id)
    try:
        return len(await checkpoints.list_for_tree(root_scope_id)), len(
            await ledger.list_for_tree()
        )
    finally:
        checkpoints.close()
        ledger.close()


def _reaper(
    tmp_path, sessions: list[Any], *, pool_available: bool = True
) -> WorkspaceResidueReaper:
    """测试装配：检查点库在 tmp_path，池枚举按注入替身。"""
    return WorkspaceResidueReaper(
        checkpoint_db_path=lambda: tmp_path / "events.db",
        list_sessions=(lambda: sessions) if pool_available else None,
    )


def _register(db_path, tree_dir) -> None:
    """把一棵树登记在册（会话宿主接入时同样如此）。"""
    WorkspaceTreeRegistry(db_path).register(tree_dir.name, tree_dir.parent)


async def test_reaps_old_tree_of_vanished_session_and_keeps_fresh_one(tmp_path):
    """会话已消失：登记树超 TTL 即回收（树 + 两类记录行 + 登记行）；未超 TTL 的不动。"""
    original = tmp_path / "proj"
    original.mkdir()
    db_path = await _migrated_db(tmp_path)
    gone = _plant_tree(original, "gone", old=True)
    fresh = _plant_tree(original, "fresh")
    for tree_id in ("gone", "fresh"):
        await _plant_tree_rows(db_path, tree_id)
        _register(db_path, original / ".workflow-controller" / "scopes" / tree_id)

    report = await _reaper(tmp_path, sessions=[]).reap()

    assert report == {"removed_trees": 1, "removed_checkpoint_rows": 3, "skipped": ""}
    assert not gone.exists()
    assert await _rows_left(db_path, "gone") == (0, 0)
    assert fresh.exists()
    assert await _rows_left(db_path, "fresh") == (3, 2)
    assert WorkspaceTreeRegistry(db_path).entries() == [("fresh", fresh.parent)]


async def test_keeps_tree_of_live_session(tmp_path):
    """会话仍在池内 → 树属其生命周期（深度恢复可续用），超 TTL 也不回收。"""
    original = tmp_path / "proj"
    original.mkdir()
    db_path = await _migrated_db(tmp_path)
    tree_dir = _plant_tree(original, "live", old=True)
    await _plant_tree_rows(db_path, "live")
    _register(db_path, tree_dir)

    report = await _reaper(tmp_path, sessions=[SimpleNamespace(id="live")]).reap()

    assert report == {"removed_trees": 0, "removed_checkpoint_rows": 0, "skipped": ""}
    assert tree_dir.exists()
    assert await _rows_left(db_path, "live") == (3, 2)
    assert WorkspaceTreeRegistry(db_path).entries() == [("live", tree_dir.parent)]


async def test_never_touches_tree_that_was_never_registered(tmp_path):
    """未登记的目录不是清理对象：Graph run 的工作区树与会话树同住 scopes/，树龄再久也不回收。"""
    original = tmp_path / "proj"
    original.mkdir()
    db_path = await _migrated_db(tmp_path)
    run_tree = _plant_tree(original, "run-7f3a9c", old=True)
    await _plant_tree_rows(db_path, "run-7f3a9c")
    session_tree = _plant_tree(original, "gone-session", old=True)
    await _plant_tree_rows(db_path, "gone-session")
    _register(db_path, session_tree)

    report = await _reaper(tmp_path, sessions=[]).reap()

    # 同一 scopes 目录下的登记会话树被回收，证明该目录已被遍历；run 树与它的记录行原样
    assert report == {"removed_trees": 1, "removed_checkpoint_rows": 3, "skipped": ""}
    assert run_tree.exists()
    assert await _rows_left(db_path, "run-7f3a9c") == (3, 2)
    assert not session_tree.exists()
    assert WorkspaceTreeRegistry(db_path).entries() == []


async def test_clears_registry_row_whose_tree_left_disk(tmp_path):
    """树目录已不在盘上的登记行：会话已消失则连记录行清掉；会话仍在则保留。"""
    original = tmp_path / "proj"
    original.mkdir()
    db_path = await _migrated_db(tmp_path)
    scopes = original / ".workflow-controller" / "scopes"
    await _plant_tree_rows(db_path, "gone")
    _register(db_path, scopes / "gone")
    _register(db_path, scopes / "live")

    report = await _reaper(tmp_path, sessions=[SimpleNamespace(id="live")]).reap()

    assert report == {"removed_trees": 0, "removed_checkpoint_rows": 3, "skipped": ""}
    assert await _rows_left(db_path, "gone") == (0, 0)
    assert WorkspaceTreeRegistry(db_path).entries() == [("live", scopes)]


async def test_pool_unavailable_skips_entirely(tmp_path):
    """池枚举不可用（活动集不可判定）→ 整轮跳过，残留树不动（fail-closed）。"""
    original = tmp_path / "proj"
    original.mkdir()
    db_path = await _migrated_db(tmp_path)
    tree_dir = _plant_tree(original, "gone", old=True)
    await _plant_tree_rows(db_path, "gone")
    _register(db_path, tree_dir)

    report = await _reaper(tmp_path, sessions=[], pool_available=False).reap()

    assert report["skipped"] == "pool enumeration unavailable"
    assert tree_dir.exists()
    assert await _rows_left(db_path, "gone") == (3, 2)
