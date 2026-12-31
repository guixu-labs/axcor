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

"""作用域检查点按树隔离：同一记录库里节点 id 相同的多个 run 互不覆盖检查点行。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

from workflow_controller.core.checkpoints import CheckpointStore
from workflow_controller.core.run_coordinator import RunConfig, RunCoordinator
from workflow_controller.core.runs import RunStore
from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService
from workflow_controller.core.workspace.scope_ledger import tree_root_scope_id
from workflow_controller.plugin.workspace import (
    CommitScopeTerminal,
    ScopeTerminalCommitted,
    ScopeWorkspacePrepared,
)
from workflow_controller.store.event_store import EventStore

from ._run_plane_stubs import StubBus
from .test_workspace_bridge import (
    ProbeDriver,
    SimpleFactory,
    WorkspaceSO,
    _notes_of,
    _prepare_action,
)

if TYPE_CHECKING:
    from pathlib import Path

# 单写者节点经建区与终态提交留下的两行检查点（作用域标识 = 建区动作的 scope_key）
_NODE = "node-a"
_CHECKPOINT_IDS = [f"{_NODE}:scope_start:e1", f"{_NODE}:terminal:e1"]


def _coordinator(tmp_path: Path, store: RunStore, work_root: Path) -> RunCoordinator:
    """同一记录库上的协调器：驱动建区并完成终态提交后结束。"""

    def plan(driver: ProbeDriver) -> list[Any] | None:
        if _notes_of(driver, ScopeTerminalCommitted):
            return None
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare_action(work_root)]
        return [
            CommitScopeTerminal(
                scope_id=prepared[0].scope_id, client_op_id="op-2", context="node=a"
            )
        ]

    return RunCoordinator(
        orchestrator=WorkspaceSO(tmp_path),
        run_store=store,
        bus=StubBus(),
        driver_factories={"probe@1": SimpleFactory(ProbeDriver(plan))},
        affiliation=SessionRunAffiliationService(store),
    )


async def _run_same_workflow(tmp_path: Path, store: RunStore, work_root: Path) -> str:
    """在给定工作目录跑一遍同一个节点，等到终态返回 run_id。"""
    work_root.mkdir(parents=True)
    coord = _coordinator(tmp_path, store, work_root)
    run = await coord.start_run(
        RunConfig(format="probe@1", work_dir=str(work_root)), tmp_path / "prog"
    )
    deadline = asyncio.get_running_loop().time() + 60.0
    while asyncio.get_running_loop().time() < deadline:
        if (await store.get(run.run_id)).finished_at is not None:
            return run.run_id
        await asyncio.sleep(0.02)
    raise AssertionError("run 未在限期内落终态")


async def test_two_runs_with_same_node_keep_their_own_checkpoints(tmp_path: Path) -> None:
    """第二个 run 起步并留下同名检查点后，第一个 run 的检查点查询仍返回它自己的全部行。"""
    db_path = tmp_path / "events.db"
    store = RunStore(db_path)
    EventStore(db_path)  # 与生产同形：run 记录库与事件库同库（delete_run 要删成员数据表）
    (tmp_path / "prog").write_text("probe", encoding="utf-8")
    first = await _run_same_workflow(tmp_path, store, tmp_path / "work-first")
    coord = _coordinator(tmp_path, store, tmp_path / "unused")
    before = await coord.list_run_checkpoints(first)
    assert [row["checkpoint_id"] for row in before] == _CHECKPOINT_IDS

    second = await _run_same_workflow(tmp_path, store, tmp_path / "work-second")
    assert second != first

    after = await coord.list_run_checkpoints(first)
    assert [(r["checkpoint_id"], r["workspace_commit"]) for r in after] == [
        (r["checkpoint_id"], r["workspace_commit"]) for r in before
    ]
    assert all(r["parent_scope_id"] == tree_root_scope_id(first) for r in after)
    # 第二个 run 自己的行独立存在：标识相同（同一工作流），但各归各的树
    own = await coord.list_run_checkpoints(second)
    assert [r["checkpoint_id"] for r in own] == _CHECKPOINT_IDS
    assert all(r["parent_scope_id"] == tree_root_scope_id(second) for r in own)
    for run_id in (first, second):
        tree_store = CheckpointStore(db_path, root_scope_id=tree_root_scope_id(run_id))
        assert [c.checkpoint_id for c in await tree_store.list_for_tree()] == _CHECKPOINT_IDS
        tree_store.close()

    # 删第二个 run 不动第一个 run 的行，第二个 run 的树行随之清空
    await store.delete_run(second)
    assert [r["checkpoint_id"] for r in await coord.list_run_checkpoints(first)] == _CHECKPOINT_IDS
    tree_store = CheckpointStore(db_path, root_scope_id=tree_root_scope_id(second))
    assert await tree_store.list_for_tree() == []
    tree_store.close()
