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

"""树运行时装配测试：全新建树清同根旧代记录行；git 版本不满足时在动盘前拒绝。"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    ScopeCheckpoint,
)
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workspace.integration import IntegrationCoordinatorError
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState, ScopeTree
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime
from workflow_controller.plugin.workspace import WorkspaceTreeConfig

from ._support import fake_git_version, make_user_root

if TYPE_CHECKING:
    from pathlib import Path

_ROOT_SCOPE_ID = "run-1-root"
_NEIGHBOUR_ROOT_ID = "run-2-root"


async def _seed_recycled_generation(
    db_path: Path,
    *,
    root_scope_id: str,
    scope_id: str,
    triggers: tuple[CheckpointTrigger, ...],
) -> None:
    """铺一棵已回收的树留在表里的行：作用域行与子作用域的检查点行，盘上无树目录。"""
    tree = ScopeTree(store=ScopeLedgerStore(db_path, root_scope_id=root_scope_id))
    await tree.create_root_scope(scope_id=root_scope_id)
    await tree.create_child_scope(
        scope_id=scope_id,
        parent_scope_id=root_scope_id,
        scope_kind=ScopeKind.MAIN_WRITER,
        integration_base_commit="c1",
    )
    await tree.activate_scope(
        scope_id, workspace_ref=f"/ws/{scope_id}|scope/x", scope_base_commit="c2"
    )
    checkpoints = CheckpointStore(db_path, root_scope_id=root_scope_id)
    for trigger in triggers:
        await checkpoints.record(
            ScopeCheckpoint(
                checkpoint_id=f"{scope_id}:{trigger.value}:e1",
                scope_id=scope_id,
                scope_kind=ScopeKind.MAIN_WRITER,
                parent_scope_id=root_scope_id,
                scope_epoch=1,
                root_epoch=1,
                trigger=trigger,
                barrier_quality=BarrierQuality.PRECISE,
                workspace_commit="stale-commit",
                orchestration_state_ref="driver-snapshot:1",
                created_at="2026-01-01T00:00:00+00:00",
            )
        )
    checkpoints.close()


async def test_fresh_tree_clears_stale_rows_of_previous_generation(tmp_path: Path) -> None:
    """树目录已不在而同根记录行仍在：全新建树清掉旧代检查点行与作用域行，别的树不受影响。"""
    db_path = tmp_path / "events.db"
    await RunStore(db_path).list_runs()  # 统一迁移铺 scope_checkpoints 与 scopes 表
    await _seed_recycled_generation(
        db_path,
        root_scope_id=_ROOT_SCOPE_ID,
        scope_id="node-a",
        triggers=(CheckpointTrigger.SCOPE_START, CheckpointTrigger.TERMINAL),
    )
    await _seed_recycled_generation(
        db_path,
        root_scope_id=_NEIGHBOUR_ROOT_ID,
        scope_id="node-b",
        triggers=(CheckpointTrigger.SCOPE_START,),
    )
    root = tmp_path / "root"
    root.mkdir()
    make_user_root(root)

    checkpoints = CheckpointStore(db_path, root_scope_id=_ROOT_SCOPE_ID)
    runtime = WorkspaceTreeRuntime(WorkspaceTreeConfig(root_dir=str(root)), "run-1", checkpoints)
    await runtime.initialize()

    assert await checkpoints.list_for_tree() == []
    assert [(row.scope_id, row.state) for row in await runtime.ledger.list_for_tree()] == [
        (_ROOT_SCOPE_ID, ScopeState.ACTIVE)
    ]
    # 同库别的树：检查点行与作用域行原样
    neighbour_checkpoints = CheckpointStore(db_path, root_scope_id=_NEIGHBOUR_ROOT_ID)
    assert [row.checkpoint_id for row in await neighbour_checkpoints.list_for_tree()] == [
        "node-b:scope_start:e1"
    ]
    neighbour_checkpoints.close()
    neighbour = ScopeLedgerStore(db_path, root_scope_id=_NEIGHBOUR_ROOT_ID)
    assert [row.scope_id for row in await neighbour.list_for_tree()] == [
        _NEIGHBOUR_ROOT_ID,
        "node-b",
    ]


def test_runtime_rejects_checkpoint_store_of_another_tree(tmp_path: Path) -> None:
    """检查点记录绑定的树根与本树不一致时在构造阶段拒绝，不做任何 I/O。"""
    with pytest.raises(ValueError, match=_NEIGHBOUR_ROOT_ID):
        WorkspaceTreeRuntime(
            WorkspaceTreeConfig(root_dir=str(tmp_path / "root")),
            "run-1",
            CheckpointStore(tmp_path / "events.db", root_scope_id=_NEIGHBOUR_ROOT_ID),
        )
    assert not (tmp_path / "root").exists()


async def test_old_git_rejects_tree_before_anything_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """git 版本不满足三方合并写法：建树在动盘之前被拒，不留树配置与私有仓。"""
    fake_git_version(tmp_path / "bin", monkeypatch, version="2.37.9")
    root = tmp_path / "root"
    root.mkdir()
    make_user_root(root)
    runtime = WorkspaceTreeRuntime(
        WorkspaceTreeConfig(root_dir=str(root)),
        "run-1",
        CheckpointStore(tmp_path / "events.db", root_scope_id=_ROOT_SCOPE_ID),
    )

    with pytest.raises(IntegrationCoordinatorError, match="git 版本过低"):
        await runtime.initialize()

    assert not runtime.repository.tree_dir.exists()
