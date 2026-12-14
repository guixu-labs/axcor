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

"""内层 git 托管的崩溃恢复：两条线的引用同一事务移动，崩溃后按外层的判据补账，两条线同进同退。

现场是真实树运行时（检查点行随动作落表）；崩溃以把某一步换成抛错模拟，
重开经树运行时的恢复路径。
"""

from __future__ import annotations

from itertools import count
from pathlib import Path
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

from workflow_controller.core.checkpoints import CheckpointStore, CheckpointTrigger
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workspace import tree_runtime as tree_runtime_module
from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    PrepareScopeWorkspace,
    ScopeIntegrated,
    ScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.inner_git import INNER_BASELINE_REF, INNER_LINE_REF
from workflow_controller.core.workspace.manager import RetractTarget, WorkspaceManager
from workflow_controller.core.workspace.oplog import SagaOplog
from workflow_controller.core.workspace.recovery import WorkspaceRecoveryError
from workflow_controller.core.workspace.repository import ROOT_INTEGRATION_REF, WorkspaceRepository
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime
from workflow_controller.plugin.workspace import WorkspaceTreeConfig

from ._support import make_user_git_root, node_git

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.core.workspace.actions import (
        IntegrationLineRetracted,
        ScopeAbandoned,
    )
    from workflow_controller.core.workspace.oplog import SagaOperation
    from workflow_controller.core.workspace.recovery import WorkspaceRecoveryReport

_ROOT_SCOPE = "run-1-root"
_op_seq = count()


async def _exploding(*_args: object, **_kwargs: object) -> None:
    """崩溃注入桩。"""
    raise RuntimeError("崩溃注入")


class _ManagedTree:
    """内层 git 托管的工作区树现场：真实树运行时，重开经恢复路径。"""

    def __init__(self, tmp_path: Path) -> None:
        """铺用户仓与库文件并装配树运行时（尚未 initialize）。"""
        self.root = tmp_path / "root"
        self.root.mkdir()
        make_user_git_root(self.root)
        self.db_path = tmp_path / "events.db"
        self.config = WorkspaceTreeConfig(root_dir=str(self.root), inner_git="checkpointed")
        self.runtime = self._open()
        self.bases: dict[str, str] = {}
        self.report: WorkspaceRecoveryReport | None = None

    @property
    def manager(self) -> WorkspaceManager:
        """当前树运行时的工作区管理器。"""
        return self.runtime.manager

    @property
    def repository(self) -> WorkspaceRepository:
        """当前树运行时的私有仓。"""
        return self.runtime.repository

    async def build(self) -> None:
        """迁移铺表后全新建树。"""
        await RunStore(self.db_path).list_runs()
        await self.runtime.initialize()

    def _open(self) -> WorkspaceTreeRuntime:
        return WorkspaceTreeRuntime(self.config, "run-1", CheckpointStore(self.db_path))

    async def reopen(self) -> None:
        """关掉当前树运行时后重开（对应重启后的再生），记下恢复结论。"""
        self.runtime.close()
        self.runtime = self._open()
        original = tree_runtime_module.rebuild_workspace_tree

        async def spy(**kwargs: object) -> WorkspaceRecoveryReport:
            self.report = await original(**kwargs)  # type: ignore[arg-type]
            return self.report

        with patch.object(tree_runtime_module, "rebuild_workspace_tree", spy):
            await self.runtime.initialize()

    async def prepare(self, key: str) -> Path:
        """建区并落 scope_start 检查点行（同协调器的持久化顺序），返回工作区路径。"""
        prepared = await self.manager.prepare_scope_workspace(
            PrepareScopeWorkspace(
                parent_scope_id=_ROOT_SCOPE,
                scope_key=key,
                spec=ScopeWorkspaceSpec(scope_kind=ScopeKind.MAIN_WRITER),
                client_op_id=f"prepare-{next(_op_seq)}",
            )
        )
        self.bases[key] = prepared.integration_base_commit
        scope = await self.manager.get_scope(prepared.scope_id)
        await self.runtime.record_lifecycle_checkpoint(
            scope=scope,  # type: ignore[arg-type]
            trigger=CheckpointTrigger.SCOPE_START,
            workspace_commit=prepared.base_commit,
            integration_commit=prepared.integration_base_commit,
            orchestration_state_ref="driver-snapshot:1",
            inner_git_commit=prepared.inner_snapshot,
        )
        return Path(prepared.workspace_path)

    async def integrate(self, key: str, *, terminal: bool = True) -> ScopeIntegrated:
        """落终态后集成，返回成功回执（失败即断言）；终态已落的只做集成。"""
        if terminal:
            await self.manager.commit_scope_terminal(key)
        outcome = await self.manager.integrate_scope(
            IntegrateScope(
                scope_id=key, receipt="verified", client_op_id=f"integrate-{next(_op_seq)}"
            )
        )
        assert isinstance(outcome, ScopeIntegrated)
        return outcome

    async def commit(self, key: str, files: dict[str, str], message: str) -> str:
        """节点在自己的工作区里提交一批文件，返回提交号。"""
        workspace = self.workspace_of(key)
        for relative, text in files.items():
            target = workspace / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        node_git(["add", "--", *files], workspace)
        node_git(["commit", "-qm", message], workspace)
        return node_git(["rev-parse", "HEAD"], workspace).strip()

    async def retract(self, key: str, op_id: str) -> IntegrationLineRetracted:
        """以 key 的建区基线为目标回退集成线。"""
        return await self.manager.retract_integration_line(
            targets=(RetractTarget(scope_id=key, base_commit=self.bases[key]),),
            expected_root_epoch=1,
            client_op_id=op_id,
        )

    async def abandon(self, key: str, op_id: str) -> ScopeAbandoned:
        """废弃作用域（预期代次为首代）。"""
        return await self.manager.abandon_scope(
            AbandonScope(scope_id=key, expected_scope_epoch=1, client_op_id=op_id)
        )

    async def crash_during(
        self,
        monkeypatch: pytest.MonkeyPatch,
        target: object,
        step: str,
        action: Callable[[], Awaitable[object]],
    ) -> None:
        """把指定步骤换成抛错来模拟进程崩溃。"""
        monkeypatch.setattr(target, step, _exploding)
        with pytest.raises(RuntimeError, match="崩溃注入"):
            await action()
        monkeypatch.undo()

    async def crash_at(
        self,
        monkeypatch: pytest.MonkeyPatch,
        target: object,
        step: str,
        action: Callable[[], Awaitable[object]],
    ) -> SagaOperation:
        """崩溃注入后返回唯一挂起的操作。"""
        await self.crash_during(monkeypatch, target, step, action)
        pending = await SagaOplog(self.repository.tree_dir).pending_operations()
        assert len(pending) == 1, [op.client_op_id for op in pending]
        return pending[0]

    def workspace_of(self, key: str) -> Path:
        """作用域工作区的落点。"""
        return self.repository.workspaces_dir / key

    async def state_of(self, key: str) -> ScopeState:
        """作用域当前状态。"""
        record = await self.manager.get_scope(key)
        assert record is not None
        return record.state

    async def line_facts(self) -> tuple[str | None, str | None]:
        """两条线的现状：外层线头与内层线快照。"""
        return (
            await self.repository.resolve_ref(ROOT_INTEGRATION_REF),
            await self.repository.resolve_ref(INNER_LINE_REF),
        )

    def completed(self) -> list[str]:
        """最近一次恢复补账收尾的操作号。"""
        assert self.report is not None
        return self.report.completed_op_ids


async def _integration_row_ids(tree: _ManagedTree) -> list[str]:
    """集成点检查点行的标识（按落账序）。"""
    rows = await tree.runtime.checkpoints.list_for_tree(_ROOT_SCOPE)
    return [row.checkpoint_id for row in rows if row.trigger is CheckpointTrigger.INTEGRATION]


# ── 集成 ────────────────────────────────────────────────────────


async def test_integration_crash_before_transaction_abandons_intent_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """引用事务之前崩溃：两条线都在旧头，意图放弃；同一作用域重新集成成功。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    await tree.prepare("node-a")
    await tree.commit("node-a", {"design/a.md": "from a\n"}, "a: design")
    settled = await tree.line_facts()

    operation = await tree.crash_at(
        monkeypatch, tree.manager, "_move_lines", lambda: tree.integrate("node-a")
    )

    assert await tree.line_facts() == settled
    await tree.reopen()
    assert tree.report.abandoned_op_ids == [operation.client_op_id]
    assert isinstance(await tree.integrate("node-a", terminal=False), ScopeIntegrated)
    assert (await tree.line_facts())[0] != settled[0]


async def test_integration_crash_after_transaction_completes_ledger_on_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """引用事务之后、新头未记时崩溃：重启后按提交判据补记新头，两条线都在新头，根检出与检查点行补齐。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    await tree.prepare("node-a")
    commit = await tree.commit("node-a", {"design/a.md": "from a\n"}, "a: design")
    settled = await tree.line_facts()

    operation = await tree.crash_at(
        monkeypatch, tree.runtime.oplog, "record_new_head", lambda: tree.integrate("node-a")
    )

    outer_head, inner_line = await tree.line_facts()
    assert outer_head != settled[0] and inner_line != settled[1]
    assert (tree.root / "design" / "a.md").exists() is False  # 根检出尚未同步
    await tree.reopen()
    assert tree.completed() == [operation.client_op_id]
    assert await tree.state_of("node-a") is ScopeState.INTEGRATED
    assert await tree.line_facts() == (outer_head, inner_line)
    assert (tree.root / "design" / "a.md").read_text(encoding="utf-8") == "from a\n"
    assert await _integration_row_ids(tree) == [f"{_ROOT_SCOPE}:integration:{outer_head}"]
    assert (await tree.repository.inner.manifest(inner_line)).head.commit == commit


async def test_inner_only_integration_crash_before_new_head_completes_on_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """外层空集成、内层线已前进时，按内层快照补记未变化的外层头并落账。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    workspace = await tree.prepare("node-a")
    node_git(["commit", "-q", "--allow-empty", "-m", "inner only"], workspace)
    await tree.manager.commit_scope_terminal("node-a")
    settled = await tree.line_facts()

    operation = await tree.crash_at(
        monkeypatch,
        tree.runtime.oplog,
        "record_new_head",
        lambda: tree.integrate("node-a", terminal=False),
    )

    outer_head, inner_line = await tree.line_facts()
    assert outer_head == settled[0] and inner_line != settled[1]
    await tree.reopen()
    assert tree.completed() == [operation.client_op_id]
    assert await tree.state_of("node-a") is ScopeState.INTEGRATED
    assert await tree.line_facts() == (outer_head, inner_line)
    assert await _integration_row_ids(tree) == [f"{_ROOT_SCOPE}:integration:{outer_head}"]


# ── 回退与废弃 ──────────────────────────────────────────────────


async def test_retraction_crash_before_transaction_moves_both_lines_on_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """回退在引用事务之前崩溃：补账把两条线一并移到已记新头，根检出、检查点行与失效废弃补齐。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    await tree.prepare("node-a")
    await tree.commit("node-a", {"design/a.md": "from a\n"}, "a: design")
    await tree.integrate("node-a")
    settled = await tree.line_facts()

    await tree.crash_at(
        monkeypatch, tree.manager, "_move_lines", lambda: tree.retract("node-a", "rb-1")
    )

    assert await tree.line_facts() == settled
    await tree.reopen()
    assert tree.completed() == ["rb-1"]
    outer_head, inner_line = await tree.line_facts()
    assert outer_head == tree.bases["node-a"]
    assert inner_line != settled[1]
    assert (tree.root / "design" / "a.md").exists() is False
    assert f"{_ROOT_SCOPE}:integration:{outer_head}" in await _integration_row_ids(tree)
    assert await tree.state_of("node-a") is ScopeState.DISCARDED


async def test_abandoned_workspace_is_captured_then_removed_on_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """废弃在移除工作区之前崩溃：恢复先保住该代次的内层快照再移除工作区。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    await tree.prepare("node-a")
    undone = await tree.commit("node-a", {"design/a.md": "from a\n"}, "a: design")

    await tree.crash_during(
        monkeypatch, tree.manager, "remove_workspace", lambda: tree.abandon("node-a", "rb-1")
    )

    assert tree.workspace_of("node-a").exists()
    await tree.reopen()
    assert tree.workspace_of("node-a").exists() is False
    backup = await tree.repository.resolve_ref("refs/inner-git/scopes/node-a/1/head")
    assert backup is not None
    assert (await tree.repository.inner.manifest(backup)).head.commit == undone


async def test_recovery_requires_inner_snapshots_and_scope_index(tmp_path: Path) -> None:
    """内层基线快照或活动作用域的外层索引缺失：报告分叉、拒绝恢复。"""
    tree = _ManagedTree(tmp_path)
    await tree.build()
    workspace = await tree.prepare("node-a")

    await tree.repository.inner.update_refs([f"delete {INNER_BASELINE_REF}"])
    with pytest.raises(WorkspaceRecoveryError, match="基线快照缺失"):
        await tree.reopen()

    baseline = await tree.repository.resolve_ref(INNER_LINE_REF)
    await tree.repository.inner.update_refs([f"create {INNER_BASELINE_REF} {baseline}"])
    tree.repository.scope_index_file_for(workspace).unlink()
    with pytest.raises(WorkspaceRecoveryError, match="外层作用域索引不在盘上"):
        await tree.reopen()
