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

"""作用域树运行时的装配：私有仓、作用域记录、检查点记录与管理器。

树运行时把私有仓、作用域记录、检查点记录、操作日志、集成协调器与
管理器装配为一件可执行单元；树随首个工作区动作惰性建立，并承载
生命周期检查点落账。
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointTrigger,
    ScopeCheckpoint,
)
from workflow_controller.core.workspace.integration import (
    ConflictPolicy,
    IntegrationCoordinator,
)
from workflow_controller.core.workspace.manager import WorkspaceManager
from workflow_controller.core.workspace.manifest import (
    DEFAULT_WRITER_LOCAL_PATHSPECS,
    WorkspaceManifest,
)
from workflow_controller.core.workspace.oplog import SagaOplog
from workflow_controller.core.workspace.repository import WorkspaceRepository
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore
from workflow_controller.core.workspace.scope_tree import (
    ScopeRecord,
    ScopeTree,
)
from workflow_controller.plugin.workspace import RebuildScriptDecl, WorkspaceTreeConfig

if TYPE_CHECKING:
    from workflow_controller.core.checkpoints import CheckpointStore
    from workflow_controller.core.workspace.manager import BackgroundDrainHook

__all__ = ["WorkspaceTreeRuntime", "tree_manifest_of"]


def tree_manifest_of(config: WorkspaceTreeConfig) -> WorkspaceManifest:
    """树配置 → 路径策略清单（空自建桶取内核默认）。"""
    return WorkspaceManifest(
        merge=tuple(config.merge),
        writer_local=tuple(config.writer_local) or DEFAULT_WRITER_LOCAL_PATHSPECS,
        shared_readonly=tuple(config.shared_readonly),
        shared_exclusive=tuple(config.shared_exclusive),
        external=tuple(config.external),
        rebuild_scripts={
            pathspec: RebuildScriptDecl(cmd=decl.cmd, verify=decl.verify)
            for pathspec, decl in config.rebuild_scripts.items()
        },
    )


class WorkspaceTreeRuntime:
    """一棵作用域树的运行时装配：管理器、作用域记录与检查点记录的就绪形态。"""

    def __init__(
        self,
        config: WorkspaceTreeConfig,
        tree_id: str,
        checkpoints: CheckpointStore,
        *,
        drain_background_writers: BackgroundDrainHook | None = None,
    ) -> None:
        """按配置装配私有仓、清单、协调器、管理器与记录。

        冲突档位词面校验失败即抛错（转失败通知），不静默取默认。
        """
        repository = WorkspaceRepository(Path(config.root_dir), tree_id=tree_id)
        self.repository = repository
        self.root_scope_id = f"{tree_id}-root"
        # 作用域记录与检查点记录同库：行随动作落表
        self.checkpoints = checkpoints
        self.ledger = ScopeLedgerStore(checkpoints.db_path, root_scope_id=self.root_scope_id)
        scope_tree = ScopeTree(store=self.ledger)
        oplog = SagaOplog(repository.tree_dir)
        integration = IntegrationCoordinator(
            repository, conflict_policy=ConflictPolicy(config.conflict_policy)
        )
        self.manager = WorkspaceManager(
            repository=repository,
            scope_tree=scope_tree,
            oplog=oplog,
            manifest=tree_manifest_of(config),
            integration_coordinator=integration,
            drain_background_writers=drain_background_writers,
            claims_enforce=config.claims_enforce,
        )
        self.retain_after_merge = config.retain_after_merge

    def close(self) -> None:
        """释放检查点记录与作用域记录的连接（树运行时离场时调用）。"""
        self.checkpoints.close()
        self.ledger.close()

    async def initialize(self) -> None:
        """建立根作用域（导入基线）；私有仓已存在时由基线导入显式拒绝。"""
        if not self.repository.repo_dir.exists():
            # 全新建树前清掉同根的残留记录行（上一棵树回收后留在表里的）
            await self.ledger.delete_for_tree()
        await self.manager.initialize_root(scope_id=self.root_scope_id)

    async def record_lifecycle_checkpoint(
        self,
        *,
        scope: ScopeRecord,
        trigger: CheckpointTrigger,
        workspace_commit: str,
        integration_commit: str | None,
        orchestration_state_ref: str,
        claims: tuple[str, ...] = (),
    ) -> str:
        """落一行生命周期检查点（文件提交与编排引用都已先在），返回检查点标识。"""
        checkpoint_id = f"{scope.scope_id}:{trigger.value}:e{scope.scope_epoch}"
        # 分支取自工作区引用；根检出没有分支段
        workspace_branch = (
            scope.workspace_ref.rpartition("|")[2] or None if scope.workspace_ref else None
        )
        await self.checkpoints.record(
            ScopeCheckpoint(
                checkpoint_id=checkpoint_id,
                scope_id=scope.scope_id,
                scope_kind=scope.scope_kind,
                parent_scope_id=scope.parent_scope_id,
                scope_epoch=scope.scope_epoch,
                root_epoch=scope.root_epoch,
                trigger=trigger,
                barrier_quality=BarrierQuality.PRECISE,
                workspace_commit=workspace_commit,
                workspace_branch=workspace_branch,
                integration_commit=integration_commit,
                claims=claims,
                orchestration_state_ref=orchestration_state_ref,
                created_at=datetime.now(tz=UTC).isoformat(),
            )
        )
        return checkpoint_id
