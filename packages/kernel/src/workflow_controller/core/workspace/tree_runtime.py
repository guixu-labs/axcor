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
生命周期检查点落账。私有仓已存在时（重开或崩溃后）经深度恢复从记
录表重建记录，对不上账显式失败。Graph run 与单会话共用本装配，差别
只在根检出落点。
"""

from __future__ import annotations

import json
import logging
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
from workflow_controller.core.workspace.recovery import (
    WorkspaceRecoveryError,
    WorkspaceRecoveryReport,
    rebuild_workspace_tree,
)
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

__all__ = [
    "WorkspaceTreeRuntime",
    "load_tree_config",
    "load_tree_config_from_dir",
    "persist_tree_config",
    "tree_manifest_of",
]

logger = logging.getLogger(__name__)

# 树配置的持久化文件名（住仓树目录；崩溃后无配置动作也能按它重建树）
TREE_CONFIG_FILENAME = "tree-config.json"


def persist_tree_config(tree_dir: Path, config: WorkspaceTreeConfig) -> None:
    """树配置落盘：重开/崩溃后无配置动作（废弃/回退）的重建依据。"""
    payload = {
        "root_dir": config.root_dir,
        "conflict_policy": config.conflict_policy,
        "retain_after_merge": config.retain_after_merge,
        "claims_enforce": config.claims_enforce,
        "merge": list(config.merge),
        "writer_local": list(config.writer_local),
        "shared_readonly": list(config.shared_readonly),
        "shared_exclusive": list(config.shared_exclusive),
        "external": list(config.external),
        "rebuild_scripts": {
            pathspec: {"cmd": decl.cmd, "verify": decl.verify}
            for pathspec, decl in config.rebuild_scripts.items()
        },
    }
    tree_dir.mkdir(parents=True, exist_ok=True)
    (tree_dir / TREE_CONFIG_FILENAME).write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def load_tree_config_from_dir(tree_dir: Path) -> WorkspaceTreeConfig | None:
    """从树目录读回持久化的树配置；未落盘或读回失败返回 None。"""
    path = tree_dir / TREE_CONFIG_FILENAME
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return WorkspaceTreeConfig(
            root_dir=str(payload["root_dir"]),
            conflict_policy=str(payload.get("conflict_policy", "git_merge")),
            retain_after_merge=bool(payload.get("retain_after_merge", False)),
            claims_enforce=bool(payload.get("claims_enforce", False)),
            merge=tuple(str(p) for p in payload.get("merge", ())),
            writer_local=tuple(str(p) for p in payload.get("writer_local", ())),
            shared_readonly=tuple(str(p) for p in payload.get("shared_readonly", ())),
            shared_exclusive=tuple(str(p) for p in payload.get("shared_exclusive", ())),
            external=tuple(str(p) for p in payload.get("external", ())),
            rebuild_scripts={
                str(pathspec): RebuildScriptDecl(
                    cmd=str(decl.get("cmd", "")), verify=str(decl.get("verify", ""))
                )
                for pathspec, decl in dict(payload.get("rebuild_scripts", {})).items()
            },
        )
    except (OSError, ValueError, KeyError, TypeError):
        logger.warning("树配置读回失败：%s", path, exc_info=True)
        return None


def load_tree_config(work_dir: str | None, tree_id: str) -> WorkspaceTreeConfig | None:
    """按工作目录与树标识读回树配置；工作目录缺失或未落盘返回 None。"""
    if not work_dir:
        return None
    tree_dir = Path(work_dir) / ".workflow-controller" / "scopes" / tree_id
    return load_tree_config_from_dir(tree_dir)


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
    """一棵作用域树的运行时装配：管理器、作用域记录与检查点记录的就绪形态。

    Graph run 的根检出是根目录本身；单会话树的根检出在树目录内的子目录，
    原目录运行期间保持基线。
    """

    def __init__(
        self,
        config: WorkspaceTreeConfig,
        tree_id: str,
        checkpoints: CheckpointStore,
        *,
        root_checkout_subdir: str | None = None,
        drain_background_writers: BackgroundDrainHook | None = None,
    ) -> None:
        """按配置装配私有仓、清单、协调器、管理器与记录。

        冲突档位词面校验失败即抛错（转失败通知），不静默取默认；
        root_checkout_subdir 非空即单会话形态，根检出落树目录内的该子目录。
        """
        repository = WorkspaceRepository(Path(config.root_dir), tree_id=tree_id)
        self.repository = repository
        self.tree_dir = repository.tree_dir
        self.root_scope_id = f"{tree_id}-root"
        # 作用域记录与检查点记录同库：行随动作落表，重开或崩溃后据此重建
        self.checkpoints = checkpoints
        self.ledger = ScopeLedgerStore(checkpoints.db_path, root_scope_id=self.root_scope_id)
        scope_tree = ScopeTree(store=self.ledger)
        oplog = SagaOplog(repository.tree_dir)
        integration = IntegrationCoordinator(
            repository, conflict_policy=ConflictPolicy(config.conflict_policy)
        )
        self.scope_tree = scope_tree
        self.oplog = oplog
        self.integration = integration
        self.manifest = tree_manifest_of(config)
        self.manager = WorkspaceManager(
            repository=repository,
            scope_tree=scope_tree,
            oplog=oplog,
            manifest=self.manifest,
            integration_coordinator=integration,
            drain_background_writers=drain_background_writers,
            claims_enforce=config.claims_enforce,
        )
        self.retain_after_merge = config.retain_after_merge
        self._config = config
        self._root_checkout_subdir = root_checkout_subdir
        # 深度恢复结论（仅经恢复路径建立时非空，供日志与观测）
        self.recovery_report: WorkspaceRecoveryReport | None = None

    @property
    def root_checkout_dir(self) -> Path:
        """根检出落点：Graph run 为根目录，单会话为树目录内的子目录。"""
        if self._root_checkout_subdir is not None:
            return self.tree_dir / self._root_checkout_subdir
        return self.repository.root_dir

    @property
    def session_shaped(self) -> bool:
        """是否单会话形态（根检出在树目录内、原目录保持基线）。"""
        return self._root_checkout_subdir is not None

    def close(self) -> None:
        """释放检查点记录与作用域记录的连接（树运行时离场时调用）。"""
        self.checkpoints.close()
        self.ledger.close()

    async def initialize(self) -> None:
        """建立根作用域并持久化树配置；私有仓已存在时先核对配置一致再深度恢复。"""
        if self.repository.repo_dir.exists():
            # 恢复路径的配置须与建树时落盘值一致：动作携带的新配置
            # 不得静默改用另一份清单解释既有私有仓与集成线
            persisted = load_tree_config_from_dir(self.repository.tree_dir)
            if persisted is None:
                raise WorkspaceRecoveryError(
                    f"私有仓已存在而树配置缺失或不可读，拒绝恢复：{self.repository.tree_dir}"
                )
            if persisted != self._config:
                raise WorkspaceRecoveryError(
                    f"建区携带的树配置与建树时持久化值不一致，拒绝恢复：{self.repository.tree_dir}"
                )
            self.recovery_report = await rebuild_workspace_tree(
                repository=self.repository,
                scope_tree=self.scope_tree,
                integration=self.integration,
                manager=self.manager,
                checkpoints=self.checkpoints,
                oplog=self.oplog,
                ledger=self.ledger,
            )
            if self.recovery_report.degraded:
                logger.warning(
                    "工作区树 %s 深度恢复降级项：%s",
                    self.root_scope_id,
                    "；".join(self.recovery_report.degraded),
                )
            return
        persist_tree_config(self.repository.tree_dir, self._config)
        # 全新建树前清掉同根的残留记录行（上一棵树回收后留在表里的）；
        # 检查点行同删：其代次随新树从头起算，旧代行会跨代污染查询面
        await self.checkpoints.delete_for_tree(self.root_scope_id)
        await self.ledger.delete_for_tree()
        refs = await self.manager.initialize_root(
            scope_id=self.root_scope_id,
            root_workspace_dir=self.root_checkout_dir if self.session_shaped else None,
        )
        if self.session_shaped:
            # 单会话形态：集成线检出落在树目录内，原目录保持基线不动
            await self.integration.populate_checkout(self.root_checkout_dir, refs.integration_head)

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
