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

"""工作区管理器：作用域工作区的生命周期编排、物化与回收。

建区经私有仓完成检出与物化、记录登记激活，全程走三阶段操作日志；
集成前先落父侧与写者侧的未提交状态，再交集成协调器按两档判定并
入父树；废弃先把换代落账、再物理移除目标及后代工作区；释放把已
集成或已废弃的工作区裁剪掉、分支保留。内层 git 托管下，建区按内层线
快照恢复节点工作区自己的仓、终态提交后捕获内层快照、集成与回退把外层
线头与内层线的引用放进同一个事务移动、移除工作区前保住该代次的内层
快照、运行结束把内层线发布到用户仓。本模块不直接调 git，一切 git
操作经私有仓与集成协调器。
"""

from __future__ import annotations

import asyncio
import shutil
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    IntegrationLineRetracted,
    PrepareScopeWorkspace,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeWorkspacePrepared,
)
from workflow_controller.core.workspace.claims import (
    ClaimRejectedError,
    ClaimsRegistry,
)
from workflow_controller.core.workspace.gate import (
    GateState,
    QuiesceOutcome,
    ScopeGate,
)
from workflow_controller.core.workspace.inner_git import (
    CONFLICT_INNER_GIT,
    INNER_BASELINE_REF,
    INNER_LINE_REF,
    INNER_PUBLISHED_REF,
    PUBLISH_PENDING,
    PUBLISH_PUBLISHED,
    PUBLISH_SKIPPED,
    inner_scope_ref,
)
from workflow_controller.core.workspace.integration import (
    IntegrationConflict,
    IntegrationPlan,
    IntegrationSuccess,
    ReplayStep,
    WorkspaceTarget,
)
from workflow_controller.core.workspace.oplog import (
    OperationPhase,
    SagaOperation,
    operation_marker,
)
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    ROOT_SEED_REF,
    RootRefs,
)
from workflow_controller.core.workspace.scope_tree import (
    INITIAL_EPOCH,
    AbandonedScope,
    ScopeGateState,
    ScopeKind,
    ScopeState,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Sequence

    from workflow_controller.core.workspace.integration import IntegrationCoordinator
    from workflow_controller.core.workspace.manifest import WorkspaceManifest
    from workflow_controller.core.workspace.oplog import SagaOplog
    from workflow_controller.core.workspace.repository import (
        ScopeWorkspace,
        WorkspaceRepository,
    )
    from workflow_controller.core.workspace.scope_tree import ScopeRecord, ScopeTree

__all__ = [
    "RetractTarget",
    "ScopeQuiesceFailedError",
    "WorkspaceManager",
    "WorkspaceManagerError",
]

# 后台写进程排空钩子：入参为作用域标识
BackgroundDrainHook = Callable[[str], Awaitable[None]]
# 集成点检查点落账钩子：外层线头 → 内层快照的映射随引用发布写入检查点表
IntegrationRecorder = Callable[..., Awaitable[None]]


@dataclass(frozen=True)
class RetractTarget:
    """集成线回退的单个撤回目标：作用域与其建区基线提交。"""

    scope_id: str
    base_commit: str


@dataclass(frozen=True)
class _RetractionPlan:
    """一次集成线回退的失效集与保留者重放序。"""

    invalidated: list[ScopeRecord]
    preserved: list[ReplayStep]


class WorkspaceManagerError(RuntimeError):
    """工作区编排拒绝：状态、代次或能力不满足时显式失败。"""


class ScopeQuiesceFailedError(WorkspaceManagerError):
    """作用域闸门不可静止：操作未执行，按故障收尾。"""


class WorkspaceManager:
    """一棵作用域树的工作区编排入口。"""

    def __init__(
        self,
        *,
        repository: WorkspaceRepository,
        scope_tree: ScopeTree,
        oplog: SagaOplog,
        manifest: WorkspaceManifest,
        integration_coordinator: IntegrationCoordinator,
        drain_background_writers: BackgroundDrainHook | None = None,
        claims_enforce: bool = False,
        inner_git: bool = False,
    ) -> None:
        """装配编排所需的记录、日志、清单、协调器、排空钩子、claims 档位与内层 git 档位。"""
        self._repository = repository
        self._inner_git = inner_git
        self._integration_recorder: IntegrationRecorder | None = None
        self._tree = scope_tree
        self._oplog = oplog
        self._manifest = manifest
        self._coordinator = integration_coordinator
        self._drain_hook = drain_background_writers
        self._claims = ClaimsRegistry()
        self._claims_enforce = claims_enforce
        self._gates: dict[str, ScopeGate] = {}

    def bind_integration_recorder(self, recorder: IntegrationRecorder) -> None:
        """接入集成点检查点落账入口（树运行时装配后调用）。"""
        self._integration_recorder = recorder

    async def initialize_root(
        self,
        *,
        scope_id: str,
        owner_ref: str | None = None,
        root_workspace_dir: Path | None = None,
    ) -> RootRefs:
        """建立根作用域：导入基线、立根双引用并登记入记录。

        root_workspace_dir 显式指定根检出落点（默认根目录本身）：单会话
        树的原目录须保持基线不动，集成线检出落在树目录内的内部目录。
        """
        if self._inner_git:
            refs = await self._import_baseline_with_inner_git()
        else:
            refs = await self._repository.import_baseline(
                writer_local_pathspecs=self._manifest.git_writer_local_specs(),
            )
        await self._tree.create_root_scope(
            scope_id=scope_id,
            owner_ref=owner_ref,
            workspace_ref=(
                root_workspace_dir if root_workspace_dir is not None else self._repository.root_dir
            ).as_posix(),
            scope_base_commit=refs.seed_checkpoint,
            integration_base_commit=refs.integration_head,
        )
        return refs

    async def _import_baseline_with_inner_git(self) -> RootRefs:
        """文件基线之外单独导入内层基线；任一步失败都在根作用域记录落表之前，清树目录后上抛。"""
        try:
            refs = await self._repository.import_baseline(
                writer_local_pathspecs=self._manifest.git_writer_local_specs(),
                mirror_inner_git=False,
            )
            baseline = await self._repository.inner.import_baseline()
        except Exception:
            await asyncio.to_thread(shutil.rmtree, self._repository.tree_dir, ignore_errors=True)
            raise
        return RootRefs(
            seed_checkpoint=refs.seed_checkpoint,
            integration_head=refs.integration_head,
            inner_baseline=baseline,
        )

    async def prepare_scope_workspace(
        self, request: PrepareScopeWorkspace
    ) -> ScopeWorkspacePrepared:
        """建子工作区：父闸门内自父当前头检出、按策略物化并登记激活。"""
        parent = await self._require_scope(request.parent_scope_id)
        if request.spec.inherit_from is not None:
            raise WorkspaceManagerError("继承绑定建区尚未开放：先经检查点记录解析")
        if request.spec.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域须经初始化建立")
        if self._inner_git and parent.scope_kind is not ScopeKind.ROOT:
            raise WorkspaceManagerError(
                f"内层 git 托管本期只支持集成根下的节点作用域，不能在 {parent.scope_id} 下建区"
            )
        if parent.state is not ScopeState.ACTIVE:
            raise WorkspaceManagerError(
                f"父作用域非活动态不能建子：{parent.scope_id}（{parent.state.value}）"
            )
        existing = await self._tree.get_scope(request.scope_key)
        if existing is not None and existing.state is not ScopeState.DISCARDED:
            raise WorkspaceManagerError(f"作用域标识已被占用：{request.scope_key}")
        epoch = existing.scope_epoch if existing is not None else INITIAL_EPOCH
        workspace_scope_key = f"{request.scope_key}-e{epoch}" if epoch > 1 else request.scope_key

        claims = tuple(request.spec.claims)
        if claims and self._claims_enforce:
            conflicts = self._claims.conflicts_for(request.scope_key, claims)
            if conflicts:
                raise ClaimRejectedError(request.scope_key, claims, conflicts)

        inner_base: str | None = None
        async with self._quiesced(parent.scope_id):
            if parent.scope_kind is ScopeKind.ROOT:
                base = await self._repository.resolve_ref(ROOT_INTEGRATION_REF)
                materialize_from = await self._repository.resolve_ref(ROOT_SEED_REF)
                materialize_specs = self._manifest.git_materialize_specs()
                if self._inner_git:
                    inner_base = await self._repository.resolve_ref(INNER_LINE_REF)
                    if inner_base is None:
                        raise WorkspaceManagerError("内层线快照缺失，无法建区")
            else:
                base = await self._coordinator.commit_pending_state(
                    self._target_for(parent),
                    exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
                    message=f"parent state before preparing {request.scope_key}",
                )
                materialize_from = None
                materialize_specs = ()
            await self._oplog.begin(
                client_op_id=request.client_op_id,
                op_kind="prepare_scope_workspace",
                expected_old_head=base,
                scope_epoch=parent.scope_epoch,
                root_epoch=parent.root_epoch,
                metadata={
                    "scope_id": request.scope_key,
                    "parent_scope_id": parent.scope_id,
                    "branch": self._repository.scope_branch_for(workspace_scope_key),
                },
            )
            workspace = await self._create_workspace_guarded(
                workspace_scope_key=workspace_scope_key,
                base=base,
                materialize_from=materialize_from,
                materialize_specs=materialize_specs,
                client_op_id=request.client_op_id,
                workspace_dir=request.workspace_dir,
                inner_snapshot=inner_base,
            )
            await self._oplog.record_new_head(request.client_op_id, workspace.base_commit)
            if inner_base is not None:
                await self._repository.inner.update_refs(
                    [
                        f"update {self._scope_inner_ref(request.scope_key, epoch, 'base')} {inner_base}"
                    ]
                )
            workspace_ref = self._format_workspace_ref(workspace)
            if existing is not None:
                await self._tree.begin_attempt(
                    request.scope_key,
                    workspace_ref=workspace_ref,
                    scope_base_commit=workspace.base_commit,
                    integration_base_commit=base,
                )
                record = await self._tree.activate_scope(
                    request.scope_key,
                    workspace_ref=workspace_ref,
                    scope_base_commit=workspace.base_commit,
                )
            else:
                await self._tree.create_child_scope(
                    scope_id=request.scope_key,
                    parent_scope_id=parent.scope_id,
                    scope_kind=request.spec.scope_kind,
                    integration_base_commit=base,
                    owner_ref=request.spec.owner_ref,
                )
                record = await self._tree.activate_scope(
                    request.scope_key,
                    workspace_ref=workspace_ref,
                    scope_base_commit=workspace.base_commit,
                )
            await self._oplog.commit(
                request.client_op_id,
                result={"scope_base_commit": workspace.base_commit, "branch": workspace.branch},
            )
        self._claims.register(request.scope_key, claims)
        return ScopeWorkspacePrepared(
            scope_id=record.scope_id,
            scope_epoch=record.scope_epoch,
            base_commit=workspace.base_commit,
            integration_base_commit=base,
            workspace_path=workspace.path.as_posix(),
            inner_snapshot=inner_base,
        )

    async def integrate_scope(
        self, request: IntegrateScope
    ) -> ScopeIntegrated | ScopeIntegrationRejected:
        """串行集成：双侧闸门内先落各自未提交状态，再按两档判定并入父树。"""
        record = await self._require_scope(request.scope_id)
        if record.state is ScopeState.ACTIVE:
            record = await self._tree.set_state(record.scope_id, ScopeState.AWAITING_INTEGRATION)
        if record.state is not ScopeState.AWAITING_INTEGRATION:
            raise WorkspaceManagerError(
                f"作用域不在待集成态：{record.scope_id}（{record.state.value}）"
            )
        if record.parent_scope_id is None or record.integration_base_commit is None:
            raise WorkspaceManagerError(f"作用域缺少父引用或集成基线：{record.scope_id}")
        parent = await self._require_scope(record.parent_scope_id)
        integration_base_commit = record.integration_base_commit
        # 集成线回退推进了 root_epoch 时，若写者建区基线仍是当前集成头的祖先，
        # 说明其谱系未被撤回波及，照常以原基线放行；否则仍按旧根代次拒绝
        if record.root_epoch != self._tree.current_root_epoch:
            root_head = await self._repository.resolve_ref(ROOT_INTEGRATION_REF)
            if parent.scope_kind is not ScopeKind.ROOT or not await self._coordinator.is_ancestor(
                integration_base_commit, root_head
            ):
                await self._tree.require_baseline_current(record.scope_id)
        writer_target = self._target_for(record)
        parent_target = self._target_for(parent)
        message = f"integrate {record.scope_id}\n\n{operation_marker(request.client_op_id)}"

        async with (
            self._quiesced(record.scope_id),
            self._quiesced(parent.scope_id),
        ):
            writer_head = await self._coordinator.commit_pending_state(
                writer_target,
                exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
                message=f"scope {record.scope_id} terminal state",
            )
            parent_head = await self._coordinator.commit_pending_state(
                parent_target,
                exclude_pathspecs=self._parent_state_exclude_pathspecs(parent),
                message=f"parent state before integrating {record.scope_id}",
            )
            # 内层 git 托管：文件计划与内层线一并算定，两类冲突都在意图落盘之前判定
            inner_plan: IntegrationPlan | None = None
            inner_old = inner_new = ""
            if self._inner_git:
                planned = await self._plan_integration(
                    record=record,
                    parent=parent,
                    base_commit=integration_base_commit,
                    writer_head=writer_head,
                    parent_head=parent_head,
                )
                if isinstance(planned, IntegrationConflict):
                    await self._tree.set_state(record.scope_id, ScopeState.CONFLICTED)
                    self._claims.release(record.scope_id)
                    return ScopeIntegrationRejected(
                        scope_id=record.scope_id,
                        parent_scope_id=parent.scope_id,
                        conflict=planned,
                    )
                inner_plan, inner_old, inner_new = planned
            await self._oplog.begin(
                client_op_id=request.client_op_id,
                op_kind="integrate_scope",
                expected_old_head=parent_head,
                scope_epoch=record.scope_epoch,
                root_epoch=record.root_epoch,
                metadata={
                    "scope_id": record.scope_id,
                    "parent_scope_id": parent.scope_id,
                    "writer_head": writer_head,
                    "integration_base_commit": integration_base_commit,
                    **(
                        {"expected_inner_head": inner_old, "inner_snapshot": inner_new}
                        if self._inner_git
                        else {}
                    ),
                },
            )
            if inner_plan is not None:
                outcome = IntegrationSuccess(
                    new_head=await self._publish_integration(
                        inner_plan,
                        inner_old=inner_old,
                        inner_new=inner_new,
                        parent_head=parent_head,
                        message=message,
                    ),
                    integrated_paths=inner_plan.integrated_paths,
                )
            else:
                outcome = await self._coordinator.integrate_writer(
                    writer_scope_id=record.scope_id,
                    parent_scope_id=parent.scope_id,
                    base_commit=integration_base_commit,
                    writer_head=writer_head,
                    parent_head=parent_head,
                    parent_target=parent_target,
                    merge_pathspecs=self._manifest.git_diff_restriction_specs(),
                    commit_message=message,
                )
                if isinstance(outcome, IntegrationConflict):
                    await self._tree.set_state(record.scope_id, ScopeState.CONFLICTED)
                    await self._oplog.abandon(request.client_op_id)
                    self._claims.release(record.scope_id)
                    return ScopeIntegrationRejected(
                        scope_id=record.scope_id,
                        parent_scope_id=parent.scope_id,
                        conflict=outcome,
                    )
            await self._oplog.record_new_head(request.client_op_id, outcome.new_head)
            if inner_plan is not None:
                await self._settle_integration(
                    outcome.new_head, parent_head, inner_new, root_checkout=parent_target.path
                )
            await self._tree.set_state(record.scope_id, ScopeState.INTEGRATED)
            self._claims.release(record.scope_id)
            await self._oplog.commit(
                request.client_op_id,
                result={
                    "new_parent_head": outcome.new_head,
                    "integrated_paths": list(outcome.integrated_paths),
                },
            )
            return ScopeIntegrated(
                scope_id=record.scope_id,
                parent_scope_id=parent.scope_id,
                new_parent_head=outcome.new_head,
                integrated_paths=outcome.integrated_paths,
            )

    async def _plan_integration(
        self,
        *,
        record: ScopeRecord,
        parent: ScopeRecord,
        base_commit: str,
        writer_head: str,
        parent_head: str,
    ) -> IntegrationConflict | tuple[IntegrationPlan, str, str]:
        """集成的只读计划：外层文件计划与内层线的旧、新快照。

        文件冲突直接返回。内层按单写者规则定线；写者改了内层 git 而建区时的
        状态不等于当前内层线（并行写者都改了）时，返回没有冲突路径的内层冲突。
        """
        file_plan = await self._coordinator.plan_writer_integration(
            writer_scope_id=record.scope_id,
            parent_scope_id=parent.scope_id,
            base_commit=base_commit,
            writer_head=writer_head,
            parent_head=parent_head,
            merge_pathspecs=self._manifest.git_diff_restriction_specs(),
        )
        if isinstance(file_plan, IntegrationConflict):
            return file_plan
        scope_base, scope_head = await self._scope_snapshots(record.scope_id)
        old_line = await self._repository.resolve_ref(INNER_LINE_REF)
        if old_line is None:
            raise WorkspaceManagerError(f"内层线快照缺失，无法集成：{record.scope_id}")
        new_line = await self._takeover(scope_base, scope_head, old_line)
        if new_line is None:
            return IntegrationConflict(
                conflict_paths=(),
                writer_scope_id=record.scope_id,
                parent_scope_id=parent.scope_id,
                base_commit=base_commit,
                writer_head=writer_head,
                parent_head=parent_head,
                conflict_kind=CONFLICT_INNER_GIT,
            )
        return file_plan, old_line, new_line

    async def _publish_integration(
        self,
        plan: IntegrationPlan,
        *,
        inner_old: str,
        inner_new: str,
        parent_head: str,
        message: str,
    ) -> str:
        """发布集成：外层集成提交只构造对象，两条线的引用放进同一个事务移动；返回新外层线头。"""
        outer_head = (
            parent_head
            if plan.merged_tree is None
            else await self._coordinator.build_commit(
                tree=plan.merged_tree, parents=[parent_head], message=message
            )
        )
        await self._move_lines(
            outer_head=outer_head,
            outer_old=parent_head,
            inner_line=inner_new,
            inner_old=inner_old,
        )
        return outer_head

    async def _move_lines(
        self, *, outer_head: str, outer_old: str, inner_line: str, inner_old: str
    ) -> None:
        """把外层线头与内层线移到各自的目标：同一事务，崩溃不留单边。

        已是目标值的引用跳过（补账重放），仍取旧值的才移动，出现第三方值即报告分叉。
        """
        script: list[str] = []
        for ref, new, old in (
            (ROOT_INTEGRATION_REF, outer_head, outer_old),
            (INNER_LINE_REF, inner_line, inner_old),
        ):
            current = await self._repository.resolve_ref(ref)
            if current == new:
                continue
            if current != (old or None):
                raise WorkspaceManagerError(f"引用 {ref} 出现第三方值（{current}），停止发布")
            script.append(f"update {ref} {new} {old}" if old else f"create {ref} {new}")
        if script:
            await self._repository.inner.update_refs(script)

    async def _settle_integration(
        self, outer_head: str, parent_head: str, inner_line: str, *, root_checkout: Path
    ) -> None:
        """引用发布之后的幂等收尾：根检出同步与集成点检查点行（正常流程与崩溃补账共用）。"""
        if outer_head != parent_head:
            await self._coordinator.advance_root_checkout(root_checkout, outer_head)
        await self._record_integration_checkpoint(
            outer_head=outer_head, inner_snapshot=inner_line, status="ok"
        )

    async def _record_integration_checkpoint(
        self, *, outer_head: str, inner_snapshot: str, status: str
    ) -> None:
        """落集成点检查点行（经树运行时注入的入口；未注入时跳过，如纯管理器装配）。"""
        if self._integration_recorder is not None:
            await self._integration_recorder(
                outer_head=outer_head, inner_snapshot=inner_snapshot, status=status
            )

    async def _scope_snapshots(self, scope_id: str) -> tuple[str, str]:
        """作用域当前代次的建区与终态内层快照；缺任一即报错。"""
        record = await self._require_scope(scope_id)
        scope_base = await self._scope_inner_snapshot(record, "base")
        scope_head = await self._scope_inner_snapshot(record, "head")
        if scope_base is None or scope_head is None:
            raise WorkspaceManagerError(f"作用域缺少内层 git 快照：{scope_id}")
        return scope_base, scope_head

    async def _scope_inner_snapshot(self, record: ScopeRecord, tail: str) -> str | None:
        """取作用域某代次的内层快照：base 是建区时据以恢复的快照，head 是最新的快照；未登记返回 None。"""
        ref = inner_scope_ref(
            self._repository.escape_scope_key(record.scope_id), record.scope_epoch, tail
        )
        return await self._repository.resolve_ref(ref)

    def _scope_inner_ref(self, scope_id: str, epoch: int, tail: str) -> str:
        """作用域某代次的内层快照引用名（base 或 head）。"""
        return inner_scope_ref(self._repository.escape_scope_key(scope_id), epoch, tail)

    async def _takeover(self, scope_base: str, scope_head: str, line: str) -> str | None:
        """单写者规则：写者没改内层 git 返回当前线；改了且建区时的状态等于当前线，返回写者的终态快照。

        写者改了内层 git 而建区时的状态不等于当前线，说明并行写者都改了：返回 None。
        """
        if await self._same_inner_state(scope_head, scope_base):
            return line
        if await self._same_inner_state(scope_base, line):
            return scope_head
        return None

    async def _same_inner_state(self, left: str, right: str) -> bool:
        """两个内层快照的 HEAD 与分支、标签是否一致。"""
        if left == right:
            return True
        manifest = self._repository.inner.manifest
        return (await manifest(left)).key == (await manifest(right)).key

    async def retract_integration_line(
        self,
        *,
        targets: Sequence[RetractTarget],
        expected_root_epoch: int,
        client_op_id: str,
    ) -> IntegrationLineRetracted:
        """已合并回滚的集成线多目标回退：先校验后 reset，保留者按原集成序重放。

        回退点取线上有集成提交的各目标建区基线在首父链上的最早者——通过
        但未改动文件的目标线上无成果可撤，不参与回退点；目标集全部如此时
        线与根检出不动、root epoch 不推进。逐目标过全部校验条件（在册、
        根直接写者、已集成/已释放、提交在当前线上、是当前集成头的严格祖
        先、区间不含自建路径变更、根检出干净；空集成目标免线位置与区间
        校验），任一不满足即拒绝——根头、根工作树、根代次与记录零变化；
        根检出干净在闸门排空后复核，受理后到达的写入不被 reset 丢弃、
        同样须先经集成落账。失效集 = 目标集 ∪ 基线谱系含任一目标集成提交
        的写者（含基于失效基线的活动写者）；保留者中最晚一条集成提交晚于
        回退点的按原集成序重放（preserved 只列被重放者，空集成与回退点之
        前的保留者不在内）；重放链先在对象库内构造、记新头后再推进引用与
        根检出（落点取根记录的检出引用），根代次只随线动、失效作用域废
        弃随后落账、操作日志落定。
        """
        root_id = self._tree.root_scope_id
        if root_id is None:
            raise WorkspaceManagerError("作用域树尚未建立根作用域")
        if not targets:
            raise WorkspaceManagerError("撤回目标集为空（非法输入）")
        scope_ids = [target.scope_id for target in targets]
        if len(set(scope_ids)) != len(scope_ids):
            raise WorkspaceManagerError("撤回目标集含重复作用域（非法输入）")
        canonical = sorted([target.scope_id, target.base_commit] for target in targets)
        existing = await self._oplog.get(client_op_id)
        if existing is not None and existing.phase is not OperationPhase.ABANDONED:
            # 已放弃的意图未生效：同号同参重开为新尝试，不按缓存回执
            return self._retract_cached_or_reject(
                existing,
                canonical_targets=canonical,
                expected_root_epoch=expected_root_epoch,
            )
        await self._tree.require_root_epoch(expected_root_epoch)
        current_head = await self._repository.resolve_ref(ROOT_INTEGRATION_REF)
        if current_head is None:
            raise WorkspaceManagerError("集成线引用缺失，无法回退")
        # 线事实一次解析共享：集成序（含各作用域的集成提交）与首父链
        order_pairs = await self._coordinator.line_integration_order(current_head)
        line_chain = await self._coordinator.first_parent_commits(current_head)
        line_integrated_scopes = {scope_id for scope_id, _commit in order_pairs}
        root = await self._require_scope(root_id)
        root_checkout = self._target_for(root).path
        if not await self._coordinator.root_status_clean(
            root_checkout, self._manifest.git_line_commit_exclude_specs()
        ):
            raise WorkspaceManagerError("根检出存在未提交变化，先经集成落账再回退")
        for target in targets:
            await self._validate_retract_target(
                target, current_head, line_chain, line_integrated_scopes
            )
        retract_bases = [
            target.base_commit for target in targets if target.scope_id in line_integrated_scopes
        ]
        retract_commit = current_head
        if retract_bases:
            earliest = await self._coordinator.earliest_line_commit(current_head, retract_bases)
            if earliest is None:
                raise WorkspaceManagerError("撤回目标不在当前集成线上，无法定回退点")
            retract_commit = earliest
        plan = await self._plan_retraction(scope_ids, order_pairs, retract_commit)
        async with self._quiesced(root_id):
            # 闸门内复核：头与根代次仍与校验时一致，否则按分叉拒绝
            if await self._repository.resolve_ref(ROOT_INTEGRATION_REF) != current_head:
                raise WorkspaceManagerError("集成头在受理后发生变化，回退拒绝（分叉）")
            await self._tree.require_root_epoch(expected_root_epoch)
            # 根检出干净在排空后复核：排空只等后台写者到达可暂停点，其已
            # 写内容留在盘上，reset 会直接丢弃——受理与进闸之间到达的写
            # 入同样须先经集成落账
            if not await self._coordinator.root_status_clean(
                root_checkout, self._manifest.git_line_commit_exclude_specs()
            ):
                raise WorkspaceManagerError("根检出存在未提交变化，先经集成落账再回退")
            # 内层 git 托管：回退后的内层线先算定，保留者依赖被回滚节点的提交时在任何改动之前拒绝
            inner_old = inner_new = ""
            if self._inner_git:
                inner_old, inner_new = await self._plan_inner_retraction(
                    targets=targets,
                    plan=plan,
                    retract_commit=retract_commit,
                    current_head=current_head,
                )
            await self._oplog.begin(
                client_op_id=client_op_id,
                op_kind="retract_integration_line",
                expected_old_head=current_head,
                scope_epoch=root.scope_epoch,
                root_epoch=expected_root_epoch,
                metadata={
                    "targets": canonical,
                    "target_commit": retract_commit,
                    "invalidated": [item.scope_id for item in plan.invalidated],
                    "preserved": [step.scope_id for step in plan.preserved],
                    **(
                        {"expected_inner_head": inner_old, "inner_snapshot": inner_new}
                        if self._inner_git
                        else {}
                    ),
                },
            )
            try:
                new_head = await self._coordinator.retract_line_to(
                    target_commit=retract_commit,
                    replay=plan.preserved,
                    merge_pathspecs=self._manifest.git_diff_restriction_specs(),
                    client_op_id=client_op_id,
                )
            except Exception:
                # 新线只在对象库内构造、引用未动：意图当场放弃，同操作号可重试；
                # 留着 prepared 意图会让重试被「未完成」挡到下次深度恢复
                await self._oplog.abandon(client_op_id)
                raise
            await self._oplog.record_new_head(client_op_id, new_head)
            if self._inner_git:
                await self._move_lines(
                    outer_head=new_head,
                    outer_old=current_head,
                    inner_line=inner_new,
                    inner_old=inner_old,
                )
            await self._coordinator.advance_root_checkout(root_checkout, new_head)
            # 根代次只随线动：线未动（目标集全为空集成）时不推进，
            # 活动写者基线仍属当前代次、集成不被旧代次拒绝
            if new_head != current_head:
                new_root_epoch = await self._tree.advance_root_epoch(
                    expected_root_epoch=expected_root_epoch
                )
            else:
                new_root_epoch = expected_root_epoch
            abandoned: list[tuple[str, int]] = []
            for record in plan.invalidated:
                for item in await self._abandon_scope_physically(record):
                    abandoned.append((item.scope_id, item.new_scope_epoch))
            if self._inner_git:
                await self._record_integration_checkpoint(
                    outer_head=new_head, inner_snapshot=inner_new, status="retracted"
                )
            result = IntegrationLineRetracted(
                new_root_head=new_head,
                new_root_epoch=new_root_epoch,
                target_commit=retract_commit,
                invalidated=tuple(abandoned),
                preserved=tuple(step.scope_id for step in plan.preserved),
            )
            await self._oplog.commit(
                client_op_id,
                result={
                    "new_root_head": new_head,
                    "new_root_epoch": new_root_epoch,
                    "target_commit": retract_commit,
                    "invalidated": abandoned,
                    "preserved": list(result.preserved),
                },
            )
        return result

    def _retract_cached_or_reject(
        self,
        existing: SagaOperation,
        *,
        canonical_targets: list[list[str]],
        expected_root_epoch: int,
    ) -> IntegrationLineRetracted:
        """同操作号重放：已收尾按参数一致（规范形目标集）返回原结果，其余显式拒绝。"""
        metadata = existing.metadata
        consistent = (
            existing.op_kind == "retract_integration_line"
            and metadata.get("targets") == canonical_targets
            and existing.root_epoch == expected_root_epoch
        )
        if not consistent:
            raise WorkspaceManagerError(f"操作号已绑定不同的回退请求：{existing.client_op_id}")
        if existing.phase is not OperationPhase.COMMITTED:
            raise WorkspaceManagerError(
                f"回退操作未收尾（{existing.phase.value}），须经崩溃恢复核对后重试"
            )
        payload = existing.result
        if not isinstance(payload, dict):
            raise WorkspaceManagerError(f"已收尾回退缺少结果账：{existing.client_op_id}")
        return IntegrationLineRetracted(
            new_root_head=str(payload["new_root_head"]),
            new_root_epoch=int(payload["new_root_epoch"]),
            target_commit=str(payload["target_commit"]),
            invalidated=tuple((str(i[0]), int(i[1])) for i in payload.get("invalidated", ())),
            preserved=tuple(str(i) for i in payload.get("preserved", ())),
        )

    async def _validate_retract_target(
        self,
        target: RetractTarget,
        current_head: str,
        line_chain: set[str],
        line_integrated_scopes: set[str],
    ) -> None:
        """单个撤回目标校验：在册、属当前集成线、是当前头祖先、区间无自建变更。

        全部为只读判定——任一不满足时本次回退零改动（校验先于闸门与
        一切落账）。通过但未改动文件的目标在集成线上没有集成提交，免
        线位置与区间校验（其建区基线不作为回退点）。
        """
        target_scope_id = target.scope_id
        target_commit = target.base_commit
        record = await self._require_scope(target_scope_id)
        if record.parent_scope_id != self._tree.root_scope_id:
            raise WorkspaceManagerError(f"回退目标必须是集成线的直接写者：{target_scope_id}")
        if record.state not in (ScopeState.INTEGRATED, ScopeState.RELEASED):
            raise WorkspaceManagerError(
                f"回退目标未集成：{target_scope_id}（{record.state.value}）"
            )
        if not await self._coordinator.commit_exists(target_commit):
            raise WorkspaceManagerError(f"回退目标提交不存在于私有仓：{target_commit}")
        if target_scope_id not in line_integrated_scopes:
            # 线上无集成提交按空集成处理，须以分支事实核对（防解析错位）
            await self._verify_empty_integration(record)
            return
        if target_commit not in line_chain:
            raise WorkspaceManagerError(f"回退目标不属于当前集成线：{target_commit}")
        if target_commit == current_head or not await self._coordinator.is_ancestor(
            target_commit, current_head
        ):
            raise WorkspaceManagerError(f"回退目标不是当前集成头的（严格）祖先：{target_commit}")
        dirty_paths = await self._coordinator.changed_paths(
            target_commit,
            current_head,
            self._manifest.git_writer_local_specs(),
        )
        if dirty_paths:
            raise WorkspaceManagerError(
                f"回退区间含自建路径变更，拒绝回退：{sorted(dirty_paths)[:5]}"
            )

    async def _plan_retraction(
        self,
        target_scope_ids: Sequence[str],
        order_pairs: Sequence[tuple[str, str]],
        retract_commit: str,
    ) -> _RetractionPlan:
        """失效集计算（谱系判据）与保留者重放序解析。

        谱系基准是各撤回目标的集成提交（其成果进入集成线的那个提交，自
        线历史解析，同目标多次集成取最早），不是回退点——回退点只定线
        回退到哪。已集成写者的建区基线祖先链含任一目标集成提交即失效重
        跑；不含则保留，重放判据取其最晚一条集成提交（同目标多次集成、
        回退点居中时最早一条不代表线上现状）——最晚集成提交严格晚于回
        退点的按原集成序重放，其余（回退点之前的集成、线上无集成提交的
        空集成）原样保留不重放；基于失效基线的活动写者一并废弃。
        """
        root_id = self._tree.root_scope_id or ""
        target_set = set(target_scope_ids)
        invalidated: list[ScopeRecord] = []
        preserved: list[ReplayStep] = []
        order = {scope_id: index for index, (scope_id, _commit) in enumerate(order_pairs)}
        integration_commits: dict[str, str] = {}
        for scope_id, commit in order_pairs:
            # 集成序按时间正序，持续覆盖即取最晚一条（重放判据用）
            integration_commits[scope_id] = commit
        pivots: dict[str, str] = {}
        for scope_id, commit in order_pairs:
            if scope_id in target_set and scope_id not in pivots:
                pivots[scope_id] = commit
        for record in await self._tree.list_all_scopes():
            if record.parent_scope_id != root_id or record.scope_id in target_set:
                continue
            if record.scope_kind is not ScopeKind.MAIN_WRITER:
                continue
            base = record.integration_base_commit or ""
            consumed = bool(base) and await self._consumed_by_any_target(pivots.values(), base)
            if record.state in (ScopeState.INTEGRATED, ScopeState.RELEASED):
                if consumed:
                    invalidated.append(record)
                else:
                    # 保留者只需重放被回退撤下的集成：最晚集成提交不晚于
                    # 回退点的（历史原样在线）不重放；线上无集成提交的空
                    # 集成保留者原样保留
                    integration = integration_commits.get(record.scope_id)
                    if integration is None:
                        await self._verify_empty_integration(record)
                    elif not await self._coordinator.is_ancestor(integration, retract_commit):
                        preserved.append(await self._replay_step(record))
            elif record.state in (ScopeState.ACTIVE, ScopeState.AWAITING_INTEGRATION) and consumed:
                invalidated.append(record)
        target_records = [await self._require_scope(scope_id) for scope_id in target_scope_ids]
        preserved.sort(key=lambda step: order[step.scope_id])
        return _RetractionPlan(
            invalidated=[*target_records, *invalidated],
            preserved=preserved,
        )

    async def _consumed_by_any_target(self, pivots: Iterable[str], base_commit: str) -> bool:
        """基线谱系是否含任一撤回目标的集成提交（谱系判据）。"""
        for pivot in pivots:
            if await self._coordinator.is_ancestor(pivot, base_commit):
                return True
        return False

    async def _verify_empty_integration(self, record: ScopeRecord) -> None:
        """核对线上无集成提交的作用域确为空集成。

        集成序解析依赖提交信息前缀；分支对建区基线仍带集成路径变更而
        线上无集成提交时说明解析错位，显式拒绝而非静默按空集成跳过。
        """
        if not record.workspace_ref or not record.integration_base_commit:
            raise WorkspaceManagerError(f"作用域缺少工作区或基线引用：{record.scope_id}")
        _path, branch = self._parse_workspace_ref(record.workspace_ref)
        head = await self._repository.resolve_ref(f"refs/heads/{branch}") if branch else None
        if head is None:
            raise WorkspaceManagerError(f"作用域分支缺失，无法核对空集成：{record.scope_id}")
        changed = await self._coordinator.changed_paths(
            record.integration_base_commit,
            head,
            self._manifest.git_diff_restriction_specs(),
        )
        if changed:
            raise WorkspaceManagerError(
                f"线上无集成提交但作用域分支带集成路径变更：{record.scope_id}"
            )

    async def _replay_step(self, record: ScopeRecord) -> ReplayStep:
        """把一个保留写者解析为重放步：分支头存在且在册可解析。"""
        if not record.workspace_ref:
            raise WorkspaceManagerError(f"保留写者缺少工作区引用：{record.scope_id}")
        _path, branch = self._parse_workspace_ref(record.workspace_ref)
        head = await self._repository.resolve_ref(f"refs/heads/{branch}") if branch else None
        if head is None:
            raise WorkspaceManagerError(
                f"保留写者分支缺失，对不上账：{record.scope_id}（{branch}）"
            )
        return ReplayStep(
            scope_id=record.scope_id,
            base_commit=record.integration_base_commit or "",
            head_commit=head,
        )

    async def _plan_inner_retraction(
        self,
        *,
        targets: Sequence[RetractTarget],
        plan: _RetractionPlan,
        retract_commit: str,
        current_head: str,
    ) -> tuple[str, str]:
        """已合并回滚的内层线：返回 (旧内层线快照, 回退后的内层线快照)。

        外层线不动时内层线也不动。否则自回退点所属目标的建区快照起，保留者
        按原集成序逐个套用单写者规则；保留者改了内层 git 而建区时的状态不等于
        当前内层线（建立在被回滚节点的提交之上）即拒绝整个回退。
        """
        old_line = await self._repository.resolve_ref(INNER_LINE_REF)
        if old_line is None:
            raise WorkspaceManagerError("内层线快照缺失，无法回退")
        if retract_commit == current_head:
            return old_line, old_line
        point_scope = next(
            (target.scope_id for target in targets if target.base_commit == retract_commit), None
        )
        if point_scope is None:
            raise WorkspaceManagerError("回退点不属于任何撤回目标，无法定内层回退点")
        point = await self._require_scope(point_scope)
        line = await self._scope_inner_snapshot(point, "base")
        if line is None:
            raise WorkspaceManagerError(f"回退点缺少内层 git 快照：{point_scope}")
        for step in plan.preserved:
            scope_base, scope_head = await self._scope_snapshots(step.scope_id)
            takeover = await self._takeover(scope_base, scope_head, line)
            if takeover is None:
                raise WorkspaceManagerError(
                    f"保留者 {step.scope_id} 的内层 git 建立在被回滚节点的提交之上，"
                    "无法换序重放（可将其一并纳入回滚目标，或改为从头运行）"
                )
            line = takeover
        return old_line, line

    async def commit_scope_terminal(self, scope_id: str) -> tuple[str, str]:
        """闸门内提交作用域未提交状态为终态执行态，返回提交与分支。

        单步 git 提交自身原子，崩溃间隙只产生孤儿提交、无账可错位，
        不入操作日志；检查点行由调用方在其后落账。
        """
        return await self.commit_scope_state(scope_id, message=f"scope {scope_id} terminal state")

    async def commit_scope_state(self, scope_id: str, *, message: str) -> tuple[str, str]:
        """闸门内提交作用域当前文件态：不入检查点的路径不落提交。

        返回提交与分支；检查点行由调用方在其后落账。
        """
        record = await self._require_scope(scope_id)
        if record.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域无终态执行态提交")
        if record.state is not ScopeState.ACTIVE:
            raise WorkspaceManagerError(
                f"作用域非活动态不能提交状态：{scope_id}（{record.state.value}）"
            )
        path, branch = self._require_workspace(record)
        writer_target = self._target_for(record)
        async with self._quiesced(scope_id):
            commit = await self._coordinator.commit_pending_state(
                writer_target,
                exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
                message=message,
            )
            if self._inner_git:
                # 内层快照紧跟外层提交：检查点行由调用方在其后落账
                snapshot = await self._repository.inner.capture(
                    path / ".git",
                    work_tree=path,
                    label=f"{scope_id} terminal e{record.scope_epoch}",
                )
                await self._repository.inner.update_refs(
                    [
                        f"update {self._scope_inner_ref(scope_id, record.scope_epoch, 'head')} {snapshot}"
                    ]
                )
        return commit, branch

    async def abandon_scope(self, request: AbandonScope) -> ScopeAbandoned:
        """废弃作用域及后代：记录各自换代一次并落表，随后移除工作区。

        目标已被同一操作号废弃在预期代次的下一代，说明同一请求在崩溃前
        已经换代、回执未达：按原结果回执，不再换代。操作号不同即他者先行
        废弃，照旧按代次不符拒绝。
        """
        target = await self._require_scope(request.scope_id)
        if target.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域不可废弃")
        replayed = (
            target.state is ScopeState.DISCARDED
            and target.abandon_op_id == request.client_op_id
            and target.scope_epoch == request.expected_scope_epoch + 1
        )
        abandoned = (
            await self._replayed_abandonment(target)
            if replayed
            else await self._abandon_scope_physically(
                await self._tree.require_scope_epoch(
                    request.scope_id, request.expected_scope_epoch
                ),
                abandon_op_id=request.client_op_id,
            )
        )
        return ScopeAbandoned(
            scope_id=request.scope_id,
            new_scope_epoch=abandoned[0].new_scope_epoch,
            abandoned_descendants=tuple(
                (item.scope_id, item.new_scope_epoch) for item in abandoned[1:]
            ),
        )

    async def _replayed_abandonment(self, target: ScopeRecord) -> list[AbandonedScope]:
        """废弃请求重放的回执素材：目标与已废弃的后代各取当前代次。"""
        abandoned = [AbandonedScope(scope_id=target.scope_id, new_scope_epoch=target.scope_epoch)]
        abandoned.extend(
            AbandonedScope(scope_id=record.scope_id, new_scope_epoch=record.scope_epoch)
            for record in await self._tree.list_descendants(target.scope_id)
            if record.state is ScopeState.DISCARDED
        )
        return abandoned

    async def _abandon_scope_physically(
        self, target: ScopeRecord, *, abandon_op_id: str | None = None
    ) -> list[AbandonedScope]:
        """记录各自换代一次并落表，随后才移除目标及后代工作区。"""
        abandoned = await self._tree.abandon_scope(
            target.scope_id, expected_scope_epoch=target.scope_epoch, abandon_op_id=abandon_op_id
        )
        for item in abandoned:
            self._claims.release(item.scope_id)
        for record in (target, *await self._tree.list_descendants(target.scope_id)):
            await self._release_workspace_if_present(record)
        return abandoned

    async def _release_workspace_if_present(self, record: ScopeRecord) -> None:
        """作用域的工作区仍在盘则移除（分支保留）；没有工作区引用则跳过。"""
        path, _branch = self._workspace_path(record)
        if path is not None and path.exists():
            await self.remove_workspace(record)

    async def remove_workspace(self, record: ScopeRecord) -> None:
        """按记录移除作用域工作区。

        worktree 形态连登记元数据一并移除；普通目录形态（内层 git 托管）先保住
        工作区所属代次的内层快照，再删目录。已废弃的行代次已经换代，盘上的
        工作区属于上一代。
        """
        path, _branch = self._workspace_path(record)
        if path is None:
            return
        if not self._inner_git:
            await self._coordinator.release_worktree(path)
            return
        if path.exists():
            epoch = (
                record.scope_epoch - 1
                if record.state is ScopeState.DISCARDED
                else record.scope_epoch
            )
            await self._capture_before_removal(record.scope_id, epoch, path)
        await self._repository.remove_workspace_dir(path)

    async def _capture_before_removal(self, scope_id: str, epoch: int, path: Path) -> None:
        """移除工作区前保住该代次的内层 git：尚无快照且工作区里有仓时补捕获一次。

        快照引用永不删除，就是回滚备份，被撤销的提交可据此找回。
        """
        head_ref = self._scope_inner_ref(scope_id, epoch, "head")
        git_dir = path / ".git"
        if await self._repository.resolve_ref(head_ref) is not None or not git_dir.exists():
            return
        snapshot = await self._repository.inner.capture(
            git_dir, work_tree=path, label=f"{scope_id} backup e{epoch}"
        )
        await self._repository.inner.update_refs([f"update {head_ref} {snapshot}"])

    def _workspace_path(self, record: ScopeRecord) -> tuple[Path | None, str]:
        """解码行的工作区引用「路径|分支」；没有引用返回 (None, 空串)。"""
        if record.workspace_ref is None:
            return None, ""
        return self._parse_workspace_ref(record.workspace_ref)

    async def release_scope(self, scope_id: str) -> ScopeRecord:
        """回收工作区：已集成者记录先转已释放并落表，随后裁剪工作树，分支保留。"""
        record = await self._require_scope(scope_id)
        if record.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域不可释放")
        if record.state not in (ScopeState.INTEGRATED, ScopeState.DISCARDED):
            raise WorkspaceManagerError(
                f"作用域当前状态不可释放：{record.scope_id}（{record.state.value}）"
            )
        if record.state is ScopeState.INTEGRATED:
            record = await self._tree.set_state(scope_id, ScopeState.RELEASED)
        await self._release_workspace_if_present(record)
        self._claims.release(scope_id)
        return record

    async def get_scope(self, scope_id: str) -> ScopeRecord | None:
        """查询作用域记录行。"""
        return await self._tree.get_scope(scope_id)

    def restore_claims(self, scope_id: str, claims: tuple[str, ...]) -> None:
        """崩溃恢复后补登记作用域的声明写路径（出生声明的记录重建）。"""
        if claims:
            self._claims.register(scope_id, claims)

    async def complete_integration_ledger(self, operation: SagaOperation) -> None:
        """集成的崩溃补账：集成已生效的作用域行转已集成。

        只在操作日志按父作用域引用核对通过后调用；行已是已集成或已
        释放即崩溃前已落账，跳过。行与操作对不上（作用域不在记录内、
        代次不符或不在待集成态）显式失败。
        """
        if operation.op_kind != "integrate_scope":
            raise WorkspaceManagerError(f"非集成操作：{operation.client_op_id}")
        scope_id = str(operation.metadata.get("scope_id"))
        record = await self._tree.get_scope(scope_id)
        if record is None or record.scope_epoch != operation.scope_epoch:
            raise WorkspaceManagerError(f"集成操作与作用域账对不上账：{operation.client_op_id}")
        if record.state in (ScopeState.INTEGRATED, ScopeState.RELEASED):
            return
        if record.state is not ScopeState.AWAITING_INTEGRATION:
            raise WorkspaceManagerError(
                f"集成已生效但作用域不在待集成态：{scope_id}（{record.state.value}）"
            )
        self._claims.release(scope_id)
        await self._tree.set_state(scope_id, ScopeState.INTEGRATED)
        if self._inner_git:
            # 两条线的引用已在同一事务里落定：补根检出同步与集成点检查点行
            root = await self._require_scope(str(self._tree.root_scope_id))
            await self._settle_integration(
                operation.actual_new_head or "",
                operation.expected_old_head,
                self._inner_snapshot_of_operation(operation),
                root_checkout=self._target_for(root).path,
            )

    def _inner_snapshot_of_operation(self, operation: SagaOperation) -> str:
        """集成与集成线回退操作记下的内层线新快照。"""
        snapshot = str(operation.metadata.get("inner_snapshot") or "")
        if not snapshot:
            raise WorkspaceManagerError(f"操作缺少内层快照记录：{operation.client_op_id}")
        return snapshot

    async def complete_retraction_ledger(self, operation: SagaOperation) -> None:
        """集成线回退的崩溃补账：根检出重同步、根代次推进与失效废弃按已生效事实补齐。

        只在引用推进确认后调用（操作处于已写阶段）；各步幂等——根代
        次已推进到目标值或失效作用域已废弃时跳过，收尾结果按操作账
        重建。引用推进与根检出同步是两步，崩溃可能停在「引用已新、
        检出仍旧」的中间态：补账先把检出幂等重同步到已生效新头再补
        账，否则下一次根侧状态提交会把旧线内容当未提交变化落回线上，
        静默撤销回退。
        """
        if operation.op_kind != "retract_integration_line":
            raise WorkspaceManagerError(f"非集成线回退操作：{operation.client_op_id}")
        new_head = operation.actual_new_head
        if new_head is None:
            raise WorkspaceManagerError(f"回退操作未记实际新头：{operation.client_op_id}")
        root_id = self._tree.root_scope_id
        if root_id is None:
            raise WorkspaceManagerError(f"作用域树尚未建立根作用域：{operation.client_op_id}")
        root_checkout = self._target_for(await self._require_scope(root_id)).path
        inner_snapshot = ""
        if self._inner_git:
            # 回退先记新头、后发布事务：停在中间态时把两条线一并移到已记新头
            inner_snapshot = self._inner_snapshot_of_operation(operation)
            await self._move_lines(
                outer_head=new_head,
                outer_old=operation.expected_old_head,
                inner_line=inner_snapshot,
                inner_old=str(operation.metadata.get("expected_inner_head") or ""),
            )
        await self._coordinator.advance_root_checkout(root_checkout, new_head)
        # 线未动（已记新头即旧头）的回退不推进根代次；根行已是推进后的代次即已补账
        line_moved = new_head != operation.expected_old_head
        if line_moved:
            current = self._tree.current_root_epoch
            if current == operation.root_epoch:
                await self._tree.advance_root_epoch(expected_root_epoch=operation.root_epoch)
            elif current != operation.root_epoch + 1:
                raise WorkspaceManagerError(
                    f"根代次与回退操作对不上账：{operation.client_op_id}（current={current}）"
                )
        # 收尾结果须列全失效集：编排层按回执里的作用域清单落失效账，重放时读的就是它
        abandoned: list[tuple[str, int]] = []
        for scope_id in operation.metadata.get("invalidated", ()):
            record = await self._tree.get_scope(str(scope_id))
            if record is None:
                continue  # 不在记录内
            if record.state is ScopeState.DISCARDED:
                abandoned.append((record.scope_id, record.scope_epoch))  # 崩溃前已废弃过
                continue
            items = await self._abandon_scope_physically(record)
            for item in items:
                abandoned.append((item.scope_id, item.new_scope_epoch))
        if self._inner_git:
            await self._record_integration_checkpoint(
                outer_head=new_head, inner_snapshot=inner_snapshot, status="retracted"
            )
        await self._oplog.commit(
            operation.client_op_id,
            result={
                "new_root_head": new_head,
                "new_root_epoch": operation.root_epoch + 1 if line_moved else operation.root_epoch,
                "target_commit": operation.metadata.get("target_commit"),
                "invalidated": abandoned,
                "preserved": list(operation.metadata.get("preserved", ())),
            },
        )

    async def list_scopes(self) -> list[ScopeRecord]:
        """全部作用域记录行（根起深度优先）。"""
        return await self._tree.list_all_scopes()

    async def current_integration_head(self) -> str | None:
        """当前集成线头；引用缺失返回 None。"""
        return await self._repository.resolve_ref(ROOT_INTEGRATION_REF)

    async def publish_inner_git(self) -> str:
        """把内层线发布到用户仓，返回 published / pending / skipped。

        用户仓当前的 HEAD、全部引用与暂存区条目须是基线、本 Run 上次发布或目标
        三者之一，否则视为运行期间被改动，不写用户仓。
        """
        inner = self._repository.inner
        baseline = await self._repository.resolve_ref(INNER_BASELINE_REF)
        target = await self._repository.resolve_ref(INNER_LINE_REF)
        if baseline is None or target is None:
            raise WorkspaceManagerError("内层快照缺失，无法发布")
        target_state = await inner.manifest(target)
        if target_state.absent:
            return PUBLISH_SKIPPED
        candidates = [baseline, target]
        published = await self._repository.resolve_ref(INNER_PUBLISHED_REF)
        if published is not None:
            candidates.append(published)
        user_state, _index = await inner.read_state(
            self._repository.root_dir / ".git", work_tree=self._repository.root_dir
        )
        matching = [
            snapshot
            for snapshot in candidates
            if user_state.publication_key == (await inner.manifest(snapshot)).publication_key
        ]
        if not matching:
            return PUBLISH_PENDING
        user_git_dir = self._repository.root_dir / ".git"
        user_index = (
            await inner.index_entries(user_git_dir, work_tree=self._repository.root_dir)
            if user_git_dir.is_dir()
            else ""
        )
        for snapshot in matching:
            if user_index == await inner.snapshot_index_entries(snapshot):
                break
        else:
            return PUBLISH_PENDING
        await inner.publish(target, baseline=baseline)
        await inner.update_refs([f"update {INNER_PUBLISHED_REF} {target}"])
        return PUBLISH_PUBLISHED

    async def _create_workspace_guarded(
        self,
        *,
        workspace_scope_key: str,
        base: str,
        materialize_from: str | None,
        materialize_specs: tuple[str, ...],
        client_op_id: str,
        workspace_dir: Path | None = None,
        inner_snapshot: str | None = None,
    ) -> ScopeWorkspace:
        """建区失败即清理半成品工作区与本次创建的分支并放弃操作意图，异常原样上抛。"""
        try:
            return await self._repository.create_scope_workspace(
                workspace_scope_key,
                base_commit=base,
                materialize_from=materialize_from,
                materialize_pathspecs=materialize_specs,
                workspace_dir=workspace_dir,
                inner_snapshot=inner_snapshot,
            )
        except Exception:
            candidate = (
                workspace_dir
                if workspace_dir is not None
                else self._repository.workspace_dir_for(workspace_scope_key)
            )
            if candidate.exists():
                with suppress(Exception):
                    if self._inner_git:
                        await self._repository.remove_workspace_dir(candidate)
                    else:
                        await self._coordinator.release_worktree(candidate)
            # worktree remove 不删分支：留下即让同键重试撞「分支已存在」。
            # 只删本次这一条，旧代次分支是回退重放的事实源
            with suppress(Exception):
                await self._repository.delete_scope_branch(workspace_scope_key)
            await self._oplog.abandon(client_op_id)
            raise

    @asynccontextmanager
    async def _quiesced(self, scope_id: str) -> AsyncIterator[None]:
        """作用域闸门内的操作段：静止失败或需延迟时复位后上抛。"""
        gate = self._gates.get(scope_id)
        if gate is None:
            gate = ScopeGate()
            self._gates[scope_id] = gate
        await self._tree.set_gate_state(scope_id, ScopeGateState.QUIESCING)
        gate.begin_quiescing()
        outcome = await gate.quiesce(
            lambda: self._drain_background_writers(scope_id),
            parent_blocked_on_result=False,
        )
        if outcome is not QuiesceOutcome.QUIESCED:
            if gate.state is not GateState.RUNNING:
                gate.resume_running()
            await self._tree.set_gate_state(scope_id, ScopeGateState.RUNNING)
            raise ScopeQuiesceFailedError(
                f"作用域闸门未能静止，操作未执行：{scope_id}（{outcome.value}）"
            )
        await self._tree.set_gate_state(scope_id, ScopeGateState.QUIESCED)
        try:
            yield
        finally:
            gate.resume_running()
            await self._tree.set_gate_state(scope_id, ScopeGateState.RUNNING)

    async def _drain_background_writers(self, scope_id: str) -> None:
        """无注入钩子时视为无后台写进程。"""
        if self._drain_hook is not None:
            await self._drain_hook(scope_id)

    def _target_for(self, record: ScopeRecord) -> WorkspaceTarget:
        """把记录行转为可提交的 git 工作区定位（根检出按记录引用落点）。"""
        if record.scope_kind is ScopeKind.ROOT:
            path = Path(record.workspace_ref) if record.workspace_ref else self._repository.root_dir
            return WorkspaceTarget(path=path, separated_env=True)
        path, branch = self._require_workspace(record)
        if self._inner_git:
            # 普通目录工作区：外层经独立索引与作用域分支定位，不经 .git 指针
            return WorkspaceTarget(
                path=path,
                separated_env=True,
                index_file=self._repository.scope_index_file_for(path),
                head_ref=f"refs/heads/{branch}",
            )
        return WorkspaceTarget(path=path, separated_env=False)

    def _parent_state_exclude_pathspecs(self, parent: ScopeRecord) -> tuple[str, ...]:
        """父侧状态提交的排除规格：根检出排除一切非集成线路径，作用域
        工作区排除一切不入检查点的路径；用户仓与托管目录由协调器固定
        排除。"""
        if parent.scope_kind is ScopeKind.ROOT:
            return self._manifest.git_line_commit_exclude_specs()
        return self._manifest.git_scope_commit_exclude_specs()

    def _require_workspace(self, record: ScopeRecord) -> tuple[Path, str]:
        """解析作用域的工作区路径与分支；缺失即报错。"""
        if record.workspace_ref is None:
            raise WorkspaceManagerError(f"作用域没有工作区引用：{record.scope_id}")
        return self._parse_workspace_ref(record.workspace_ref)

    @staticmethod
    def _format_workspace_ref(workspace: ScopeWorkspace) -> str:
        """工作区引用编码为「路径|分支」。"""
        return f"{workspace.path.as_posix()}|{workspace.branch}"

    @staticmethod
    def _parse_workspace_ref(workspace_ref: str) -> tuple[Path, str]:
        """解码「路径|分支」形式的工作区引用。"""
        path, _, branch = workspace_ref.rpartition("|")
        return Path(path), branch

    async def _require_scope(self, scope_id: str) -> ScopeRecord:
        """取作用域记录行；不存在即报错。"""
        record = await self._tree.get_scope(scope_id)
        if record is None:
            raise WorkspaceManagerError(f"作用域不存在：{scope_id}")
        return record
