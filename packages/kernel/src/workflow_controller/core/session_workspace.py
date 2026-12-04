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

"""单会话工作区宿主：作用域树接入、终态三方同步与实时视图。

会话宿主自任单会话工作区的编排确认方：激活前把原目录做基线导入
（seed + 集成线），主写者工作区固定落 ``scopes/<会话>/root/``（自集成
头建区 + seed 物化），会话 cwd 指向托管工作区——运行期间原目录保持基
线不变。会话终态经三方同步写回原目录，同步干净即整树回收，外部变化
则保留托管终态待查；收尾结论落定后 cwd 还原原目录。树落盘前即在检查
点库登记位置（残留清理只以登记行为候选），确定性回收即注销。
"""

from __future__ import annotations

import asyncio
import base64
import logging
import shutil
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from workflow_controller.core.checkpoints import (
    CheckpointStore,
    CheckpointTrigger,
    checkpoint_to_dict,
)
from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    PrepareScopeWorkspace,
    ScopeIntegrationRejected,
    ScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.repository import ROOT_SEED_REF
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState
from workflow_controller.core.workspace.terminal_sync import (
    TerminalSyncReport,
    sync_terminal_to_original,
)
from workflow_controller.core.workspace.tree_registry import WorkspaceTreeRegistry
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime
from workflow_controller.plugin.workspace import WorkspaceTreeConfig

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.config.settings import SessionTracebackConfig

__all__ = [
    "SessionWorkspaceError",
    "SessionWorkspaceHost",
    "SessionWorkspaceNotFoundError",
    "derive_original_dir",
]

logger = logging.getLogger(__name__)

# 实时视图单文件读取上限（超出拒绝，目录树不受限）
_LIVE_VIEW_MAX_FILE_BYTES = 8 * 1024 * 1024

# 单会话树内目录名：主写者工作区与集成线内部检出
_MAIN_WRITER_DIRNAME = "root"
_LINE_CHECKOUT_DIRNAME = "line"


class SessionWorkspaceError(RuntimeError):
    """单会话工作区宿主拒绝：状态或参数不满足时显式失败。"""


class SessionWorkspaceNotFoundError(LookupError):
    """会话没有托管工作区（查询面 404 用）。"""


def workspace_config_of(traceback: SessionTracebackConfig, root_dir: Path) -> WorkspaceTreeConfig:
    """单会话 traceback 配置 → 树装配配置（root_dir 为原目录）。"""
    if traceback.mode != "workspace":
        raise SessionWorkspaceError(
            f"单会话 traceback 仅支持 workspace 模式（收到 {traceback.mode!r}）；"
            "snapshot 模式由 agent_traceback 插件提供"
        )
    return WorkspaceTreeConfig(
        root_dir=str(root_dir),
        conflict_policy=traceback.conflict_policy,
        retain_after_merge=traceback.retain_after_merge,
        merge=tuple(traceback.merge),
        writer_local=tuple(traceback.writer_local),
        shared_readonly=tuple(traceback.shared_readonly),
        shared_exclusive=tuple(traceback.shared_exclusive),
        external=tuple(traceback.external),
    )


def derive_original_dir(cwd: Path, session_id: str) -> Path | None:
    """cwd 已指向托管工作区时反推原目录（崩溃/重开后的续用形态）。"""
    for ancestor in cwd.parents:
        if (
            ancestor.name == session_id
            and ancestor.parent.name == "scopes"
            and ancestor.parent.parent.name == ".workflow-controller"
        ):
            return ancestor.parent.parent.parent
    return None


async def remove_session_tree(db_path: Path, session_id: str, tree_dir: Path) -> int | None:
    """回收一棵不在役的会话树：整目录移除后删它的检查点行与作用域记录行，再注销登记行。

    返回删除的检查点行数。目录移除失败（仍在盘上）返回 None，记录行与登记
    行都不动；任一步抛错即停在该步、登记行保留——残留清理按登记行重走。
    """
    await asyncio.to_thread(shutil.rmtree, tree_dir, ignore_errors=True)
    if tree_dir.exists():
        return None
    root_scope_id = f"{session_id}-root"
    checkpoints = CheckpointStore(db_path)
    ledger = ScopeLedgerStore(db_path, root_scope_id=root_scope_id)
    try:
        removed = await checkpoints.delete_for_tree(root_scope_id)
        await ledger.delete_for_tree()
    finally:
        checkpoints.close()
        ledger.close()
    await asyncio.to_thread(WorkspaceTreeRegistry(db_path).unregister, session_id)
    return removed


class SessionWorkspaceTree(WorkspaceTreeRuntime):
    """单会话作用域树：根作用域为会话根，主写者工作区固定落 root/。"""

    def __init__(
        self, config: WorkspaceTreeConfig, session_id: str, checkpoints: CheckpointStore
    ) -> None:
        """按会话标识装配：集成线检出落树目录内的 line/，原目录保持基线。"""
        super().__init__(
            config, session_id, checkpoints, root_checkout_subdir=_LINE_CHECKOUT_DIRNAME
        )
        self.main_writer_scope_id = f"{session_id}-main"

    @property
    def main_writer_workspace_dir(self) -> Path:
        """主写者工作区（终态检出）固定落点。"""
        return self.tree_dir / _MAIN_WRITER_DIRNAME


@dataclass
class _SessionTreeEntry:
    """一个已接入会话的树登记项：树、原目录与收尾状态。"""

    tree: SessionWorkspaceTree
    session_id: str
    original_dir: Path
    # 收尾后写回会话配置的 cwd 原文：接入时配置的写法（重开形态下为原目录）
    restore_cwd: str
    # active 运行中｜finalizing 终态收尾中
    # synced 已同步并回收｜retained 冲突或失败，保留托管终态
    state: str = "active"
    final_sync: TerminalSyncReport | None = None


def _sync_report_to_dict(report: TerminalSyncReport | None) -> dict[str, Any] | None:
    """同步报告的对外形状。"""
    if report is None:
        return None
    return {
        "refused": report.refused,
        "applied": list(report.applied),
        "removed": list(report.removed),
        "conflict_paths": list(report.conflict_paths),
    }


def _list_live_entries(workspace_dir: Path) -> list[dict[str, Any]]:
    """托管工作区目录树（跳过 .git 指针，目录/文件/符号链接分型）。"""
    entries: list[dict[str, Any]] = []
    if not workspace_dir.is_dir():
        return entries
    for path in sorted(workspace_dir.rglob("*")):
        rel = path.relative_to(workspace_dir).as_posix()
        if rel.split("/", 1)[0] == ".git":
            continue
        if path.is_symlink():
            entries.append({"path": rel, "type": "symlink"})
        elif path.is_dir():
            entries.append({"path": rel, "type": "dir"})
        else:
            entries.append({"path": rel, "type": "file", "size": path.stat().st_size})
    return entries


def _read_live_file(workspace_dir: Path, rel_path: str) -> dict[str, Any]:
    """读托管工作区内一个文件：文本优先、二进制回退 base64。"""
    target = (workspace_dir / rel_path).resolve()
    if not target.is_relative_to(workspace_dir.resolve()):
        raise SessionWorkspaceError(f"实时视图路径越界：{rel_path}")
    if not target.is_file():
        raise SessionWorkspaceNotFoundError(f"文件不在托管工作区：{rel_path}")
    size = target.stat().st_size
    if size > _LIVE_VIEW_MAX_FILE_BYTES:
        raise SessionWorkspaceError(f"文件超出实时视图大小上限（{size} 字节）：{rel_path}")
    raw = target.read_bytes()
    try:
        return {"path": rel_path, "size": size, "encoding": "utf-8", "content": raw.decode("utf-8")}
    except UnicodeDecodeError:
        return {
            "path": rel_path,
            "size": size,
            "encoding": "base64",
            "content": base64.b64encode(raw).decode("ascii"),
        }


class SessionWorkspaceHost:
    """会话宿主侧的单会话工作区注册与生命周期入口。"""

    def __init__(
        self,
        *,
        checkpoint_db_path: Callable[[], Path],
        resolve_session: Callable[[str], Awaitable[Any]],
        persist_session: Callable[[Any], Awaitable[object]],
    ) -> None:
        """装配端口：检查点库与会话事实（均可注入替身）。"""
        self._checkpoint_db_path = checkpoint_db_path
        self._resolve_session = resolve_session
        self._persist_session = persist_session
        self._entries: dict[str, _SessionTreeEntry] = {}
        # 接入串行锁：并发重复激活不重复建树
        self._prepare_lock = asyncio.Lock()

    # ── 查询面 ────────────────────────────────────────────────

    def owns(self, session_id: str) -> bool:
        """会话是否已接入托管工作区。"""
        return session_id in self._entries

    def _require_entry(self, session_id: str) -> _SessionTreeEntry:
        """取树登记项；未接入按查询面 404 拒绝。"""
        entry = self._entries.get(session_id)
        if entry is None:
            raise SessionWorkspaceNotFoundError(f"会话没有托管工作区：{session_id}")
        return entry

    async def live_view(self, session_id: str, path: str | None = None) -> dict[str, Any]:
        """托管工作区当前文件态的只读视图：无 path 给目录树，有 path 读文件。"""
        entry = self._require_entry(session_id)
        payload: dict[str, Any] = {
            "session_id": session_id,
            "state": entry.state,
            "workspace_path": str(entry.tree.main_writer_workspace_dir),
            "original_dir": str(entry.original_dir),
            "final_sync": _sync_report_to_dict(entry.final_sync),
        }
        if entry.state == "synced":
            return payload  # 树已回收：只余结论面
        workspace_dir = entry.tree.main_writer_workspace_dir
        if not workspace_dir.is_dir():
            return payload
        if path is None:
            payload["entries"] = await asyncio.to_thread(_list_live_entries, workspace_dir)
        else:
            payload.update(await asyncio.to_thread(_read_live_file, workspace_dir, path))
        return payload

    async def list_checkpoints(self, session_id: str) -> list[dict[str, Any]]:
        """会话树的检查点查询面。"""
        entry = self._require_entry(session_id)
        rows = await entry.tree.checkpoints.list_for_tree(entry.tree.root_scope_id)
        return [checkpoint_to_dict(row) for row in rows]

    # ── 接入与复用 ────────────────────────────────────────────

    async def prepare_session(self, session: Any) -> _SessionTreeEntry:
        """接入（或复用）会话的托管工作区，并把 cwd 指向主写者工作区。

        建区失败即抛错（fail-fast 不降级）并尽力回收半成品树；崩溃/重
        开后的既有树经深度恢复重建记录后复用同一工作区。
        """
        async with self._prepare_lock:
            return await self._prepare_session_locked(session)

    async def _prepare_session_locked(self, session: Any) -> _SessionTreeEntry:
        """接入执行体（接入串行锁内）。"""
        sid = str(session.id)
        existing = self._entries.get(sid)
        if existing is not None:
            if existing.state == "synced":
                # 树已回收：会话重激活按当前原目录重新建树（新基线）
                self._entries.pop(sid)
            else:
                if existing.state == "retained":
                    existing.state = "active"  # 会话续用保留树，收尾将重试同步
                await self._point_session_cwd(session, existing)
                return existing
        traceback = session.config.traceback
        configured_cwd = str(session.config.cwd)
        cwd = Path(configured_cwd).expanduser().resolve()
        # cwd 已在托管树内（崩溃/重开）：反推原目录续用既有树
        original_dir = derive_original_dir(cwd, sid)
        if original_dir is None:
            original_dir = cwd
            restore_cwd = configured_cwd  # 收尾后按配置原文还原，不把符号链接路径换成真实路径
        else:
            restore_cwd = str(original_dir)  # 重开形态：配置原文未留存
        if not original_dir.is_dir():
            raise SessionWorkspaceError(f"会话工作目录不存在：{original_dir}")
        tree = SessionWorkspaceTree(
            workspace_config_of(traceback, original_dir),
            sid,
            CheckpointStore(self._checkpoint_db_path()),
        )
        entry = _SessionTreeEntry(
            tree=tree, session_id=sid, original_dir=original_dir, restore_cwd=restore_cwd
        )
        self._entries[sid] = entry
        if await self._is_half_built(tree):
            # 首次基线导入途中被杀的半成品：根 seed 引用未落，树里不可能有对话成果，
            # 清理后按全新建树
            await self._remove_tree(sid, tree.tree_dir)
        fresh = not tree.repository.repo_dir.exists()
        self._entries[sid] = entry
        # 树位置先登记再建树：残留清理只以登记行为候选，树一旦落盘必在册
        await asyncio.to_thread(self._register_tree_location, entry)
        try:
            await tree.initialize()
            writer = await tree.manager.get_scope(tree.main_writer_scope_id)
            if writer is None:
                if tree.main_writer_workspace_dir.exists():
                    # 崩溃窗残留的半成品建区（工作区已建、记录行未落）：清理后重建
                    await tree.repository.prune_scope_residue(
                        tree.main_writer_workspace_dir,
                        tree.main_writer_scope_id,
                    )
                await self._prepare_main_writer(entry, session)
            elif writer.state is not ScopeState.ACTIVE or await self._scope_start_missing(tree):
                # 崩溃窗残留：已集成/已释放/冲突，或建区已落账而 scope_start 行未落
                # ——废弃换代后按当前头重建
                await tree.manager.abandon_scope(
                    AbandonScope(
                        scope_id=tree.main_writer_scope_id,
                        expected_scope_epoch=writer.scope_epoch,
                        client_op_id=f"session-{sid}-reabandon",
                    )
                )
                await self._prepare_main_writer(entry, session)
            await self._point_session_cwd(session, entry)
        except BaseException:
            self._entries.pop(sid, None)
            tree.close()
            if fresh:
                # 半成品新树整树回收；既有树（恢复失败）保留待查
                await self._remove_tree(sid, tree.tree_dir)
            raise
        return entry

    async def _scope_start_missing(self, tree: SessionWorkspaceTree) -> bool:
        """主写者名下没有任何 scope_start 检查点行（建区已落账、检查点行未落）。"""
        rows = await tree.checkpoints.list_for_scope(tree.main_writer_scope_id)
        return not any(row.trigger is CheckpointTrigger.SCOPE_START for row in rows)

    @staticmethod
    async def _is_half_built(tree: SessionWorkspaceTree) -> bool:
        """私有仓目录已在而根 seed 引用未落：只可能是首次基线导入途中被杀。

        该状态下不可能有任何作用域成果（作用域工作区都在根引用之后才建）。
        """
        repo_dir = tree.repository.repo_dir
        if not repo_dir.exists():
            return False
        if not (repo_dir / "HEAD").exists():
            return True  # git init 之前被杀
        return await tree.repository.resolve_ref(ROOT_SEED_REF) is None

    async def _prepare_main_writer(self, entry: _SessionTreeEntry, session: Any) -> None:
        """建主写者作用域：会话记录先落账，再建区并落 scope_start 检查点。"""
        tree = entry.tree
        orchestration_ref = await self._persist_ledger_ref(session)
        prepared = await tree.manager.prepare_scope_workspace(
            PrepareScopeWorkspace(
                parent_scope_id=tree.root_scope_id,
                scope_key=tree.main_writer_scope_id,
                spec=ScopeWorkspaceSpec(
                    scope_kind=ScopeKind.MAIN_WRITER,
                    owner_ref=f"session={entry.session_id}",
                ),
                # 操作号带随机后缀：宿主重启后序号归零不与既有 saga 撞号
                client_op_id=f"session-{entry.session_id}-prepare-{uuid4().hex[:8]}",
                workspace_dir=tree.main_writer_workspace_dir,
            )
        )
        scope = await tree.manager.get_scope(prepared.scope_id)
        if scope is None:
            raise SessionWorkspaceError(f"建区后作用域记录缺行：{prepared.scope_id}")
        await tree.record_lifecycle_checkpoint(
            scope=scope,
            trigger=CheckpointTrigger.SCOPE_START,
            workspace_commit=prepared.base_commit,
            integration_commit=prepared.integration_base_commit,
            orchestration_state_ref=orchestration_ref,
        )

    async def _point_session_cwd(self, session: Any, entry: _SessionTreeEntry) -> None:
        """会话 cwd 指向托管工作区（原目录保持基线不动）。"""
        managed = entry.tree.main_writer_workspace_dir
        if Path(session.config.cwd) != managed:
            session.config.cwd = str(managed)
            await self._persist_session(session)

    def _register_tree_location(self, entry: _SessionTreeEntry) -> None:
        """树位置登记（残留清理只以登记行为候选；失败只留痕不影响接入）。"""
        try:
            WorkspaceTreeRegistry(self._checkpoint_db_path()).register(
                entry.session_id, entry.tree.tree_dir.parent
            )
        except sqlite3.Error:
            logger.warning(
                "会话 %s 树位置登记失败（该树日后不会被残留清理回收）", entry.session_id[:12]
            )

    async def _remove_tree(self, session_id: str, tree_dir: Path) -> None:
        """整树回收并注销登记；未完成只留痕——登记行保留，残留清理按它重走。"""
        try:
            removed = await remove_session_tree(self._checkpoint_db_path(), session_id, tree_dir)
        except Exception:
            logger.warning("会话 %s 树回收未完成（残留清理按登记行重走）", session_id[:12])
            return
        if removed is None:
            logger.warning("会话 %s 树目录移除未完成（残留清理按登记行重走）", session_id[:12])

    def _registered_tree_dir(self, session_id: str) -> Path | None:
        """按登记行取会话树的落点；未登记（从未接入或已回收）返回 None。"""
        try:
            registered = WorkspaceTreeRegistry(self._checkpoint_db_path()).entries()
        except sqlite3.Error:
            logger.warning("会话 %s 树位置登记行读取失败", session_id[:12])
            return None
        return next(
            (scopes_root / tree_id for tree_id, scopes_root in registered if tree_id == session_id),
            None,
        )

    async def _restore_session_cwd(self, entry: _SessionTreeEntry) -> None:
        """收尾结论落定后 cwd 还原为接入时配置的原文并持久化（重激活按当前开关分流）。"""
        session = await self._resolve_session(entry.session_id)
        if session is None:
            return
        if Path(session.config.cwd) != entry.original_dir:
            session.config.cwd = entry.restore_cwd
            await self._persist_session(session)

    async def _persist_ledger_ref(self, session: Any) -> str:
        """会话记录版本先持久化，再取其不透明引用（检查点前置顺序）。"""
        await self._persist_session(session)
        return f"session-ledger:{session.id}"

    # ── 终态同步与回收 ────────────────────────────────────────

    async def finalize_session(self, session_id: str) -> TerminalSyncReport | None:
        """会话终态收尾：主写者终态提交并集成到会话根，三方同步写回原目录。

        同步干净即整树回收（工作区、私有仓与检查点连接）；外部变化按路
        径报告冲突并保留托管终态。幂等：非活动态返回已有结论。
        """
        entry = self._entries.get(session_id)
        if entry is None:
            return None
        if entry.state != "active":
            return entry.final_sync
        entry.state = "finalizing"
        tree = entry.tree
        try:
            report = await self._finalize_active_entry(entry)
        except BaseException:
            entry.state = "retained"
            raise
        entry.final_sync = report
        if report.refused:
            entry.state = "retained"
            await self._restore_session_cwd(entry)
            logger.warning(
                "会话 %s 终态同步遇外部变化，托管终态保留待查：%s",
                entry.session_id,
                ", ".join(report.conflict_paths[:10]),
            )
        else:
            entry.state = "synced"
            tree.close()
            await self._remove_tree(entry.session_id, tree.tree_dir)
            await self._restore_session_cwd(entry)
        return report

    async def _finalize_active_entry(self, entry: _SessionTreeEntry) -> TerminalSyncReport:
        """终态收尾执行体：提交 → 集成 → 同步。"""
        tree = entry.tree
        sid = entry.session_id
        writer = await tree.manager.get_scope(tree.main_writer_scope_id)
        if writer is None:
            raise SessionWorkspaceError(f"会话主写者作用域缺行：{sid}")
        if writer.state is ScopeState.ACTIVE:
            session = await self._resolve_session(sid)
            if session is None:
                raise SessionWorkspaceError(f"会话不在池内，无法落终态检查点：{sid}")
            orchestration_ref = await self._persist_ledger_ref(session)
            commit, _branch = await tree.manager.commit_scope_terminal(tree.main_writer_scope_id)
            scope = await tree.manager.get_scope(tree.main_writer_scope_id)
            assert scope is not None
            integration_head = await tree.manager.current_integration_head()
            await tree.record_lifecycle_checkpoint(
                scope=scope,
                trigger=CheckpointTrigger.TERMINAL,
                workspace_commit=commit,
                integration_commit=integration_head,
                orchestration_state_ref=orchestration_ref,
            )
            outcome = await tree.manager.integrate_scope(
                IntegrateScope(
                    scope_id=tree.main_writer_scope_id,
                    receipt=None,
                    client_op_id=f"session-{sid}-finalize-e{scope.scope_epoch}",
                )
            )
            if isinstance(outcome, ScopeIntegrationRejected):
                return TerminalSyncReport(conflict_paths=outcome.conflict_paths)
        return await sync_terminal_to_original(
            repository=tree.repository,
            workspace_dir=tree.main_writer_workspace_dir,
            original_dir=entry.original_dir,
            manifest=tree.manifest,
        )

    async def cleanup_session(self, session_id: str) -> None:
        """会话删除或激活失败路径的整树回收（对已回收树为幂等空操作）。

        检查点行与作用域记录行随树一并删除——会话既已删除，行不再有查询
        面，留存只会成为记录孤儿。本进程未接入的会话（如重启后删除崩溃前
        接入的会话）按登记行找到盘上的树。
        """
        entry = self._entries.pop(session_id, None)
        if entry is not None:
            entry.tree.close()
            await self._remove_tree(session_id, entry.tree.tree_dir)
            return
        tree_dir = await asyncio.to_thread(self._registered_tree_dir, session_id)
        if tree_dir is not None:
            await self._remove_tree(session_id, tree_dir)
