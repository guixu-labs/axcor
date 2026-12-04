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

"""工作区残留 TTL 清理器：单会话崩溃残留树与过期记录行。

正常路径的树回收是确定性的（终态同步干净即整树删除、会话删除即回收），
本清理器只兜崩溃/断电窗口：守护进程死在「树已落盘、会话已消失」的组合里。
候选只取树位置登记行（树落盘前即登记，确定性回收即注销），逐棵判定：
会话仍在池内不回收；会话已消失且树目录超 TTL 才回收；树目录已不在盘上
的登记行连同其记录行当轮清掉。TTL 取 7 天——同一窗口内可深度恢复续用
（按 tree-config.json 重建），闲置更久的残留才回收。活动集不可判定时
整体跳过（fail-closed，宁可下次再清也不误删可恢复的树）。

不按目录名枚举 scopes/ 目录：Graph run 的工作区树与单会话树同住该目录
但从不登记，run 号也不在会话集里，按目录名枚举会把存活的 run 树误当
会话残留。
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from workflow_controller.core.session_workspace import remove_session_tree
from workflow_controller.core.workspace.tree_registry import WorkspaceTreeRegistry

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

__all__ = ["WorkspaceResidueReaper"]

logger = logging.getLogger(__name__)

# 默认 TTL（天）：窗口内残留树可深度恢复续用
DEFAULT_TTL_DAYS = 7.0


@dataclass
class _ReapReport:
    """一次清理的结论（内部可累计，外部形状为 dict，见 as_dict）。"""

    removed_trees: int = 0
    removed_checkpoint_rows: int = 0
    skipped: str = ""

    def as_dict(self) -> dict[str, Any]:
        """对外结论形状（CoreAPI/日志消费）。"""
        return {
            "removed_trees": self.removed_trees,
            "removed_checkpoint_rows": self.removed_checkpoint_rows,
            "skipped": self.skipped,
        }


def _dir_is_old(path: Path, cutoff: float) -> bool:
    """目录 mtime 早于 cutoff（stat 失败按不老处理，保守不删）。"""
    try:
        return path.stat().st_mtime < cutoff
    except OSError:
        return False


class WorkspaceResidueReaper:
    """单会话残留树 + 过期记录行（检查点与作用域）的 TTL 清理器。"""

    def __init__(
        self,
        *,
        checkpoint_db_path: Callable[[], Path],
        list_sessions: Callable[[], list[Any]] | None,
        ttl_days: float = DEFAULT_TTL_DAYS,
    ) -> None:
        """装配端口：检查点库、池枚举（None 即不可判定）与 TTL。"""
        self._checkpoint_db_path = checkpoint_db_path
        self._list_sessions = list_sessions
        self._ttl_days = ttl_days

    async def reap(self) -> dict[str, Any]:
        """跑一轮清理（best-effort，非阻塞异常只记日志）。"""
        if self._list_sessions is None:
            return _ReapReport(skipped="pool enumeration unavailable").as_dict()
        try:
            sessions = self._list_sessions()
        except Exception:
            logger.warning("残留清理：池枚举失败，本轮跳过", exc_info=True)
            return _ReapReport(skipped="pool enumeration unavailable").as_dict()
        db_path = self._checkpoint_db_path()
        try:
            registered = await asyncio.to_thread(self._registered_trees, db_path)
        except sqlite3.Error:
            logger.warning("残留清理：树位置登记行读取失败，本轮跳过", exc_info=True)
            return _ReapReport(skipped="tree registry unreadable").as_dict()
        cutoff = time.time() - self._ttl_days * 86400
        live_ids = {session.id for session in sessions}
        report = _ReapReport()
        for tree_id, scopes_root in registered:
            if tree_id in live_ids:
                # 会话仍在（含崩溃后经 tree-config 深度恢复续用的形态）：
                # 树属其生命周期，留给终态同步或删除路径回收。
                continue
            tree_dir = scopes_root / tree_id
            on_disk = tree_dir.is_dir()
            # 在盘上的树等 TTL；树目录已不在的登记行是孤儿，当轮连记录行清掉
            if on_disk and not _dir_is_old(tree_dir, cutoff):
                continue
            removed_rows = await self._remove_tree(db_path, tree_id, tree_dir)
            if removed_rows is None:
                continue
            if on_disk:
                report.removed_trees += 1
                logger.info("残留清理：回收会话 %s 的残留树 %s", tree_id[:12], tree_dir)
            report.removed_checkpoint_rows += removed_rows
        if report.removed_trees:
            logger.info(
                "残留清理：回收崩溃残留树 %d 棵（检查点行 %d）",
                report.removed_trees,
                report.removed_checkpoint_rows,
            )
        return report.as_dict()

    @staticmethod
    def _registered_trees(db_path: Path) -> list[tuple[str, Path]]:
        """登记在册的全部会话树落点（tree_id → scopes_root）。"""
        return WorkspaceTreeRegistry(db_path).entries()

    @staticmethod
    async def _remove_tree(db_path: Path, tree_id: str, tree_dir: Path) -> int | None:
        """回收一棵登记树；未完成返回 None（登记行保留，下轮按它重走）。"""
        try:
            return await remove_session_tree(db_path, tree_id, tree_dir)
        except Exception:
            logger.debug("残留清理：会话 %s 的树回收未完成", tree_id[:12], exc_info=True)
            return None
