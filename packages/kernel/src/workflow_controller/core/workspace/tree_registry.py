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

"""单会话树位置登记行：残留清理候选的持久事实源（只回收登记在册的树，不按目录名枚举）。"""

from __future__ import annotations

import sqlite3
from pathlib import Path

__all__ = ["WORKSPACE_TREES_DDL", "WorkspaceTreeRegistry"]

WORKSPACE_TREES_DDL = """
    CREATE TABLE IF NOT EXISTS workspace_trees (
        tree_id TEXT PRIMARY KEY,
        scopes_root TEXT NOT NULL
    )
"""


class WorkspaceTreeRegistry:
    """树位置登记口：树落盘即登记、确定性回收即注销（短连接、幂等）。"""

    def __init__(self, db_path: Path) -> None:
        """按检查点库路径装配（同库短连接，表缺失自动铺设）。"""
        self._db_path = db_path

    def register(self, tree_id: str, scopes_root: Path) -> None:
        """登记或刷新一棵树的扫描根。"""
        self._write(
            "INSERT INTO workspace_trees (tree_id, scopes_root) VALUES (?, ?)"
            " ON CONFLICT(tree_id) DO UPDATE SET scopes_root = excluded.scopes_root",
            (tree_id, str(scopes_root)),
        )

    def unregister(self, tree_id: str) -> None:
        """移除一棵树的登记行（树已确定性回收）。"""
        self._write("DELETE FROM workspace_trees WHERE tree_id = ?", (tree_id,))

    def entries(self) -> list[tuple[str, Path]]:
        """全部登记行（tree_id → scopes_root）。"""
        return [
            (str(row[0]), Path(row[1]))
            for row in self._read("SELECT tree_id, scopes_root FROM workspace_trees")
        ]

    def _write(self, sql: str, params: tuple[str, ...]) -> None:
        conn = sqlite3.connect(self._db_path)
        try:
            conn.execute(WORKSPACE_TREES_DDL)
            with conn:
                conn.execute(sql, params)
        finally:
            conn.close()

    def _read(self, sql: str) -> list[tuple]:
        conn = sqlite3.connect(self._db_path)
        try:
            conn.execute(WORKSPACE_TREES_DDL)
            return conn.execute(sql).fetchall()
        finally:
            conn.close()
