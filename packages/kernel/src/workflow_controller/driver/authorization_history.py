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

"""Durable history for authorizations previously confirmed by a driver."""

from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

_FILENAME = ".workflow-controller-authorization.sqlite3"


def confirmed_authorizations(directory: Path, runtime: str, project: Path) -> set[str]:
    """Read the previously confirmed permissions without creating a history store."""
    database = directory / _FILENAME
    if not database.exists():
        return set()
    # Open read-only so an unreadable or corrupt store cannot be mistaken for first use.
    with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)) as conn:
        try:
            rows = conn.execute(
                "SELECT permission FROM authorization WHERE runtime = ? AND project = ?",
                (runtime, str(project)),
            )
        except sqlite3.OperationalError as exc:
            # 建库与建表之间进程被杀会留下零字节库；缺表按首次使用处理，避免永久失败。
            if "no such table" in str(exc):
                return set()
            raise
        return {row[0] for row in rows}


def record_authorizations(
    directory: Path, runtime: str, project: Path, permissions: Iterable[str]
) -> None:
    """Atomically record the permissions confirmed for a project and runtime."""
    database = directory / _FILENAME
    fd = os.open(database, os.O_CREAT | os.O_WRONLY, 0o600)
    os.close(fd)
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS authorization (
                runtime TEXT, project TEXT, permission TEXT,
                PRIMARY KEY (runtime, project, permission)
            )
            """
        )
        conn.executemany(
            "INSERT OR IGNORE INTO authorization VALUES (?, ?, ?)",
            ((runtime, str(project), permission) for permission in permissions),
        )
