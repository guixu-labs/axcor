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

"""作用域检查点记录测试：建表迁移、行读写、按树隔离与形态校验。"""

from __future__ import annotations

import logging
import sqlite3
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    DispatchAnchor,
    ScopeCheckpoint,
)
from workflow_controller.core.runs import SCHEMA_VERSION, RunStore
from workflow_controller.core.workspace import ScopeKind

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

# fixture 存储绑定的树根与同库另一棵树
_ROOT = "run-1-root"
_OTHER_ROOT = "run-2-root"

# scope_checkpoints 表列的期望顺序
_EXPECTED_COLUMNS = [
    "root_scope_id",
    "checkpoint_id",
    "scope_id",
    "scope_kind",
    "parent_scope_id",
    "scope_epoch",
    "root_epoch",
    "trigger",
    "barrier_quality",
    "workspace_branch",
    "workspace_commit",
    "integration_commit",
    "dispatch_anchor",
    "child_session_map",
    "claims",
    "orchestration_state_ref",
    "created_at",
    "file_count",
    "byte_size",
    "status",
]


def _checkpoint(**overrides: object) -> ScopeCheckpoint:
    """默认形态的检查点行（主写者的作用域起点），按需覆写字段。"""
    fields: dict[str, object] = dict(
        checkpoint_id="cp-1",
        scope_id="node-a",
        scope_kind=ScopeKind.MAIN_WRITER,
        scope_epoch=2,
        root_epoch=1,
        trigger=CheckpointTrigger.SCOPE_START,
        barrier_quality=BarrierQuality.PRECISE,
        workspace_commit="commit-a1",
        created_at="2026-11-24T10:00:00+00:00",
        parent_scope_id=_ROOT,
        workspace_branch="scopes/node-a",
        integration_commit="commit-line",
        orchestration_state_ref="driver-state#4",
        file_count=12,
        byte_size=3456,
    )
    fields.update(overrides)
    return ScopeCheckpoint(**fields)  # type: ignore[arg-type]


def _anchor() -> DispatchAnchor:
    """派发屏障检查点的对话恢复定位点示例。"""
    return DispatchAnchor(
        parent_native_session_id="native-1",
        parent_message_id="msg_01",
        tool_use_id="toolu_01",
        preallocated_scope_id="agent-m1",
        exclude_message_id="msg_01",
        dispatch_group_id="group-7",
    )


# v6 形状的 scope_checkpoints（单列主键、无树根列）：迁移测试把库降级回去的夹具
_V6_SCOPE_CHECKPOINTS_DDL = """
    CREATE TABLE scope_checkpoints (
        checkpoint_id TEXT PRIMARY KEY,
        scope_id TEXT NOT NULL,
        scope_kind TEXT NOT NULL,
        parent_scope_id TEXT,
        scope_epoch INTEGER NOT NULL,
        root_epoch INTEGER NOT NULL,
        trigger TEXT NOT NULL,
        barrier_quality TEXT NOT NULL,
        workspace_branch TEXT,
        workspace_commit TEXT,
        integration_commit TEXT,
        dispatch_anchor TEXT,
        child_session_map TEXT,
        claims TEXT,
        orchestration_state_ref TEXT,
        created_at TEXT NOT NULL,
        file_count INTEGER DEFAULT 0,
        byte_size INTEGER DEFAULT 0,
        status TEXT DEFAULT 'ok'
    )
"""


async def _downgrade_scope_checkpoints_to_v6(
    db_path: Path,
    *,
    checkpoint_rows: list[tuple[str, str, str | None, str]],
    scope_rows: list[tuple[str, str, str | None]],
) -> None:
    """把已迁移的库降回 v6 形状并写入存量行，盖旧档位。

    checkpoint_rows 每项为 (checkpoint_id, scope_id, parent_scope_id, workspace_commit)，
    scope_rows 每项为 (root_scope_id, scope_id, parent_scope_id)。
    """
    await RunStore(db_path).list_runs()
    with sqlite3.connect(db_path) as conn:
        conn.execute("DROP TABLE scope_checkpoints")
        conn.execute("DROP INDEX IF EXISTS idx_scope_checkpoints_scope")
        conn.execute(_V6_SCOPE_CHECKPOINTS_DDL)
        conn.executemany(
            "INSERT INTO scope_checkpoints (checkpoint_id, scope_id, scope_kind,"
            " parent_scope_id, scope_epoch, root_epoch, trigger, barrier_quality,"
            " workspace_commit, created_at)"
            " VALUES (?, ?, 'main_writer', ?, 1, 1, 'scope_start', 'precise', ?, 't')",
            checkpoint_rows,
        )
        conn.executemany(
            "INSERT INTO scopes (root_scope_id, scope_id, parent_scope_id, scope_kind,"
            " scope_epoch, root_epoch, gate_state, state, created_at, seq)"
            " VALUES (?, ?, ?, ?, 1, 1, 'running', 'active', 't', 1)",
            [
                (root, scope_id, parent, "root" if parent is None else "main_writer")
                for root, scope_id, parent in scope_rows
            ],
        )
        conn.execute("PRAGMA user_version = 6")


def _checkpoint_roots(db_path: Path) -> dict[str, str]:
    """scope_checkpoints 的 checkpoint_id → root_scope_id。"""
    with sqlite3.connect(db_path) as conn:
        return {
            r[0]: r[1]
            for r in conn.execute("SELECT checkpoint_id, root_scope_id FROM scope_checkpoints")
        }


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "events.db"


@pytest.fixture
async def store(db_path: Path) -> AsyncIterator[CheckpointStore]:
    """先经 run 记录库统一迁移铺表，再开绑定到 _ROOT 的检查点记录。"""
    await RunStore(db_path).list_runs()
    checkpoints = CheckpointStore(db_path, root_scope_id=_ROOT)
    yield checkpoints
    checkpoints.close()


class TestSchemaMigration:
    async def test_migration_creates_table_and_stamps_version(self, db_path: Path) -> None:
        await RunStore(db_path).list_runs()  # 首次访问触发迁移（构造零落盘）

        with sqlite3.connect(db_path) as conn:
            tables = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            assert "scope_checkpoints" in tables
            assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
            columns = [r[1] for r in conn.execute("PRAGMA table_info(scope_checkpoints)")]
            assert columns == _EXPECTED_COLUMNS
            # 主键列在 table_info 里不标非空（非整数主键的历史行为），单独以主键探针核对
            pk_columns = [
                r[1] for r in conn.execute("PRAGMA table_info(scope_checkpoints)") if r[5]
            ]
            assert pk_columns == ["root_scope_id", "checkpoint_id"]
            not_null = {r[1] for r in conn.execute("PRAGMA table_info(scope_checkpoints)") if r[3]}
            assert {
                "root_scope_id",
                "scope_id",
                "scope_kind",
                "scope_epoch",
                "root_epoch",
                "trigger",
                "barrier_quality",
                "created_at",
            } <= not_null
            indexes = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
            }
            assert "idx_scope_checkpoints_scope" in indexes

    async def test_previous_version_db_upgraded_in_one_step(self, db_path: Path) -> None:
        await RunStore(db_path).list_runs()
        with sqlite3.connect(db_path) as conn:  # 降回上一档形状：删新表、盖旧档
            conn.execute("DROP TABLE scope_checkpoints")
            conn.execute("DROP INDEX IF EXISTS idx_scope_checkpoints_scope")
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION - 1}")

        await RunStore(db_path).list_runs()  # 重开一次性升档

        with sqlite3.connect(db_path) as conn:
            tables = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            assert "scope_checkpoints" in tables
            assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION

    async def test_v6_rows_kept_and_tree_root_backfilled(self, db_path: Path) -> None:
        """v6 形状（单列主键、无树根列）的存量行升档后全部保留，树根按 scopes 表回填。

        跨树同名节点靠（作用域标识, 父标识）联合定位不混淆；scopes 行已不在的树把直接父
        标识当根（行只到根与直接子作用域）；checkpoint_id 的值不变；重开幂等。
        """
        await _downgrade_scope_checkpoints_to_v6(
            db_path,
            checkpoint_rows=[
                ("run-1-root:scope_start:e1", "run-1-root", None, "commit-root-1"),
                ("node-a:scope_start:e1", "node-a", "run-1-root", "commit-a-1"),
                ("node-a:scope_start:e2", "node-a", "run-2-root", "commit-a-2"),
                ("node-b:scope_start:e1", "node-b", "run-3-root", "commit-b-3"),
            ],
            # run-1 / run-2 的作用域记录在表里；run-3 的已不在
            scope_rows=[
                ("run-1-root", "run-1-root", None),
                ("run-1-root", "node-a", "run-1-root"),
                ("run-2-root", "run-2-root", None),
                ("run-2-root", "node-a", "run-2-root"),
            ],
        )

        await RunStore(db_path).list_runs()  # 首次访问升档：重建表 + 回填

        assert _checkpoint_roots(db_path) == {
            "run-1-root:scope_start:e1": "run-1-root",
            "node-a:scope_start:e1": "run-1-root",
            "node-a:scope_start:e2": "run-2-root",
            "node-b:scope_start:e1": "run-3-root",
        }
        with sqlite3.connect(db_path) as conn:
            assert conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
            pk = [r[1] for r in conn.execute("PRAGMA table_info(scope_checkpoints)") if r[5]]
            assert pk == ["root_scope_id", "checkpoint_id"]
            indexes = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
            }
            assert "idx_scope_checkpoints_scope" in indexes  # 随旧表 DROP 后重铺
        reopened = RunStore(db_path)
        await reopened.list_runs()
        assert len(_checkpoint_roots(db_path)) == 4

    async def test_v6_ambiguous_grandchild_lands_in_a_real_tree_root(
        self, db_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """深度 2 的歧义行：两棵树下同名孙作用域、父作用域在 scopes 里同名多根、检查点表无其父的行。

        回填须落在某个真实树根（两根之一、字典序最小）并留警告，而不是非根的父标识——
        否则该行任何树都查不到；回填后按树可查。
        """
        await _downgrade_scope_checkpoints_to_v6(
            db_path,
            checkpoint_rows=[("node-a-w1:scope_start:e1", "node-a-w1", "node-a", "commit")],
            scope_rows=[
                ("run-1-root", "run-1-root", None),
                ("run-1-root", "node-a", "run-1-root"),
                ("run-1-root", "node-a-w1", "node-a"),
                ("run-2-root", "run-2-root", None),
                ("run-2-root", "node-a", "run-2-root"),
                ("run-2-root", "node-a-w1", "node-a"),
            ],
        )

        with caplog.at_level(logging.WARNING, logger="workflow_controller.core.runs"):
            await RunStore(db_path).list_runs()

        assert _checkpoint_roots(db_path) == {"node-a-w1:scope_start:e1": "run-1-root"}
        assert any("多个候选" in record.getMessage() for record in caplog.records)
        owner = CheckpointStore(db_path, root_scope_id="run-1-root")
        assert [c.checkpoint_id for c in await owner.list_for_tree()] == [
            "node-a-w1:scope_start:e1"
        ]
        owner.close()

    async def test_rows_survive_store_restart(self, db_path: Path) -> None:
        first = CheckpointStore(db_path, root_scope_id=_ROOT)
        await RunStore(db_path).list_runs()
        await first.record(_checkpoint())
        first.close()

        second = CheckpointStore(db_path, root_scope_id=_ROOT)  # 重启加载：新实例读回既有行
        loaded = await second.get("cp-1")
        second.close()
        assert loaded is not None
        assert loaded.workspace_commit == "commit-a1"

    async def test_store_requires_migrated_table(self, tmp_path: Path) -> None:
        bare = CheckpointStore(  # 未经 run 记录库迁移
            tmp_path / "empty" / "events.db", root_scope_id=_ROOT
        )
        with pytest.raises(RuntimeError, match="scope_checkpoints"):
            await bare.record(_checkpoint())
        bare.close()

    async def test_store_requires_tree_binding(self, db_path: Path) -> None:
        with pytest.raises(ValueError, match="root_scope_id"):
            CheckpointStore(db_path, root_scope_id="")


class TestCheckpointRoundtrip:
    async def test_scope_start_roundtrip_all_fields(self, store: CheckpointStore) -> None:
        await store.record(_checkpoint())

        loaded = await store.get("cp-1")
        assert loaded == _checkpoint()
        assert loaded.scope_epoch == 2  # 代次字段按整数回读
        assert loaded.root_epoch == 1
        assert loaded.trigger is CheckpointTrigger.SCOPE_START
        assert loaded.barrier_quality is BarrierQuality.PRECISE
        assert loaded.scope_kind is ScopeKind.MAIN_WRITER
        assert loaded.dispatch_anchor is None  # 非屏障检查点无定位点
        assert loaded.claims == ()

    async def test_before_child_roundtrip_anchor_claims_and_child_map(
        self, store: CheckpointStore
    ) -> None:
        anchor = _anchor()
        await store.record(
            _checkpoint(
                checkpoint_id="cp-group",
                scope_id="node-a",
                trigger=CheckpointTrigger.BEFORE_CHILD,
                barrier_quality=BarrierQuality.LATE_BARRIER,
                dispatch_anchor=anchor,
                child_session_map={"agent-m1": "native-child-1"},
                claims=("op/op_kernel/**", "op/build/autogen/**"),
                workspace_commit="commit-group",
            )
        )

        loaded = await store.get("cp-group")
        assert loaded is not None
        assert loaded.dispatch_anchor == anchor  # 六元组 JSON 往返逐字段一致
        assert loaded.child_session_map == {"agent-m1": "native-child-1"}
        assert loaded.claims == ("op/op_kernel/**", "op/build/autogen/**")
        assert loaded.barrier_quality is BarrierQuality.LATE_BARRIER

    async def test_record_is_idempotent_on_checkpoint_id(
        self, store: CheckpointStore, db_path: Path
    ) -> None:
        await store.record(_checkpoint())
        await store.record(  # 崩溃补账重放：同标识覆盖不报错
            _checkpoint(workspace_commit="commit-a2", file_count=20, byte_size=6000)
        )

        loaded = await store.get("cp-1")
        assert loaded is not None
        assert loaded.workspace_commit == "commit-a2"
        with sqlite3.connect(db_path) as conn:
            count = conn.execute(
                "SELECT count(*) FROM scope_checkpoints WHERE checkpoint_id = 'cp-1'"
            ).fetchone()[0]
        assert count == 1

    async def test_list_for_scope_orders_and_filters(self, store: CheckpointStore) -> None:
        await store.record(
            _checkpoint(checkpoint_id="cp-b", created_at="2026-11-24T10:00:02+00:00")
        )
        await store.record(
            _checkpoint(checkpoint_id="cp-a", created_at="2026-11-24T10:00:01+00:00")
        )
        await store.record(
            _checkpoint(
                checkpoint_id="cp-other",
                scope_id="node-b",
                created_at="2026-11-24T09:00:00+00:00",
            )
        )

        listed = await store.list_for_scope("node-a")
        assert [item.checkpoint_id for item in listed] == ["cp-a", "cp-b"]
        assert [item.scope_id for item in await store.list_for_scope("node-b")] == ["node-b"]
        assert await store.list_for_scope("missing") == []
        assert await store.get("missing") is None

    async def test_list_for_tree_returns_only_own_tree(
        self, store: CheckpointStore, db_path: Path
    ) -> None:
        """树查询以绑定树根限定：根行与嵌套子作用域行命中，他树行排除。"""
        other = CheckpointStore(db_path, root_scope_id=_OTHER_ROOT)
        await store.record(
            _checkpoint(
                checkpoint_id="cp-root",
                scope_id=_ROOT,
                parent_scope_id=None,
                created_at="2026-11-24T10:00:00+00:00",
            )
        )
        await store.record(
            _checkpoint(
                checkpoint_id="cp-child",
                scope_id="node-a",
                created_at="2026-11-24T10:00:01+00:00",
            )
        )
        await other.record(
            _checkpoint(
                checkpoint_id="cp-other-tree",
                scope_id="node-x",
                parent_scope_id=_OTHER_ROOT,
                created_at="2026-11-24T10:00:02+00:00",
            )
        )
        other.close()

        assert [item.checkpoint_id for item in await store.list_for_tree()] == [
            "cp-root",
            "cp-child",
        ]
        empty = CheckpointStore(db_path, root_scope_id="run-9-root")
        assert await empty.list_for_tree() == []
        empty.close()

    async def test_same_checkpoint_id_in_two_trees_never_replaces(
        self, store: CheckpointStore, db_path: Path
    ) -> None:
        """两棵树的同名检查点行并存：按标识读取、按作用域列举与覆盖写都只在本树内生效。"""
        other = CheckpointStore(db_path, root_scope_id=_OTHER_ROOT)
        await store.record(_checkpoint(parent_scope_id=_ROOT, workspace_commit="commit-tree-1"))
        await other.record(
            _checkpoint(parent_scope_id=_OTHER_ROOT, workspace_commit="commit-tree-2")
        )
        await other.record(
            _checkpoint(parent_scope_id=_OTHER_ROOT, workspace_commit="commit-tree-2b")
        )

        own = await store.get("cp-1")
        foreign = await other.get("cp-1")
        assert own is not None and foreign is not None
        assert (own.workspace_commit, foreign.workspace_commit) == (
            "commit-tree-1",
            "commit-tree-2b",
        )
        assert [c.workspace_commit for c in await store.list_for_scope("node-a")] == [
            "commit-tree-1"
        ]
        assert [c.workspace_commit for c in await other.list_for_scope("node-a")] == [
            "commit-tree-2b"
        ]
        other.close()
        with sqlite3.connect(db_path) as conn:
            count = conn.execute(
                "SELECT count(*) FROM scope_checkpoints WHERE checkpoint_id = 'cp-1'"
            ).fetchone()[0]
        assert count == 2

    async def test_attach_child_session_backfills_and_is_idempotent(
        self, store: CheckpointStore
    ) -> None:
        anchor = _anchor()
        await store.record(
            _checkpoint(
                checkpoint_id="cp-group",
                trigger=CheckpointTrigger.BEFORE_CHILD,
                dispatch_anchor=anchor,
                workspace_commit="commit-group",
            )
        )

        await store.attach_child_session("cp-group", "agent-m1", "native-child-1")
        await store.attach_child_session("cp-group", "agent-m2", "native-child-2")
        await store.attach_child_session("cp-group", "agent-m1", "native-child-1")  # 重填幂等

        loaded = await store.get("cp-group")
        assert loaded is not None
        assert loaded.child_session_map == {
            "agent-m1": "native-child-1",
            "agent-m2": "native-child-2",
        }

    async def test_find_child_scope_walks_parent_chain_within_tree(
        self, store: CheckpointStore, db_path: Path
    ) -> None:
        """按子会话原生标识反查：沿父子链走到嵌套层的派发行，他树与空标识不命中。"""
        other = CheckpointStore(db_path, root_scope_id=_OTHER_ROOT)
        await store.record(
            _checkpoint(
                checkpoint_id="cp-node",
                trigger=CheckpointTrigger.BEFORE_CHILD,
                parent_scope_id=_ROOT,
            )
        )
        await store.record(
            _checkpoint(
                checkpoint_id="cp-child",
                scope_id="node-a-c1",
                parent_scope_id="node-a",
                trigger=CheckpointTrigger.BEFORE_CHILD,
            )
        )
        await other.record(
            _checkpoint(
                checkpoint_id="cp-other",
                scope_id="node-x",
                parent_scope_id=_OTHER_ROOT,
                trigger=CheckpointTrigger.BEFORE_CHILD,
            )
        )
        await store.attach_child_session("cp-node", "node-a-c1", "native-child")
        await store.attach_child_session("cp-child", "node-a-c1-c1", "native-grandchild")
        await other.attach_child_session("cp-other", "node-x-c1", "native-elsewhere")

        assert await store.find_child_scope("native-child") == "node-a-c1"
        assert await store.find_child_scope("native-grandchild") == "node-a-c1-c1"
        assert await store.find_child_scope("native-elsewhere") is None
        assert await other.find_child_scope("native-elsewhere") == "node-x-c1"
        assert await store.find_child_scope("") is None
        other.close()

    async def test_attach_rejected_outside_group_checkpoint(self, store: CheckpointStore) -> None:
        await store.record(_checkpoint())
        with pytest.raises(ValueError, match="派发屏障"):
            await store.attach_child_session("cp-1", "agent-m1", "native-child-1")

    async def test_attach_missing_checkpoint_raises(self, store: CheckpointStore) -> None:
        with pytest.raises(LookupError, match="cp-ghost"):
            await store.attach_child_session("cp-ghost", "agent-m1", "native-child-1")


class TestRecordValidation:
    async def test_empty_workspace_commit_rejected(self, store: CheckpointStore) -> None:
        with pytest.raises(ValueError, match="workspace_commit 必填"):
            await store.record(_checkpoint(workspace_commit=""))
        assert await store.get("cp-1") is None  # 拒绝发生在落行前

    async def test_anchor_rejected_outside_before_child(self, store: CheckpointStore) -> None:
        anchor = _anchor()
        with pytest.raises(ValueError, match="派发屏障检查点"):
            await store.record(
                _checkpoint(trigger=CheckpointTrigger.TERMINAL, dispatch_anchor=anchor)
            )

    async def test_late_barrier_rejected_outside_before_child(self, store: CheckpointStore) -> None:
        with pytest.raises(ValueError, match="滞后屏障"):
            await store.record(
                _checkpoint(
                    trigger=CheckpointTrigger.SCOPE_START,
                    barrier_quality=BarrierQuality.LATE_BARRIER,
                )
            )

    async def test_non_positive_epoch_rejected(self, store: CheckpointStore) -> None:
        with pytest.raises(ValueError, match="不得小于 1"):
            await store.record(_checkpoint(scope_epoch=0))
        with pytest.raises(ValueError, match="不得小于 1"):
            await store.record(_checkpoint(root_epoch=0))

    async def test_enum_literals_required(self, store: CheckpointStore) -> None:
        with pytest.raises(ValueError, match="作用域种类枚举"):
            await store.record(_checkpoint(scope_kind="main_writer"))  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="检查点触发枚举"):
            await store.record(_checkpoint(trigger="scope_start"))  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="屏障质量枚举"):
            await store.record(_checkpoint(barrier_quality="precise"))  # type: ignore[arg-type]
