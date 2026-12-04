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

"""单会话工作区宿主测试：接入、终态同步、崩溃重开与实时视图。"""

from __future__ import annotations

import shutil
import sqlite3
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import workflow_controller.core.session_workspace as session_workspace
from workflow_controller.config.settings import SessionTracebackConfig
from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    ScopeCheckpoint,
    ScopeKind,
)
from workflow_controller.core.runs import RunStore
from workflow_controller.core.session_workspace import (
    SessionWorkspaceError,
    SessionWorkspaceHost,
    SessionWorkspaceNotFoundError,
)
from workflow_controller.core.workspace.repository import ROOT_SEED_REF
from workflow_controller.core.workspace.scope_tree import ScopeState
from workflow_controller.core.workspace.tree_registry import WorkspaceTreeRegistry

pytestmark = pytest.mark.asyncio


class Harness:
    """单会话宿主装配：真实 git 与检查点库，会话为替身。"""

    def __init__(self, tmp_path: Path) -> None:
        """建原目录现场并装配宿主与空会话表。"""
        self.db_path = tmp_path / "events.db"
        self.original = tmp_path / "proj"
        self._make_original()
        self.sessions: dict[str, Any] = {}
        self.host = self._new_host()

    def _make_original(self) -> None:
        """用户原目录现场：源码、嵌套日志与构建产物。"""
        self.original.mkdir(parents=True)
        (self.original / "design").mkdir()
        (self.original / "design" / "base.md").write_text("base\n", encoding="utf-8")
        (self.original / "run.log").write_text("root-log\n", encoding="utf-8")
        (self.original / "op" / "build").mkdir(parents=True)
        (self.original / "op" / "build" / "artifact.bin").write_bytes(b"\x00artifact")

    def _new_host(self) -> SessionWorkspaceHost:
        """按本套件的端口装配一个宿主。"""
        return SessionWorkspaceHost(
            checkpoint_db_path=lambda: self.db_path,
            resolve_session=self._resolve_session,
            persist_session=self._persist_session,
        )

    def add_session(
        self,
        session_id: str,
        *,
        cwd: Path | None = None,
        traceback: SessionTracebackConfig | None = None,
    ) -> Any:
        """登记一个假会话（cwd 缺省指原目录）。"""
        session = SimpleNamespace(
            id=session_id,
            config=SimpleNamespace(
                cwd=str(cwd or self.original),
                traceback=traceback if traceback is not None else SessionTracebackConfig(),
            ),
        )
        self.sessions[session_id] = session
        return session

    def managed_dir(self, session_id: str) -> Path:
        """会话托管工作区固定落点。"""
        return self.original / ".workflow-controller" / "scopes" / session_id / "root"

    def tree_dir(self, session_id: str) -> Path:
        """会话树目录。"""
        return self.original / ".workflow-controller" / "scopes" / session_id

    def reopened_host(self) -> SessionWorkspaceHost:
        """注册表丢失后的新宿主装配（模拟重开）。"""
        return self._new_host()

    async def migrate(self) -> None:
        """铺检查点表（统一迁移）。"""
        await RunStore(self.db_path).list_runs()

    async def _resolve_session(self, session_id: str) -> Any:
        """会话查询端口替身：返回登记的假会话。"""
        return self.sessions.get(session_id)

    async def _persist_session(self, session: Any) -> None:
        """落盘端口替身（本套件不断言落盘调用）。"""


async def test_prepare_points_cwd_to_managed_workspace(tmp_path):
    """接入：cwd 指向 root/ 终态检出、原目录保持基线、scope_start 落账。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)

    managed = h.managed_dir("sess-1")
    assert Path(session.config.cwd) == managed
    assert (managed / "design" / "base.md").read_text(encoding="utf-8") == "base\n"
    # 自建路径从 seed 物化（含 *.log）
    assert (managed / "run.log").read_text(encoding="utf-8") == "root-log\n"
    # 原目录保持基线：无托管内容混入
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "base\n"
    assert not (h.original / "design" / "base.md").read_text(encoding="utf-8").startswith("from")
    rows = await h.host.list_checkpoints("sess-1")
    starts = [r for r in rows if r["trigger"] == "scope_start" and r["scope_id"] == "sess-1-main"]
    assert len(starts) == 1 and starts[0]["workspace_commit"]
    assert h.host.owns("sess-1")


async def test_run_period_original_stays_baseline_live_view_tracks(tmp_path):
    """运行期：原目录基线不变；live view 反映托管工作区当前态。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    managed = h.managed_dir("sess-1")
    (managed / "design" / "base.md").write_text("rewritten\n", encoding="utf-8")
    (managed / "design" / "new.md").write_text("fresh\n", encoding="utf-8")

    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "base\n"
    assert not (h.original / "design" / "new.md").exists()
    view = await h.host.live_view("sess-1")
    assert view["state"] == "active"
    paths = {e["path"]: e for e in view["entries"]}
    assert paths["design/new.md"]["type"] == "file"
    assert paths["design/base.md"]["size"] == len("rewritten\n")
    file_view = await h.host.live_view("sess-1", "design/new.md")
    assert file_view["content"] == "fresh\n" and file_view["encoding"] == "utf-8"


async def test_finalize_syncs_terminal_and_prunes_tree(tmp_path):
    """终态：三方同步写回（含删除生效）后整树回收，幂等。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    managed = h.managed_dir("sess-1")
    (managed / "design" / "base.md").write_text("terminal\n", encoding="utf-8")
    (managed / "run.log").unlink()
    (managed / "design" / "new.md").write_text("fresh\n", encoding="utf-8")

    report = await h.host.finalize_session("sess-1")

    assert not report.refused
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "terminal\n"
    assert not (h.original / "run.log").exists()
    assert (h.original / "design" / "new.md").read_text(encoding="utf-8") == "fresh\n"
    assert not h.tree_dir("sess-1").exists()
    # 收尾结论落定：cwd 还原原目录（托管目录已回收）
    assert Path(session.config.cwd) == h.original
    view = await h.host.live_view("sess-1")
    assert view["state"] == "synced"
    assert view["final_sync"]["removed"] == ["run.log"]
    # 幂等：重复收尾返回原结论
    again = await h.host.finalize_session("sess-1")
    assert again == report


async def test_reactivation_after_sync_starts_clean_checkpoint_generation(tmp_path):
    """synced 后重激活：新树代次从头起算，查询面只见当代行，不跨代残留。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    (h.managed_dir("sess-1") / "design" / "base.md").write_text("terminal\n", encoding="utf-8")

    report = await h.host.finalize_session("sess-1")
    assert not report.refused
    # synced 收尾：树、检查点行与作用域记录行一并回收，查询面为空
    assert await h.host.list_checkpoints("sess-1") == []

    # 重激活按新基线重建树：新树代次从头起算，只见当代 scope_start 行
    await h.host.prepare_session(h.sessions["sess-1"])
    assert Path(session.config.cwd) == h.managed_dir("sess-1")
    rows = [r for r in await h.host.list_checkpoints("sess-1") if r["scope_id"] == "sess-1-main"]
    assert [r["trigger"] for r in rows] == ["scope_start"]


async def test_rebuild_after_tree_dir_removed_clears_stale_rows(tmp_path):
    """树目录被外部删除而记录行仍在：全新建树前清掉同根旧代行，查询面不混入上一代。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    # 上一代的终局行还留在表里，树目录却已不在盘上（外部删除 / 回收中断）
    shutil.rmtree(h.tree_dir("sess-1"))
    checkpoints = CheckpointStore(h.db_path)
    await checkpoints.record(
        ScopeCheckpoint(
            checkpoint_id="sess-1-main:terminal:e1",
            scope_id="sess-1-main",
            scope_kind=ScopeKind.MAIN_WRITER,
            parent_scope_id="sess-1-root",
            trigger=CheckpointTrigger.TERMINAL,
            scope_epoch=1,
            root_epoch=1,
            barrier_quality=BarrierQuality.PRECISE,
            workspace_commit="def456",
            created_at="2026-11-20T10:01:00+00:00",
        )
    )
    checkpoints.close()

    reopened = h.reopened_host()
    await reopened.prepare_session(session)

    rows = await reopened.list_checkpoints("sess-1")
    assert {r["trigger"] for r in rows} == {"scope_start"}
    assert any(r["scope_id"] == "sess-1-main" for r in rows)


async def test_finalize_conflict_retains_workspace(tmp_path):
    """外部变化：停止覆盖、冲突路径报告、托管终态保留可查。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    managed = h.managed_dir("sess-1")
    (managed / "design" / "base.md").write_text("terminal\n", encoding="utf-8")
    (h.original / "design" / "base.md").write_text("user edit\n", encoding="utf-8")

    report = await h.host.finalize_session("sess-1")

    assert report.refused
    assert report.conflict_paths == ("design/base.md",)
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "user edit\n"
    assert h.tree_dir("sess-1").exists()  # 托管终态保留
    assert (managed / "design" / "base.md").read_text(encoding="utf-8") == "terminal\n"
    # 冲突保留也是已落定结论：cwd 还原原目录（树保留待查，会话不再运行其中）
    assert Path(session.config.cwd) == h.original
    view = await h.host.live_view("sess-1")
    assert view["state"] == "retained"
    assert view["final_sync"]["conflict_paths"] == ["design/base.md"]

    # 会话续用保留树：重激活后回到运行态（cwd 重新指向托管工作区），
    # 外部变化解除即收尾成功
    await h.host.prepare_session(h.sessions["sess-1"])
    assert Path(session.config.cwd) == managed
    (h.original / "design" / "base.md").write_text("base\n", encoding="utf-8")
    retry = await h.host.finalize_session("sess-1")
    assert not retry.refused
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "terminal\n"
    assert not h.tree_dir("sess-1").exists()
    assert Path(session.config.cwd) == h.original


async def test_baseline_external_addition_survives_sync(tmp_path):
    """基线外用户新增文件：同步不误删。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    (h.original / "user-extra.txt").write_text("keep\n", encoding="utf-8")

    report = await h.host.finalize_session("sess-1")

    assert not report.refused
    assert (h.original / "user-extra.txt").read_text(encoding="utf-8") == "keep\n"


async def test_tree_location_registry_lifecycle(tmp_path):
    """树位置登记行随树生命周期：接入即登记（先于建树），确定性回收（同步/删除）即注销。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    registry = WorkspaceTreeRegistry(h.db_path)
    assert registry.entries() == [("sess-1", h.tree_dir("sess-1").parent)]

    report = await h.host.finalize_session("sess-1")

    assert not report.refused
    assert registry.entries() == []

    # 删除路径同样注销：重新接入后走 cleanup_session 整树回收
    await h.host.prepare_session(session)
    assert registry.entries() == [("sess-1", h.tree_dir("sess-1").parent)]
    await h.host.cleanup_session("sess-1")
    assert not h.tree_dir("sess-1").exists()
    assert registry.entries() == []


async def test_cleanup_after_reopen_removes_tree_by_registry_row(tmp_path):
    """重启后删除崩溃前接入的会话：按登记行找到盘上的树，整树回收并注销。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)

    # 新宿主没有内存登记（模拟守护进程重启），只剩登记行指路
    await h.reopened_host().cleanup_session("sess-1")

    assert not h.tree_dir("sess-1").exists()
    assert WorkspaceTreeRegistry(h.db_path).entries() == []
    checkpoints = CheckpointStore(h.db_path)
    assert await checkpoints.list_for_tree("sess-1-root") == []
    checkpoints.close()


async def test_failed_fresh_prepare_leaves_no_tree_and_no_registry_row(tmp_path, monkeypatch):
    """全新建树失败：半成品树连同登记行一并回收，不留无主目录。"""

    async def failing_initialize(self: session_workspace.SessionWorkspaceTree) -> None:
        """模拟建树中途失败：留下半成品目录后抛错。"""
        self.tree_dir.mkdir(parents=True)
        raise RuntimeError("建树失败注入")

    monkeypatch.setattr(session_workspace.SessionWorkspaceTree, "initialize", failing_initialize)
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")

    with pytest.raises(RuntimeError, match="建树失败注入"):
        await h.host.prepare_session(session)

    assert not h.tree_dir("sess-1").exists()
    assert WorkspaceTreeRegistry(h.db_path).entries() == []
    assert not h.host.owns("sess-1")


@pytest.mark.parametrize(
    "initialized", [False, True], ids=["killed-before-init", "killed-during-import"]
)
async def test_half_built_tree_is_discarded_and_rebuilt_on_prepare(tmp_path, initialized):
    """首次基线导入途中被杀（私有仓目录已在、根 seed 引用未落）：下次接入清理重建。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    tree_dir = h.tree_dir("sess-1")
    repo_dir = tree_dir / "repo.git"
    repo_dir.mkdir(parents=True)
    (tree_dir / "tree-config.json").write_text("{}", encoding="utf-8")
    if initialized:
        git = shutil.which("git")
        assert git, "测试需要 git 可执行文件"
        subprocess.run([git, "init", "--quiet", "--bare", str(repo_dir)], check=True)

    entry = await h.host.prepare_session(session)

    assert Path(session.config.cwd) == h.managed_dir("sess-1")
    assert (h.managed_dir("sess-1") / "design" / "base.md").read_text(encoding="utf-8") == "base\n"
    assert await entry.tree.repository.resolve_ref(ROOT_SEED_REF) is not None


async def test_finalize_restores_configured_cwd_text(tmp_path):
    """收尾后 cwd 还原为接入时配置的原文：经符号链接路径接入的会话不被换成真实路径。"""
    real = tmp_path / "real-project"
    real.mkdir()
    (real / "a.txt").write_text("base\n", encoding="utf-8")
    link = tmp_path / "project-link"
    link.symlink_to(real, target_is_directory=True)
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1", cwd=link)

    await h.host.prepare_session(session)
    managed = real / ".workflow-controller" / "scopes" / "sess-1" / "root"
    assert Path(session.config.cwd) == managed  # 树落真实路径下
    report = await h.host.finalize_session("sess-1")

    assert not report.refused
    assert session.config.cwd == str(link)


async def test_crash_reopen_recovers_tree(tmp_path):
    """崩溃重开：注册表丢失后从作用域记录表重建，工作区续用。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    managed = h.managed_dir("sess-1")
    (managed / "design" / "base.md").write_text("in-flight\n", encoding="utf-8")

    fresh_host = h.reopened_host()
    await fresh_host.prepare_session(session)

    assert Path(session.config.cwd) == managed
    assert (managed / "design" / "base.md").read_text(encoding="utf-8") == "in-flight\n"
    rows = [
        r for r in await fresh_host.list_checkpoints("sess-1") if r["scope_id"] == "sess-1-main"
    ]
    assert rows
    # 重建后终态同步照常收尾
    report = await fresh_host.finalize_session("sess-1")
    assert not report.refused
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "in-flight\n"


async def test_crash_window_between_prepare_and_checkpoint_row(tmp_path):
    """崩溃窗（建区已落账、scope_start 检查点行未落）：重开清理半成品后重建主写者。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    entry = await h.host.prepare_session(session)
    # 砍掉主写者的 scope_start 行：记录行仍在（建区已落账），工作区/分支也仍在盘上
    conn = sqlite3.connect(h.db_path)
    conn.execute(
        "DELETE FROM scope_checkpoints WHERE scope_id = ?", (entry.tree.main_writer_scope_id,)
    )
    conn.commit()
    conn.close()

    fresh_host = h.reopened_host()
    await fresh_host.prepare_session(session)

    assert Path(session.config.cwd) == h.managed_dir("sess-1")
    assert (h.managed_dir("sess-1") / "design" / "base.md").exists()
    rows = [
        r for r in await fresh_host.list_checkpoints("sess-1") if r["scope_id"] == "sess-1-main"
    ]
    assert len(rows) == 1  # 重建后的新 scope_start 行


async def test_reopen_after_terminal_integration_rebuilds_main_writer(tmp_path, monkeypatch):
    """终态集成后、同步前崩溃重开：主写者按已集成重建，废弃后在当前头重建，收尾照常。"""
    h = Harness(tmp_path)
    await h.migrate()
    session = h.add_session("sess-1")
    await h.host.prepare_session(session)
    (h.managed_dir("sess-1") / "design" / "base.md").write_text("terminal\n", encoding="utf-8")

    async def crashing(*_args: object, **_kwargs: object) -> None:
        """模拟终态同步前崩溃。"""
        raise RuntimeError("崩溃注入：集成后、同步前")

    monkeypatch.setattr(session_workspace, "sync_terminal_to_original", crashing)
    with pytest.raises(RuntimeError, match="崩溃注入"):
        await h.host.finalize_session("sess-1")
    monkeypatch.undo()

    fresh_host = h.reopened_host()
    entry = await fresh_host.prepare_session(session)

    report = entry.tree.recovery_report
    assert report is not None and report.degraded == []  # 已集成的主写者不按活动重建
    writer = await entry.tree.manager.get_scope(entry.tree.main_writer_scope_id)
    assert (writer.state, writer.scope_epoch) == (ScopeState.ACTIVE, 2)  # 废弃换代后重建
    assert (h.managed_dir("sess-1") / "design" / "base.md").read_text(
        encoding="utf-8"
    ) == "terminal\n"
    # 再次收尾：新代次的集成操作不与崩溃前的操作号相撞
    synced = await fresh_host.finalize_session("sess-1")
    assert not synced.refused
    assert (h.original / "design" / "base.md").read_text(encoding="utf-8") == "terminal\n"


async def test_live_view_missing_session_rejected(tmp_path):
    """未接入会话的实时视图按查询面 404 拒绝。"""
    h = Harness(tmp_path)
    with pytest.raises(SessionWorkspaceNotFoundError):
        await h.host.live_view("nobody")


async def test_workspace_mode_only(tmp_path):
    """snapshot 模式由插件提供，内核通道对它显式拒绝。"""
    h = Harness(tmp_path)
    session = h.add_session("sess-1", traceback=SessionTracebackConfig(mode="snapshot_compatible"))
    with pytest.raises(SessionWorkspaceError):
        await h.host.prepare_session(session)
    assert not h.tree_dir("sess-1").exists()
