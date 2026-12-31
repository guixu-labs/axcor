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

"""B3 恢复的内核单测：repository 的私有仓重建动作（真实 git）与恢复服务在合成归档上的五步。

合成 run 不经 graph 驱动：工厂没有 ``rebase_snapshot`` 时快照原样写回；记录切片的路径列
（第 1、4、5 处）由 ``import_ledger_slice`` 按映射改写；工作区文件（第 6、7、8 处）与私有仓
由 ``repository.py`` 的新方法落地（``init_from_bundle`` 取回 clone 会丢的引用、根检出与集成线
比对、reset 时清未跟踪文件、指定文件提交到集成线、worktree 重建并应用 WIP）。graph 侧的端到端见
``packages/plugins/graph/tests/test_state_restore_service.py``。
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import sqlite3
import tarfile
import tracemalloc
import zlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from workflow_controller.core.checkpoints import (
    BarrierQuality,
    CheckpointStore,
    CheckpointTrigger,
    ScopeCheckpoint,
)
from workflow_controller.core.run_restore import (
    JOURNAL_NAME,
    W_ENVIRONMENT_UNVERIFIED,
    W_ROOT_NOT_CLEAN,
    RestoreConflictError,
    RestoreIncompatibleError,
    RestoreWorkdirError,
    RunRestoreService,
)
from workflow_controller.core.run_state_export import (
    STATE_ARCHIVE_NAME,
    RunStateExporter,
    WorkspaceArchiveHooks,
)
from workflow_controller.core.runs import RunStatus, RunStore
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    ROOT_SEED_REF,
    WorkspaceRepository,
    WorkspaceRepositoryError,
    run_git,
)
from workflow_controller.core.workspace.scope_ledger import ScopeLedgerStore, tree_root_scope_id
from workflow_controller.core.workspace.scope_tree import (
    ScopeGateState,
    ScopeKind,
    ScopeRecord,
    ScopeState,
)
from workflow_controller.plugin.run_driver import remap_path
from workflow_controller.store.event_store import EventStore

_NOW = "2026-12-30T00:00:00+00:00"


def _rows(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


async def _git(repo: WorkspaceRepository, *args: str) -> str:
    return (await run_git(list(args), git_dir=repo.repo_dir)).decode().strip()


async def _seed_bundle(root: Path) -> tuple[WorkspaceRepository, str]:
    """一棵带活动作用域与 WIP 的私有仓，打成 bundle；返回源仓与 bundle 路径。"""
    root.mkdir()
    (root / "a.txt").write_text("a\n")
    source = WorkspaceRepository(root, "0b1c2d3e4f50")
    refs = await source.import_baseline(writer_local_pathspecs=[])
    scope = await source.create_scope_workspace("n1-w1", base_commit=refs.integration_head)
    (scope.path / "wip.txt").write_text("uncommitted\n")
    await source.archive_wip("n1-w1", scope.path)
    bundle = root.parent / "repo.bundle"
    await source.archive_bundle(bundle)
    return source, str(bundle)


async def test_repository_rebuilds_from_bundle_root_line_and_worktrees(tmp_path: Path) -> None:
    """init_from_bundle：建仓→校验→fetch refs/*:refs/*（clone 会丢的检查点与归档引用都在）；
    root_matches_line 的判定（缺文件、未跟踪、被忽略文件与 git status 同语义）；checkout_root；
    commit_root_files 落账增删改且无变化不提交；rebuild_worktrees 建区并把 WIP 留作未提交改动。"""
    source, bundle = await _seed_bundle(tmp_path / "src")
    garbage = tmp_path / "garbage.bundle"
    garbage.write_bytes(b"not a bundle")
    scratch = tmp_path / "scratch.git"

    # verify_bundle 在一次性空仓里校验：失败抛错，两种结局都不留仓
    await WorkspaceRepository.verify_bundle(Path(bundle), scratch)
    assert not scratch.exists()
    with pytest.raises(WorkspaceRepositoryError, match="fetch"):
        await WorkspaceRepository.verify_bundle(garbage, scratch)
    assert not scratch.exists()
    # 包头完好、pack 区翻一字节：git bundle verify 照样"okay"（只核包头与引用清单），
    # 真取一遍（fetch → index-pack）才失败；同样不留仓
    corrupted = bytearray(Path(bundle).read_bytes())
    corrupted[len(corrupted) // 2] ^= 0xFF
    bad = tmp_path / "corrupted.bundle"
    bad.write_bytes(corrupted)
    with pytest.raises(WorkspaceRepositoryError, match="fetch"):
        await WorkspaceRepository.verify_bundle(bad, scratch)
    assert not scratch.exists()

    work = tmp_path / "work"
    target = WorkspaceRepository(work, "a" * 12)
    await target.init_from_bundle(Path(bundle))
    for ref in (
        ROOT_SEED_REF,
        ROOT_INTEGRATION_REF,
        "refs/archive/n1-w1/wip",
        "refs/heads/scope/n1-w1",
    ):
        assert await target.resolve_ref(ref) is not None, ref
    assert await _git(target, "symbolic-ref", "HEAD") == ROOT_INTEGRATION_REF
    with pytest.raises(WorkspaceRepositoryError, match="已存在"):
        await target.init_from_bundle(Path(bundle))

    # 目录不存在视为相等；空目录（建仓时连带建出）：缺文件不算改动（missing_ok），严格判不算相等
    assert await WorkspaceRepository(tmp_path / "absent", "b" * 12).root_matches_line()
    assert work.is_dir()
    assert await target.root_matches_line(missing_ok=True)
    assert not await target.root_matches_line()
    await target.checkout_root()
    assert (work / "a.txt").read_text() == "a\n"
    assert await target.root_matches_line()

    # 未跟踪文件算改动（可排除）；修改后 commit_root_files 落账；删除也落账；无变化不产生提交
    (work / "notes.txt").write_text("n\n")
    assert not await target.root_matches_line()
    assert await target.root_matches_line((":(exclude)notes.txt",))
    (work / "notes.txt").unlink()
    head = await target.resolve_ref(ROOT_INTEGRATION_REF)
    assert await target.commit_root_files([work / "a.txt"], "no-op") == head
    # 空路径集：不得落成无路径的 add -A（那是整棵工作目录）——不产生提交、集成线树不变、
    # 未跟踪文件与私有仓目录都还在集成线之外
    (work / "untracked.txt").write_text("u\n")
    tree_before = await _git(target, "rev-parse", f"{ROOT_INTEGRATION_REF}^{{tree}}")
    assert await target.commit_root_files([], "empty") == head
    assert await _git(target, "rev-parse", f"{ROOT_INTEGRATION_REF}^{{tree}}") == tree_before
    assert not await target.root_matches_line()
    (work / "untracked.txt").unlink()
    assert await target.root_matches_line()
    (work / "a.txt").write_text("changed\n")
    (work / "new.txt").write_text("new\n")
    assert not await target.root_matches_line()
    committed = await target.commit_root_files([work / "a.txt", work / "new.txt"], "rebind")
    assert committed != head
    assert await target.root_matches_line()
    assert await _git(target, "log", "-1", "--pretty=%s", ROOT_INTEGRATION_REF) == "rebind"
    (work / "new.txt").unlink()
    assert not await target.root_matches_line()
    removed = await target.commit_root_files([work / "new.txt"], "drop prompt")
    assert removed != committed
    assert await target.root_matches_line()

    # 重建作用域 worktree：分支在，WIP 留作未提交改动（索引回到分支头）；落点已存在即拒绝
    spec = ("n1-w1", target.workspace_dir_for("n1-w1"), "scope/n1-w1")
    await target.rebuild_worktrees([spec])
    wip_file = spec[1] / "wip.txt"
    assert (spec[1] / ".git").is_file() and wip_file.read_text() == "uncommitted\n"
    assert b"?? wip.txt" in await run_git(["status", "--porcelain"], cwd=spec[1])
    assert await _git(target, "rev-parse", "refs/heads/scope/n1-w1") == await _git(
        source, "rev-parse", "refs/heads/scope/n1-w1"
    )
    with pytest.raises(WorkspaceRepositoryError, match="已存在"):
        await target.rebuild_worktrees([spec])

    # 被忽略文件与 git status --porcelain 同语义：不在集成线上的被忽略文件不算改动；集成线上有的
    # （基线以 add -A --force 捕获）照常比对——改了算改动，缺了 missing_ok 放行、严格判不算相等
    (work / ".gitignore").write_text("ignored/\n")
    await target.commit_root_files([work / ".gitignore"], "ignore")
    (work / "ignored").mkdir()
    (work / "ignored" / "x").write_text("local only\n")
    assert await target.root_matches_line()
    (work / "ignored" / "y").write_text("on line\n")
    await target.commit_root_files([work / "ignored" / "y"], "ignored but tracked")
    assert await target.root_matches_line()
    (work / "ignored" / "y").write_text("edited\n")
    assert not await target.root_matches_line(missing_ok=True)
    (work / "ignored" / "y").unlink()
    assert await target.root_matches_line(missing_ok=True)
    assert not await target.root_matches_line()


# ── 恢复服务：合成归档（真实私有仓 + 真实导出器），无 graph 驱动 ───────────


class _Layout:
    """A 侧的合成 run：$SKILLS 根（入口 skill 带 skills.json 标记）、agents、工作目录（带私有仓、
    状态文件与用户提示）、run 根冻结程序、成员会话行、驱动快照与一棵带活动作用域的树。
    session_id / gitignore 可换：同一实例要接受两份不同归档时，成员会话 id 不能相同；
    reset 恢复要核对被忽略文件时，基线里得有 .gitignore。"""

    def __init__(self, tmp: Path, *, session_id: str = "s1", gitignore: str | None = None) -> None:
        self.tmp = tmp
        self.session_id = session_id
        self.skills = tmp / "skills"
        self.entry = self.skills / "entry-skill" / "workflows" / "op.yaml"
        self.entry.parent.mkdir(parents=True)
        self.entry.write_text("format: fake@1\nnodes: []\n")
        (self.skills / "entry-skill" / "skills.json").write_text('{"version": 1}\n')
        (self.skills / "sibling").mkdir()
        (self.skills / "sibling" / "SKILL.md").write_text("# sibling\n")
        self.agents = tmp / "agents"
        self.agents.mkdir()
        (self.agents / "a.md").write_text("agent a\n")
        self.work = tmp / "wd"
        self.work.mkdir()
        (self.work / "README.md").write_text("base\n")
        if gitignore is not None:
            (self.work / ".gitignore").write_text(gitignore)
        self.store = RunStore(tmp / ".workflow-controller" / "events.db")
        self.events = EventStore(self.tmp / ".workflow-controller" / "events.db")

    def run_root(self, run_id: str) -> Path:
        return self.tmp / ".workflow-controller" / "runs" / run_id

    async def seed(self) -> str:
        run = await self.store.create(
            str(self.entry),
            "fake@1",
            status=RunStatus.PAUSED,
            work_dir=str(self.work),
            labels={"team": "x"},
        )
        program = self.run_root(run.run_id) / "program"
        program.mkdir(parents=True)
        (program / "op.yaml").write_text("format: fake@1\nnodes: []\n")
        (program / ".workflow-controller-entry").write_text("op.yaml\n")
        prompt = self.work / ".workflow" / run.run_id / "user_prompt.md"
        prompt.parent.mkdir(parents=True)
        prompt.write_text("do the thing\n")
        status = self.work / ".workflow" / "status.json"
        status.write_text(
            json.dumps(
                {
                    "workflow": str(self.entry),
                    "work_dir": str(self.work),
                    "user_prompt": str(prompt),
                    "extra": "kept",
                }
            )
            + "\n"
        )
        repo = WorkspaceRepository(self.work, run.run_id)
        refs = await repo.import_baseline(writer_local_pathspecs=[])
        scope = await repo.create_scope_workspace("n1-w1", base_commit=refs.integration_head)
        (scope.path / "wip.txt").write_text("uncommitted\n")
        await repo.archive_wip("n1-w1", scope.path)
        repo.tree_dir.mkdir(parents=True, exist_ok=True)
        (repo.tree_dir / "tree-config.json").write_text(
            json.dumps({"root_dir": str(self.work), "conflict_policy": "git_merge"}),
            encoding="utf-8",
        )
        (repo.tree_dir / "oplog.json").write_text('{"operations": {}}\n', encoding="utf-8")
        self.tree_dir = repo.tree_dir
        self.scope_path = scope.path
        await self.events.upsert_roster(
            {
                "id": self.session_id,
                "name": self.session_id,
                "role": "executor",
                "state": "idle",
                "loop_status": "no",
                "config_json": json.dumps({"cwd": str(scope.path), "run_id": run.run_id}),
                "created_at": _NOW,
                "last_activity": _NOW,
            }
        )
        await self.store.attach_session(
            run.run_id, self.session_id, role="executor", context="node=n1"
        )
        self.blob = {
            "schema_version": 1,
            "yaml_path": str(program / "op.yaml"),
            "work_dir": str(self.work),
            "agents_dir_base": str(self.entry.parent),
            "user_prompt_path": str(prompt),
            "state": {"nodes": {"n1": {"workspace_path": str(scope.path)}}},
        }
        await self.store.save_driver_state(run.run_id, self.blob)
        root = tree_root_scope_id(run.run_id)
        ledger = ScopeLedgerStore(self.store.db_path, root_scope_id=root)
        await ledger.upsert(
            [
                ScopeRecord(
                    scope_id=root,
                    parent_scope_id=None,
                    scope_kind=ScopeKind.ROOT,
                    owner_ref=None,
                    workspace_ref=str(self.work),
                    scope_base_commit=None,
                    integration_base_commit=refs.integration_head,
                    scope_epoch=1,
                    root_epoch=1,
                    gate_state=ScopeGateState.RUNNING,
                    state=ScopeState.ACTIVE,
                    created_at=_NOW,
                ),
                ScopeRecord(
                    scope_id="n1-w1",
                    parent_scope_id=root,
                    scope_kind=ScopeKind.MAIN_WRITER,
                    owner_ref="n1#0",
                    workspace_ref=f"{scope.path}|{scope.branch}",
                    scope_base_commit=scope.base_commit,
                    integration_base_commit=refs.integration_head,
                    scope_epoch=1,
                    root_epoch=1,
                    gate_state=ScopeGateState.RUNNING,
                    state=ScopeState.ACTIVE,
                    created_at=_NOW,
                ),
            ]
        )
        ledger.close()
        checkpoints = CheckpointStore(self.store.db_path, root_scope_id=root)
        await checkpoints.record(
            ScopeCheckpoint(
                checkpoint_id=f"{root}:scope_start:e1",
                scope_id=root,
                scope_kind=ScopeKind.ROOT,
                parent_scope_id=None,
                scope_epoch=1,
                root_epoch=1,
                trigger=CheckpointTrigger.SCOPE_START,
                barrier_quality=BarrierQuality.PRECISE,
                workspace_commit=refs.integration_head,
                integration_commit=refs.integration_head,
                orchestration_state_ref="driver-snapshot:1",
                created_at=_NOW,
            )
        )
        checkpoints.close()
        return run.run_id


def _exporter(layout: _Layout) -> RunStateExporter:
    """导出器带真实私有仓钩子（WIP、bundle、种子读取都走 repository.py）。"""

    def repo_of(run: Any) -> WorkspaceRepository:
        return WorkspaceRepository(Path(run.work_dir), run.run_id)

    def tree_dir(run: Any) -> Path | None:
        repo = repo_of(run)
        return repo.tree_dir if repo.repo_dir.is_dir() else None

    async def archive_wip(run: Any, scope_rows: Any) -> None:
        for row in scope_rows:
            if row["scope_kind"] != ScopeKind.ROOT and row["state"] in (
                "active",
                "awaiting_integration",
            ):
                path = str(row["workspace_ref"]).rpartition("|")[0]
                await repo_of(run).archive_wip(str(row["scope_id"]), Path(path))

    async def archive_bundle(run: Any, dest: Path) -> None:
        await repo_of(run).archive_bundle(dest)

    async def read_seed_file(run: Any, relative_path: str) -> bytes | None:
        return await repo_of(run).read_seed_file(relative_path)

    return RunStateExporter(
        run_store=layout.store,
        run_root=layout.run_root,
        factory_lookup=lambda fmt: None,
        config=SimpleNamespace(agents_path=str(layout.agents)),
        workspace=WorkspaceArchiveHooks(tree_dir, archive_wip, archive_bundle, read_seed_file),
    )


class _Target:
    """B 侧实例：新记录库、新 runs 根；协调器与工厂是替身（记录调用）。"""

    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.store = RunStore(tmp / ".workflow-controller" / "events.db")
        self.coordinator = SimpleNamespace(delete_run=AsyncMock(), recover_run=AsyncMock())
        self.rebases: list[Any] = []

    def run_root(self, run_id: str) -> Path:
        return self.tmp / ".workflow-controller" / "runs" / run_id

    def factory(self, fmt: str) -> Any:
        return SimpleNamespace(rebase_snapshot=self._rebase) if fmt == "fake@1" else None

    def _rebase(self, blob: Any, path_map: dict[str, str]) -> dict[str, Any]:
        self.rebases.append((blob, path_map))
        return {**blob, "work_dir": remap_path(blob["work_dir"], path_map)}

    def service(self, *, with_rebaser: bool = True) -> RunRestoreService:
        async def guarded(fmt: str, fn: Any, *args: Any) -> Any:
            return fn(*args)

        return RunRestoreService(
            run_store=self.store,
            run_root_fn=self.run_root,
            coordinator=self.coordinator,
            factory_lookup=self.factory if with_rebaser else lambda fmt: None,
            guarded_call=guarded,
            workspace_for=lambda root_dir, tree_id: WorkspaceRepository(root_dir, tree_id),
            workspace_error=WorkspaceRepositoryError,
        )


async def test_restore_service_five_steps_without_driver_hook(tmp_path: Path) -> None:
    """合成归档经五步恢复：记录路径列改写（无 rebase_snapshot 的工厂原样写回快照）、labels、
    run 根与树目录物化、status.json 三键重写并落账、worktree 与 WIP、journal；同实例二次恢复
    因成员会话冲突拒绝且零写入。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"

    result = await b.service(with_rebaser=False).restore(archive, work_dir=str(work))
    new_id = result.run_id
    assert (result.parent_run_id, result.work_dir, result.warnings) == (
        run_id,
        str(work.resolve()),
        (W_ENVIRONMENT_UNVERIFIED,),
    )
    run = await b.store.get(new_id)
    assert run.status == "paused"
    assert run.labels["parent_run_id"] == run_id and run.labels["origin"] == "restored"
    assert run.labels["team"] == "x"
    assert run.labels["parent_state_id"] == hashlib.sha256(archive.read_bytes()).hexdigest()
    assert json.loads(run.labels["restore_paths"]) == {
        "work_dir": str(a.work),
        "program_ref": str(a.entry),
        "run_root": str(a.run_root(run_id)),
    }
    run_root = b.run_root(new_id)
    # 1 runs 两列；快照原样写回（工厂没有钩子）
    assert run.program_ref == str(run_root / "definition" / "entry-skill" / "workflows" / "op.yaml")
    assert run.work_dir == str(work.resolve())
    assert await b.store.load_driver_state(new_id) == a.blob
    assert b.rebases == []
    # 4 成员 cwd、5 作用域引用与根标识
    cwd = json.loads(
        _rows(b.store.db_path, "SELECT config_json FROM sessions WHERE id = 's1'")[0]["config_json"]
    )["cwd"]
    scopes = _rows(
        b.store.db_path, "SELECT * FROM scopes WHERE root_scope_id = ?", (f"{new_id}-root",)
    )
    assert len(scopes) == 2 and {r["scope_id"] for r in scopes} == {f"{new_id}-root", "n1-w1"}
    assert all(r["parent_scope_id"] in (None, f"{new_id}-root") for r in scopes)
    new_tree = work.resolve() / ".workflow-controller" / "scopes" / new_id
    assert {r["workspace_ref"] for r in scopes} == {
        str(work.resolve()),
        f"{new_tree}/workspaces/n1-w1|scope/n1-w1",
    }
    assert cwd == f"{new_tree}/workspaces/n1-w1"
    assert _rows(b.store.db_path, "SELECT checkpoint_id FROM scope_checkpoints") == [
        {"checkpoint_id": f"{new_id}-root:scope_start:e1"}
    ]
    # 6/7/8 工作区文件：tree-config.root_dir、status.json 三键（其余键保留）、新提示在位旧提示已删
    assert json.loads((new_tree / "tree-config.json").read_text())["root_dir"] == str(
        work.resolve()
    )
    assert (new_tree / "oplog.json").is_file()
    status = json.loads((work / ".workflow" / "status.json").read_text())
    assert status == {
        "workflow": run.program_ref,
        "work_dir": str(work.resolve()),
        "user_prompt": str(work.resolve() / ".workflow" / new_id / "user_prompt.md"),
        "extra": "kept",
    }
    assert (work / ".workflow" / new_id / "user_prompt.md").read_text() == "do the thing\n"
    assert not (work / ".workflow" / run_id).exists()
    # 物化与落账：run 根三目录在；根检出干净；集成线多一个重绑定提交；worktree 的 WIP 未提交
    for rel in ("definition/entry-skill/skills.json", "agents/a.md", "program/op.yaml"):
        assert (run_root / rel).is_file(), rel
    repo = WorkspaceRepository(work, new_id)
    assert await repo.root_matches_line()
    assert await _git(repo, "log", "-1", "--pretty=%s", ROOT_INTEGRATION_REF) == (
        "restore: rebind workflow status"
    )
    assert (new_tree / "workspaces" / "n1-w1" / "wip.txt").read_text() == "uncommitted\n"
    assert b"?? wip.txt" in await run_git(
        ["status", "--porcelain"], cwd=new_tree / "workspaces" / "n1-w1"
    )
    # 步 5 的运行时段经协调器；journal 一行
    b.coordinator.recover_run.assert_awaited_once_with(new_id)
    b.coordinator.delete_run.assert_not_awaited()
    entries = _journal(b.tmp)
    assert [(e["new_run_id"], e["run_root"], e["work_dir"]) for e in entries] == [
        (new_id, str(run_root), str(work.resolve()))
    ]
    assert not list((b.tmp / ".workflow-controller" / "runs" / ".restore-staging").iterdir())

    # 同实例二次恢复：成员会话已在本库 → 409，零写入
    with pytest.raises(RestoreConflictError):
        await b.service().restore(archive, work_dir=str(tmp_path / "b" / "wd2"))
    assert len(await b.store.list_runs(include_implicit=True)) == 1
    assert len(_journal(b.tmp)) == 1


async def test_restore_service_uses_rebaser_hook_and_guards_work_dir(tmp_path: Path) -> None:
    """工厂有 rebase_snapshot 时快照经钩子改写后入库；脏目录 409 且不留树目录，reset 放行且无告警。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    work.mkdir(parents=True)
    (work / "README.md").write_text("edited by someone\n")

    with pytest.raises(RestoreWorkdirError, match="未提交改动"):
        await b.service().restore(archive, work_dir=str(work))
    assert not (work / ".workflow-controller").exists()
    assert await b.store.list_runs(include_implicit=True) == []

    result = await b.service().restore(archive, work_dir=str(work), reset=True)
    snapshot = await b.store.load_driver_state(result.run_id)
    assert snapshot["work_dir"] == str(work.resolve())
    assert snapshot["yaml_path"] == a.blob["yaml_path"]  # 替身钩子只改 work_dir
    assert (len(b.rebases), b.rebases[0][0]) == (1, a.blob)
    # README.md 在集成线上：reset 覆盖后根检出干净，没有需要告警的残留
    assert result.warnings == (W_ENVIRONMENT_UNVERIFIED,)


async def test_restore_reset_removes_untracked_but_keeps_ignored_nested_and_user_git(
    tmp_path: Path,
) -> None:
    """reset = 让目录等于归档状态：read-tree 覆盖集成线上的文件之后 clean_untracked 删掉未跟踪的
    notes.txt 与用户仓自己跟踪但不在集成线上的 mine.txt（未跟踪以集成线为准；用户仓历史不动）；
    被 .gitignore 忽略的 build/out.txt、嵌套 git 仓 vendor/x/（git 单个 -f 跳过）、用户 .git
    （git 的特殊路径）与 .workflow-controller/ 里的私有仓（-e 保护）都保留。留下的嵌套仓让根检出
    仍与集成线不符（与回滚受理前的 git status 同语义），告警如实；被忽略的文件不算改动，移走嵌套仓
    后根检出就与集成线相符。"""
    a = _Layout(tmp_path / "a", gitignore="build/\n")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    work.mkdir(parents=True)
    # 用户仓：真 git init 并提交基线里的同一份 README.md，另提交一个不在集成线上的 mine.txt
    await run_git(["init", "-q", "."], cwd=work)
    (work / "README.md").write_text("base\n")
    (work / "mine.txt").write_text("committed in the user repo\n")
    await run_git(["add", "README.md", "mine.txt"], cwd=work)
    await run_git(["commit", "-q", "-m", "init"], cwd=work)
    user_head = (await run_git(["rev-parse", "HEAD"], cwd=work)).decode().strip()
    (work / "notes.txt").write_text("untracked\n")
    (work / "build").mkdir()
    (work / "build" / "out.txt").write_text("ignored\n")
    nested = work / "vendor" / "x"
    nested.mkdir(parents=True)
    await run_git(["init", "-q", "."], cwd=nested)
    (nested / "f.txt").write_text("v\n")
    await run_git(["add", "f.txt"], cwd=nested)
    await run_git(["commit", "-q", "-m", "v"], cwd=nested)

    result = await b.service().restore(archive, work_dir=str(work), reset=True)
    assert result.warnings == (W_ENVIRONMENT_UNVERIFIED, W_ROOT_NOT_CLEAN)
    assert not (work / "notes.txt").exists()
    assert (work / "build" / "out.txt").read_text() == "ignored\n"
    assert (nested / ".git").is_dir() and (nested / "f.txt").read_text() == "v\n"
    assert (work / ".git" / "HEAD").is_file()
    assert (await run_git(["rev-parse", "HEAD"], cwd=work)).decode().strip() == user_head
    # 用户仓自己跟踪但不在集成线上的文件同样算未跟踪：被删；用户仓历史不动，可从那里恢复
    assert not (work / "mine.txt").exists()
    assert (await run_git(["show", "HEAD:mine.txt"], cwd=work)).decode().strip() == (
        "committed in the user repo"
    )
    tree = work / ".workflow-controller" / "scopes" / result.run_id
    assert (tree / "repo.git" / "HEAD").is_file() and (tree / "tree-config.json").is_file()
    repo = WorkspaceRepository(work, result.run_id)
    assert not await repo.root_matches_line()
    shutil.rmtree(work / "vendor")  # 嵌套仓移走后，被忽略的 build/ 不再让根检出与集成线不符
    assert await repo.root_matches_line()
    assert (work / "build" / "out.txt").read_text() == "ignored\n"


async def test_restore_into_dir_with_ignored_files_is_not_dirty(tmp_path: Path) -> None:
    """非 reset 路径：目录等于集成线、另有被 .gitignore 忽略的 node_modules/x.js → 不算未提交改动
    （与回滚受理前的 git status --porcelain 同语义），不 409、无告警，忽略文件原样保留。"""
    a = _Layout(tmp_path / "a", gitignore="node_modules/\n")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    shutil.copytree(a.work, work, ignore=shutil.ignore_patterns(".workflow-controller"))
    (work / "node_modules").mkdir()
    (work / "node_modules" / "x.js").write_text("ignored\n")

    result = await b.service().restore(archive, work_dir=str(work))
    assert result.warnings == (W_ENVIRONMENT_UNVERIFIED,)
    assert (work / "node_modules" / "x.js").read_text() == "ignored\n"
    assert await WorkspaceRepository(work, result.run_id).root_matches_line()


async def test_restore_refuses_commit_less_nested_repo_as_dirty(tmp_path: Path) -> None:
    """非 reset：目录里有仅 init 无提交的嵌套仓——git add -A 装不进索引（does not have a commit
    checked out），root_matches_line 视为不符 → RestoreWorkdirError（409 语义），不是私有仓操作
    失败的 422；零写入，用户的目录原样。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    nested = work / "vendor" / "x"
    nested.mkdir(parents=True)
    await run_git(["init", "-q", "."], cwd=nested)
    (nested / "draft.txt").write_text("wip\n")

    with pytest.raises(RestoreWorkdirError, match="未提交改动"):
        await b.service().restore(archive, work_dir=str(work))
    assert await b.store.list_runs(include_implicit=True) == []
    assert not (work / ".workflow-controller").exists()
    assert not (work / "README.md").exists()  # 全新检出的文件也没落
    assert (nested / ".git").is_dir() and (nested / "draft.txt").read_text() == "wip\n"


async def test_restore_reset_keeps_commit_less_nested_repo_and_warns(tmp_path: Path) -> None:
    """reset：未跟踪的 notes.txt 被清（git clean 对无提交的嵌套仓同样跳过），末尾 root_matches_line
    对装不进索引的嵌套仓视为不符 → 恢复成功且告警 root_checkout_not_clean，不再以私有仓操作失败
    回滚成 422（那会在用户文件已删之后再让恢复失败）。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    work.mkdir(parents=True)
    (work / "notes.txt").write_text("untracked\n")
    nested = work / "vendor" / "x"
    nested.mkdir(parents=True)
    await run_git(["init", "-q", "."], cwd=nested)
    (nested / "draft.txt").write_text("wip\n")

    result = await b.service().restore(archive, work_dir=str(work), reset=True)
    assert result.warnings == (W_ENVIRONMENT_UNVERIFIED, W_ROOT_NOT_CLEAN)
    assert not (work / "notes.txt").exists()
    assert (nested / ".git").is_dir() and (nested / "draft.txt").read_text() == "wip\n"
    assert (work / "README.md").read_text() == "base\n"
    assert (await b.store.get(result.run_id)).status == "paused"


async def test_restore_service_maps_repo_failures_to_incompatible_and_rolls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """步 4 的私有仓操作失败（WorkspaceRepositoryError / git 子进程失败）→ RestoreIncompatibleError，
    回滚到零记录写入、盘上不留树目录；journal 记了这次死尝试，重试时清理。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"

    async def explode(self: WorkspaceRepository, specs: Any) -> None:
        raise WorkspaceRepositoryError("git worktree add 失败（rc=128）")

    monkeypatch.setattr(WorkspaceRepository, "rebuild_worktrees", explode)
    with pytest.raises(RestoreIncompatibleError, match="私有仓操作失败"):
        await b.service().restore(archive, work_dir=str(work))
    monkeypatch.undo()
    assert await b.store.list_runs(include_implicit=True) == []
    assert not (work / ".workflow-controller").exists()
    entries = _journal(b.tmp)
    assert len(entries) == 1 and not Path(entries[0]["run_root"]).exists()
    assert not (work / ".workflow" / entries[0]["new_run_id"]).exists()  # 提示目录随回滚清掉
    assert not list((b.tmp / ".workflow-controller" / "runs" / ".restore-staging").iterdir())
    # 去掉注入后同一归档、同一目录重试收敛
    retried = await b.service().restore(archive, work_dir=str(work))
    assert (await b.store.get(retried.run_id)).status == "paused"
    assert len(_journal(b.tmp)) == 2


async def test_restore_service_reports_unrecoverable_driver_and_rolls_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """步 5 的驱动重建失败（本机没有该格式的驱动工厂等，协调器抛 RuntimeError）→ RestoreIncompatibleError
    （端点 422），回滚经协调器 delete_run 清掉刚导入的记录、run 根与树目录；协调器恢复可用后同一归档
    重试收敛。替身的 delete_run 只做记录段（真协调器另停运行时，run 根由回滚自己删），为此目标侧要补齐
    事件库的全表（级联删除会删 loop_results 等表）。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    b = _Target(tmp_path / "b")
    EventStore(b.store.db_path)
    work = tmp_path / "b" / "wd"
    monkeypatch.setattr(b.coordinator, "delete_run", AsyncMock(side_effect=b.store.delete_run))
    monkeypatch.setattr(
        b.coordinator,
        "recover_run",
        AsyncMock(side_effect=RuntimeError("格式 fake@1 没有驱动工厂")),
    )

    with pytest.raises(RestoreIncompatibleError, match="驱动无法重建：格式 fake@1 没有驱动工厂"):
        await b.service().restore(archive, work_dir=str(work))
    b.coordinator.delete_run.assert_awaited_once()
    assert await b.store.list_runs(include_implicit=True) == []
    assert not (work / ".workflow-controller").exists()
    entries = _journal(b.tmp)
    assert len(entries) == 1 and not Path(entries[0]["run_root"]).exists()

    monkeypatch.undo()
    retried = await b.service().restore(archive, work_dir=str(work))
    assert (await b.store.get(retried.run_id)).status == "paused"
    assert len(_journal(b.tmp)) == 2


def _zlib_error_flip(archive: Path, dest: Path) -> Path:
    """在真实导出的归档里找一个翻一字节后 tarfile 读**文件内容**时抛 zlib.error 的位置（坏在头部时
    tarfile 会把它包成 ReadError，那种不算），把坏归档写到 dest。归档每次导出的字节都不同，位置在这里
    扫出来：deflate 区约 4–5% 的位置会这样，几十到几百次尝试内命中。"""
    data = archive.read_bytes()
    dest.parent.mkdir(parents=True)
    for index in range(10, len(data) - 8):  # gzip 头 10 字节、尾 8 字节之外都是 deflate 流
        corrupted = bytearray(data)
        corrupted[index] ^= 0xFF
        try:
            with tarfile.open(fileobj=io.BytesIO(bytes(corrupted)), mode="r:gz") as tf:
                for member in tf:
                    if member.isfile():
                        tf.extractfile(member).read()
        except zlib.error:
            dest.write_bytes(corrupted)
            return dest
        except (tarfile.TarError, OSError, EOFError):
            continue
    pytest.fail(f"没找到使 tarfile 抛 zlib.error 的字节位置：{archive}")


async def test_restore_service_maps_zlib_error_to_incompatible_with_zero_write(
    tmp_path: Path,
) -> None:
    """步 1 解包：deflate 流坏在文件内容区时 tarfile 抛的是 zlib.error——不是 TarError / OSError，
    以前逃出服务、到端点成 500（X1 审查发现）。现在同样归"无法打开或解包"的 RestoreIncompatibleError
    （链上留着原异常）：记录库零写入、不留 journal、工作目录不建。"""
    a = _Layout(tmp_path / "a")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    bad = _zlib_error_flip(archive, tmp_path / "bad" / STATE_ARCHIVE_NAME)
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"
    with pytest.raises(RestoreIncompatibleError, match="无法打开或解包") as info:
        await b.service().restore(bad, work_dir=str(work))
    assert isinstance(info.value.__cause__, zlib.error)
    assert await b.store.list_runs(include_implicit=True) == []
    assert _journal(b.tmp) == []
    assert not work.exists()


# 大成员的体量（十进制 64 MB），留在导出侧 definition/ 的 64 MiB 上限之内
_BIG_MEMBER_BYTES = 64_000_000


def _write_big_member(dest: Path) -> str:
    """分块写一个随机内容的大文件（不可压缩，归档本身也这么大），返回它的 sha256。"""
    dest.parent.mkdir(parents=True, exist_ok=True)
    hasher = hashlib.sha256()
    with dest.open("wb") as fh:
        for offset in range(0, _BIG_MEMBER_BYTES, 1024 * 1024):
            chunk = os.urandom(min(1024 * 1024, _BIG_MEMBER_BYTES - offset))
            fh.write(chunk)
            hasher.update(chunk)
    return hasher.hexdigest()


async def test_restore_streams_archive_instead_of_loading_it_into_memory(tmp_path: Path) -> None:
    """摘要与解包都是流式：归档带一个 ~64 MB 的随机成员（definition/ 下）时，整个恢复期间 Python 堆
    峰值远小于它；改回顾档 read_bytes 或成员整读，峰值随之越到 64 MB 之上。"""
    a = _Layout(tmp_path / "a")
    big_sha256 = _write_big_member(a.skills / "sibling" / "big.bin")
    run_id = await a.seed()
    archive = tmp_path / "pkg" / STATE_ARCHIVE_NAME
    await _exporter(a).export(run_id, dest=archive)
    assert archive.stat().st_size >= _BIG_MEMBER_BYTES  # 随机内容不可压缩，归档与成员同量级
    b = _Target(tmp_path / "b")
    work = tmp_path / "b" / "wd"

    tracemalloc.start()
    try:
        result = await b.service(with_rebaser=False).restore(archive, work_dir=str(work))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert (await b.store.get(result.run_id)).status == "paused"
    restored = b.run_root(result.run_id) / "definition" / "sibling" / "big.bin"
    with restored.open("rb") as fh:
        assert hashlib.file_digest(fh, "sha256").hexdigest() == big_sha256
    assert peak < 16 * 1024 * 1024, f"恢复期间 Python 堆峰值 {peak} 字节"


def _journal(tmp: Path) -> list[dict[str, Any]]:
    path = tmp / ".workflow-controller" / "runs" / JOURNAL_NAME
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_remap_path_is_the_single_rule_for_slice_and_hook() -> None:
    """路径映射规则只有 SDK 里的一份：最长前缀优先、落在路径段边界、不命中原样返回。"""
    path_map = {"/a/b": "/x/y", "/a/b/c": "/p/q", "/a/bb": "/z"}
    assert remap_path("/a/b/c/file", path_map) == "/p/q/file"
    assert remap_path("/a/b/file", path_map) == "/x/y/file"
    assert remap_path("/a/bb", path_map) == "/z"
    assert remap_path("/a/bbx", path_map) == "/a/bbx"
    assert remap_path("/elsewhere", path_map) == "/elsewhere"
    assert remap_path(None, path_map) is None


def test_repository_satisfies_restore_workspace_protocol() -> None:
    """RestoreWorkspace 协议里声明的动作，repository.py 的实现逐一具备（协议不是 runtime_checkable，
    以属性面核对）。"""
    for name in (
        "verify_bundle",
        "init_from_bundle",
        "checkout_root",
        "clean_untracked",
        "root_matches_line",
        "rebuild_worktrees",
        "commit_root_files",
    ):
        assert callable(getattr(WorkspaceRepository, name, None)), name
    assert WorkspaceRepository(Path("/nonexistent"), "0" * 12).tree_dir.name == "0" * 12
