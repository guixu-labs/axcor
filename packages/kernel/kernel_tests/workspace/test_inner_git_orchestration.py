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

"""内层 git 托管的编排直测：节点用原项目 git、单写者接管、并行写者拒绝、两类回滚与运行结束发布。

节点在自己的工作区里真实执行 git；断言落在节点视角（`git log` / `git status`）
与外层私有仓的引用两条线上。
"""

from __future__ import annotations

import os
from itertools import count
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    PrepareScopeWorkspace,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.inner_git import INNER_LINE_REF, PUBLISH_PENDING
from workflow_controller.core.workspace.integration import ReplayStep
from workflow_controller.core.workspace.manager import (
    RetractTarget,
    WorkspaceManager,
    WorkspaceManagerError,
)
from workflow_controller.core.workspace.repository import ROOT_INTEGRATION_REF
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState

from ._support import build_workspace, node_git, run_git

if TYPE_CHECKING:
    from workflow_controller.core.workspace.actions import IntegrationLineRetracted
    from workflow_controller.core.workspace.repository import WorkspaceRepository

_ROOT_SCOPE = "run-1-root"
_op_seq = count()


def _write(workspace: Path, files: dict[str, str]) -> None:
    """在工作区里写一批文件（自动建父目录）。"""
    for relative, text in files.items():
        target = workspace / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")


def _commit(workspace: Path, files: dict[str, str], message: str) -> str:
    """节点视角的一次提交：写文件、暂存这些文件、提交，返回提交号。"""
    _write(workspace, files)
    node_git(["add", "--", *files], workspace)
    node_git(["commit", "-qm", message], workspace)
    return node_git(["rev-parse", "HEAD"], workspace).strip()


async def _prepare(manager: WorkspaceManager, key: str) -> Path:
    """在集成根下建一个节点工作区，返回工作区路径。"""
    prepared = await manager.prepare_scope_workspace(
        PrepareScopeWorkspace(
            parent_scope_id=_ROOT_SCOPE,
            scope_key=key,
            spec=ScopeWorkspaceSpec(scope_kind=ScopeKind.MAIN_WRITER),
            client_op_id=f"prepare-{next(_op_seq)}",
        )
    )
    return Path(prepared.workspace_path)


async def _integrate(
    manager: WorkspaceManager, key: str
) -> ScopeIntegrated | ScopeIntegrationRejected:
    """先落终态（内层快照在终态捕获）再集成，回传集成结果。"""
    await manager.commit_scope_terminal(key)
    return await manager.integrate_scope(
        IntegrateScope(scope_id=key, receipt="verified", client_op_id=f"integrate-{next(_op_seq)}")
    )


async def _integrated(manager: WorkspaceManager, key: str) -> ScopeIntegrated:
    """集成并断言成功。"""
    outcome = await _integrate(manager, key)
    assert isinstance(outcome, ScopeIntegrated)
    return outcome


async def _base_of(manager: WorkspaceManager, key: str) -> str:
    """作用域建区时的外层集成头（已合并回滚的回退点）。"""
    record = await manager.get_scope(key)
    assert record is not None and record.integration_base_commit is not None
    return record.integration_base_commit


async def _facts(repository: WorkspaceRepository) -> tuple[str | None, str | None]:
    """两条线的现状：外层线头与内层线快照（零改动断言用）。"""
    return (
        await repository.resolve_ref(ROOT_INTEGRATION_REF),
        await repository.resolve_ref(INNER_LINE_REF),
    )


async def _retract(manager: WorkspaceManager, key: str) -> IntegrationLineRetracted:
    """以 key 的建区基线为目标回退集成线。"""
    return await manager.retract_integration_line(
        targets=(RetractTarget(scope_id=key, base_commit=await _base_of(manager, key)),),
        expected_root_epoch=1,
        client_op_id=f"retract-{next(_op_seq)}",
    )


def _subjects(workspace: Path) -> list[str]:
    """节点视角按拓扑序的提交标题。"""
    return node_git(["log", "--topo-order", "--format=%s"], workspace).splitlines()


async def _fresh_workspace(tmp_path: Path) -> tuple[Path, WorkspaceRepository, WorkspaceManager]:
    """cannbot 为每个 run 新建目录的现场：根目录没有 .git，仓由工作流自己建。"""
    root, repository, manager = build_workspace(tmp_path, inner_git=True, fresh_root=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    return root, repository, manager


# ── 节点用原项目 git ────────────────────────────────────────────


async def test_node_sees_user_history_with_baseline_consistent_status(tmp_path: Path) -> None:
    """节点工作区里原项目历史可用，git status 与用户仓基线一致：未跟踪的仍未跟踪。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    baseline_status = node_git(["status", "--porcelain"], root).splitlines()
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    workspace = await _prepare(manager, "node-a")

    assert node_git(["log", "--format=%H %an %s"], workspace) == node_git(
        ["log", "--format=%H %an %s"], root
    )
    assert node_git(["branch", "--format=%(refname:short)"], workspace).split() == [
        "feature",
        "main",
    ]
    assert (
        node_git(
            ["for-each-ref", "refs/tags/v1", "--format=%(objecttype) %(contents:subject)"],
            workspace,
        ).strip()
        == "tag release 1"
    )
    assert "summary c1: design" in node_git(
        ["blame", "--line-porcelain", "design/base.md"], workspace
    )
    assert node_git(["status", "--porcelain"], workspace).splitlines() == baseline_status


async def test_downstream_node_gets_the_repository_the_writer_left(tmp_path: Path) -> None:
    """下游拿到的是写者留下的仓：HEAD 所指分支、分支、标签原样，未提交的仍是未提交。"""
    _root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    writer = await _prepare(manager, "node-a")
    node_git(["checkout", "-q", "-b", "operators/add"], writer)
    feature = _commit(writer, {"operators/add/op_host.cpp": "int add(){}\n"}, "feat(add): 1.1")
    node_git(["tag", "operators/add/requirements-approved"], writer)
    node_git(["checkout", "-q", "main"], writer)
    node_git(["merge", "-q", "--no-ff", "-m", "feat(add): merge", "operators/add"], writer)
    node_git(["checkout", "-q", "operators/add"], writer)
    _write(writer, {"wip.txt": "uncommitted\n"})
    await _integrated(manager, "node-a")

    downstream = await _prepare(manager, "node-b")

    assert node_git(["branch", "--show-current"], downstream).strip() == "operators/add"
    assert node_git(["rev-parse", "HEAD"], downstream).strip() == feature
    assert node_git(["log", "-1", "--format=%s", "main"], downstream).strip() == "feat(add): merge"
    assert (
        node_git(
            ["for-each-ref", "refs/tags/operators/add", "--format=%(refname:short)"],
            downstream,
        ).strip()
        == "operators/add/requirements-approved"
    )
    # 写者未提交的 wip.txt 与用户原未跟踪的 notes.md 都还是未跟踪
    assert node_git(["status", "--porcelain"], downstream).split() == [
        "??",
        "notes.md",
        "??",
        "wip.txt",
    ]
    # 历史里只有原项目的提交与写者自己的提交，没有内核造的集成提交
    assert [subject for subject in _subjects(downstream) if subject.startswith("integrate ")] == []
    assert "feat(add): 1.1" in _subjects(downstream)


async def test_workflow_builds_its_own_repository_in_a_fresh_directory(tmp_path: Path) -> None:
    """根目录没有 .git 时节点工作区里也没有：工作流自己 git init -b main 照常成功，下游见其提交。"""
    _root, _repository, manager = await _fresh_workspace(tmp_path)
    installer = await _prepare(manager, "install")
    assert not (installer / ".git").exists()

    node_git(["init", "-q", "-b", "main"], installer)
    node_git(["commit", "-q", "--allow-empty", "-m", "chore: initialize workspace"], installer)
    initial = node_git(["rev-parse", "HEAD"], installer).strip()
    _write(installer, {"skills/SKILL.md": "skill\n"})
    await _integrated(manager, "install")

    downstream = await _prepare(manager, "run")
    assert node_git(["rev-parse", "--show-toplevel"], downstream).strip() == str(
        downstream.resolve()
    )
    assert node_git(["symbolic-ref", "HEAD"], downstream).strip() == "refs/heads/main"
    assert node_git(["rev-parse", "HEAD"], downstream).strip() == initial
    # 安装节点留下的未提交文件在下游仍是未提交，没有任何已修改项
    status = node_git(["status", "--porcelain"], downstream).splitlines()
    assert "?? skills/" in status
    assert all(line.startswith("?? ") for line in status)


async def test_scope_commits_use_their_own_index_and_leave_root_index_untouched(
    tmp_path: Path,
) -> None:
    """作用域的外层提交走独立索引：根检出的共享索引不被触碰，并行作用域不争抢同一份索引。"""
    _root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    ws_a = await _prepare(manager, "node-a")
    scope_index = repository.scope_index_file_for(ws_a)
    root_index = repository.repo_dir / "index"
    assert scope_index.is_file()
    root_index_before = root_index.read_bytes()

    _commit(ws_a, {"design/a.md": "from-a\n"}, "a commit")
    _write(ws_a, {"design/uncommitted.txt": "dirty\n"})
    await manager.commit_scope_terminal("node-a")

    assert root_index.read_bytes() == root_index_before
    outer_env = {
        **os.environ,
        "GIT_DIR": str(repository.repo_dir),
        "GIT_INDEX_FILE": str(scope_index),
    }
    assert (
        "design/uncommitted.txt"
        in run_git(["ls-files", "--", "design"], repository.repo_dir, env=outer_env).splitlines()
    )


# ── 并行写者 ────────────────────────────────────────────────────


async def test_parallel_writers_that_both_change_inner_git_are_rejected(tmp_path: Path) -> None:
    """两个并行节点都改内层 git：后到者的集成被拒、两条线零变化；只改文件的并行节点照常集成。"""
    root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a, node_b = await _prepare(manager, "node-a"), await _prepare(manager, "node-b")
    _commit(node_a, {"a.txt": "a\n"}, "a commit")
    _commit(node_b, {"b.txt": "b\n"}, "b commit")
    await _integrated(manager, "node-a")
    settled = await _facts(repository)

    rejected = await _integrate(manager, "node-b")

    assert isinstance(rejected, ScopeIntegrationRejected)
    assert rejected.conflict.conflict_kind == "inner_git"
    assert rejected.conflict.conflict_paths == ()
    assert await _facts(repository) == settled
    assert (await manager.get_scope("node-b")).state is ScopeState.CONFLICTED  # type: ignore[union-attr]
    # 只改文件、不碰内层 git 的并行节点不影响内层线
    node_c = await _prepare(manager, "node-c")
    _write(node_c, {"c.txt": "c\n"})
    await _integrated(manager, "node-c")
    assert (await _facts(repository))[1] == settled[1]
    assert (root / "c.txt").read_text(encoding="utf-8") == "c\n"


async def test_nested_repository_created_by_node_does_not_block_integration(tmp_path: Path) -> None:
    """节点在工作区里 clone 出嵌套仓（参考仓）不被内层 git 拒绝，与 off 档一致。"""
    source = tmp_path / "source"
    source.mkdir()
    node_git(["init", "-q", "-b", "main"], source)
    _write(source, {"ref.md": "reference\n"})
    node_git(["add", "-A"], source)
    node_git(["commit", "-qm", "reference"], source)
    _root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    node_git(["clone", "-q", str(source), "references/ops"], node_a)

    assert isinstance(await _integrate(manager, "node-a"), ScopeIntegrated)


# ── 回滚 ────────────────────────────────────────────────────────


async def test_unmerged_rollback_rebuilds_on_latest_head_and_keeps_undone_commits(
    tmp_path: Path,
) -> None:
    """未合并回滚：新工作区不含被撤销的提交；移除前补的快照引用留住了它。"""
    root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    undone = _commit(node_a, {"a.txt": "a\n"}, "a commit")

    abandoned = await manager.abandon_scope(
        AbandonScope(scope_id="node-a", expected_scope_epoch=1, client_op_id="abandon-1")
    )

    assert isinstance(abandoned, ScopeAbandoned)
    backup = await repository.resolve_ref("refs/inner-git/scopes/node-a/1/head")
    assert backup is not None
    assert (await repository.inner.manifest(backup)).head.commit == undone
    assert node_git(["cat-file", "-t", undone], repository.repo_dir).strip() == "commit"
    rebuilt = await _prepare(manager, "node-a")
    assert undone not in node_git(["log", "--format=%H"], rebuilt).split()
    assert (
        node_git(["log", "--format=%H"], rebuilt).split()
        == node_git(["log", "--format=%H"], root).split()
    )


async def test_merged_rollback_retracts_both_lines(tmp_path: Path) -> None:
    """已合并回滚：外层线与内层线一起回到目标的建区时刻；基于其提交的下游一并失效。"""
    root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    first = _commit(node_a, {"a.txt": "a\n"}, "a commit")
    await _integrated(manager, "node-a")
    node_b = await _prepare(manager, "node-b")
    second = _commit(node_b, {"b.txt": "b\n"}, "b commit")
    await _integrated(manager, "node-b")

    result = await _retract(manager, "node-a")

    assert sorted(result.invalidated) == [("node-a", 2), ("node-b", 2)]
    assert await _facts(repository) == (
        await _base_of(manager, "node-a"),
        await repository.resolve_ref("refs/inner-git/scopes/node-a/1/base"),
    )
    rebuilt = await _prepare(manager, "node-a")
    history = node_git(["log", "--format=%H"], rebuilt).split()
    assert first not in history and second not in history
    assert history == node_git(["log", "--format=%H"], root).split()


async def test_merged_rollback_keeps_preserved_writer_commits(tmp_path: Path) -> None:
    """回退只改文件的节点时，并行的写者被保留：它的内层提交留在内层线上，下游照常可见。"""
    _root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a, node_b = await _prepare(manager, "node-a"), await _prepare(manager, "node-b")
    _write(node_a, {"a.txt": "a\n"})  # 只改文件，不碰内层 git
    kept = _commit(node_b, {"b.txt": "b\n"}, "b commit")
    await _integrated(manager, "node-a")
    await _integrated(manager, "node-b")
    line_after_b = (await _facts(repository))[1]

    result = await _retract(manager, "node-a")

    assert result.preserved == ("node-b",)
    assert (await _facts(repository))[1] == line_after_b
    rebuilt = await _prepare(manager, "node-a")
    assert node_git(["rev-parse", "HEAD"], rebuilt).strip() == kept


async def test_merged_rollback_is_rejected_when_preserved_writer_depends_on_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """保留者的内层提交建立在被回滚节点的提交之上时整个回退被拒，两条线零变化。"""
    _root, repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    _commit(node_a, {"a.txt": "a\n"}, "a commit")
    await _integrated(manager, "node-a")
    node_b = await _prepare(manager, "node-b")
    _commit(node_b, {"b.txt": "b\n"}, "b commit")
    await _integrated(manager, "node-b")
    settled = await _facts(repository)
    real_plan = getattr(manager, "_plan_retraction")

    async def plan_that_preserves_b(*args: object, **kwargs: object) -> object:
        """把基于被回滚节点提交的 node-b 强行列为保留者（正常谱系判定会把它划入失效集）。"""
        plan = await real_plan(*args, **kwargs)
        plan.preserved.insert(0, ReplayStep(scope_id="node-b", base_commit="", head_commit=""))
        return plan

    monkeypatch.setattr(manager, "_plan_retraction", plan_that_preserves_b)
    with pytest.raises(WorkspaceManagerError, match=r"node-b.*建立在被回滚节点的提交之上"):
        await _retract(manager, "node-a")
    assert await _facts(repository) == settled


# ── 运行结束发布 ────────────────────────────────────────────────


async def test_publish_writes_the_workflow_repository_to_a_fresh_root(tmp_path: Path) -> None:
    """根目录原无 .git：发布把内层线原样落到根目录——HEAD 所指分支、分支与标签与最后一个节点一致。"""
    root, repository, manager = await _fresh_workspace(tmp_path)
    installer = await _prepare(manager, "install")
    node_git(["init", "-q", "-b", "main"], installer)
    node_git(["commit", "-q", "--allow-empty", "-m", "chore: initialize workspace"], installer)
    await _integrated(manager, "install")
    runner = await _prepare(manager, "run")
    node_git(["checkout", "-q", "-b", "operators/add"], runner)
    _commit(runner, {"operators/add/op_host.cpp": "int add(){}\n"}, "feat(add): 1.1")
    node_git(["tag", "operators/add/done"], runner)
    node_git(["checkout", "-q", "main"], runner)
    node_git(["merge", "-q", "--no-ff", "-m", "feat(add): merge", "operators/add"], runner)
    node_git(["checkout", "-q", "operators/add"], runner)
    expected = node_git(["rev-parse", "HEAD"], runner).strip()
    await _integrated(manager, "run")

    assert await manager.publish_inner_git() == "published"

    assert node_git(["branch", "--show-current"], root).strip() == "operators/add"
    assert node_git(["rev-parse", "HEAD"], root).strip() == expected
    assert node_git(["log", "-1", "--format=%s", "main"], root).strip() == "feat(add): merge"
    assert node_git(["for-each-ref", "--format=%(refname:short)"], root).split() == [
        "main",
        "operators/add",
        "operators/add/done",
    ]
    assert node_git(["fsck", "--no-dangling"], root).strip() == ""
    assert await repository.resolve_ref("refs/inner-git/published") == (
        await repository.resolve_ref(INNER_LINE_REF)
    )


async def test_publish_is_pending_while_user_repo_drifted(tmp_path: Path) -> None:
    """运行期间用户在根目录提交：发布置 pending、不写用户仓。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    _commit(node_a, {"a.txt": "a\n"}, "a commit")
    await _integrated(manager, "node-a")
    node_git(["commit", "-q", "--allow-empty", "-m", "user work"], root)
    user_head = node_git(["rev-parse", "HEAD"], root).strip()

    assert await manager.publish_inner_git() == PUBLISH_PENDING

    assert node_git(["rev-parse", "HEAD"], root).strip() == user_head


async def test_publish_is_pending_while_user_index_drifted(tmp_path: Path) -> None:
    """运行期间用户改变暂存区：发布置 pending，不覆盖用户的暂存内容。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    _commit(node_a, {"design/a.md": "from-dev\n"}, "dev: add design")
    await _integrated(manager, "node-a")
    user_head = node_git(["rev-parse", "HEAD"], root).strip()
    node_git(["add", "design/a.md"], root)
    staged_before = node_git(["diff", "--cached", "--name-only"], root)

    assert await manager.publish_inner_git() == PUBLISH_PENDING

    assert node_git(["rev-parse", "HEAD"], root).strip() == user_head
    assert node_git(["diff", "--cached", "--name-only"], root) == staged_before


async def test_publish_propagates_branch_and_tag_deletions(tmp_path: Path) -> None:
    """工作流删除的分支与标签在发布时从用户仓同步删除。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    node_git(["branch", "obsolete"], root)
    node_git(["tag", "obsolete-tag"], root)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    node_git(["branch", "-D", "obsolete"], node_a)
    node_git(["tag", "-d", "obsolete-tag"], node_a)
    await _integrated(manager, "node-a")

    assert await manager.publish_inner_git() == "published"

    assert node_git(["branch", "--list", "obsolete"], root) == ""
    assert node_git(["tag", "--list", "obsolete-tag"], root) == ""


async def test_publish_is_pending_when_any_user_ref_drifted(tmp_path: Path) -> None:
    """运行期间用户新增非分支、非标签引用：发布置 pending，不覆盖用户引用。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    _commit(node_a, {"design/a.md": "from-dev\n"}, "dev: add design")
    await _integrated(manager, "node-a")
    node_git(["update-ref", "refs/remotes/origin/user-work", "HEAD"], root)
    user_head = node_git(["rev-parse", "HEAD"], root).strip()

    assert await manager.publish_inner_git() == PUBLISH_PENDING

    assert node_git(["rev-parse", "HEAD"], root).strip() == user_head
    assert node_git(["rev-parse", "refs/remotes/origin/user-work"], root).strip() == user_head


async def test_publish_accepts_the_state_published_before(tmp_path: Path) -> None:
    """发布后回滚节点重跑：用户仓停在本 Run 上次发布的状态上，第二次发布照常成功。"""
    root, _repository, manager = build_workspace(tmp_path, inner_git=True)
    await manager.initialize_root(scope_id=_ROOT_SCOPE)
    node_a = await _prepare(manager, "node-a")
    _commit(node_a, {"a.txt": "first\n"}, "a first")
    await _integrated(manager, "node-a")
    assert await manager.publish_inner_git() == "published"

    await _retract(manager, "node-a")
    rerun = await _prepare(manager, "node-a")
    second = _commit(rerun, {"a.txt": "second\n"}, "a second")
    await _integrated(manager, "node-a")

    assert await manager.publish_inner_git() == "published"
    assert node_git(["log", "-1", "--format=%s"], root).strip() == "a second"
    assert node_git(["rev-parse", "HEAD"], root).strip() == second


async def test_publish_is_skipped_when_no_node_created_a_repository(tmp_path: Path) -> None:
    """整轮没有节点建仓：发布跳过，不在用户目录初始化仓库。"""
    root, _repository, manager = await _fresh_workspace(tmp_path)
    node_a = await _prepare(manager, "node-a")
    _write(node_a, {"a.txt": "a\n"})
    await _integrated(manager, "node-a")

    assert await manager.publish_inner_git() == "skipped"
    assert not (root / ".git").exists()
