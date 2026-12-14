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

"""内层 git 的数据形态与快照仓储测试：manifest、前置校验、基线导入、捕获与恢复。"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.workspace.inner_git import (
    INNER_LINE_REF,
    InnerGitState,
    InnerHead,
    InnerRef,
    decode_manifest,
    encode_manifest,
)
from workflow_controller.core.workspace.repository import (
    WorkspaceRepository,
    WorkspaceRepositoryError,
    purge_git_locator_env,
)

from ._support import make_user_root, node_git

if TYPE_CHECKING:
    from pathlib import Path


# ── 数据形态 ────────────────────────────────────────────────────


def test_manifest_roundtrip_and_state_key() -> None:
    """manifest 往返保真；状态比较只看 HEAD 与分支、标签，没有仓的状态可辨认。"""
    state = InnerGitState(
        head=InnerHead(symref="refs/heads/main", commit="c1"),
        refs=(
            InnerRef(name="refs/heads/main", object="c1"),
            InnerRef(name="refs/tags/v1", object="t1", peeled="c1"),
            InnerRef(name="refs/remotes/origin/main", object="c0"),
        ),
    )
    assert decode_manifest(encode_manifest(state)) == state
    remote_only_change = InnerGitState(
        head=state.head,
        refs=(state.refs[0], state.refs[1], InnerRef("refs/remotes/origin/main", "c9")),
    )
    assert remote_only_change.key == state.key
    assert InnerGitState(
        head=InnerHead(symref=None, commit="c2"),
        refs=(InnerRef(name="refs/tags/t", object="t0", peeled="c1"),),
    ).objects == ("c2", "t0")
    absent = InnerGitState(head=InnerHead(None, None), refs=())
    assert absent.absent and absent.objects == ()
    assert not InnerGitState(head=InnerHead("refs/heads/main", None), refs=()).absent


def test_purge_git_locator_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """清掉进程环境里的 git 定位变量，提交身份变量保留。"""
    monkeypatch.setenv("GIT_DIR", "/tmp/other")
    monkeypatch.setenv("GIT_WORK_TREE", "/tmp/wt")
    monkeypatch.setenv("GIT_AUTHOR_NAME", "KeepMe")
    removed = purge_git_locator_env()
    assert "GIT_DIR" in removed
    assert "GIT_WORK_TREE" in removed
    assert "GIT_DIR" not in os.environ
    assert os.environ["GIT_AUTHOR_NAME"] == "KeepMe"


# ── 前置校验 ────────────────────────────────────────────────────


def _committed_repo(root: Path) -> str:
    """带一次提交的用户仓，返回提交号。"""
    make_user_root(root)
    node_git(["init", "-q", "-b", "main"], root)
    node_git(["add", "-A"], root)
    node_git(["commit", "-qm", "initial"], root)
    return node_git(["rev-parse", "HEAD"], root).strip()


@pytest.mark.parametrize(
    ("shape", "reason"),
    [
        ("git-file", "linked worktree"),
        ("bare", "裸仓"),
        ("core.worktree", "core.worktree"),
        ("shallow", "浅克隆"),
        ("tracked-managed-path", "已跟踪"),
    ],
)
async def test_precheck_rejects_unsupported_repository_shapes(
    tmp_path: Path, shape: str, reason: str
) -> None:
    """根 .git 的形态借不出对象、或用户仓已跟踪托管目录时，开启托管被显式拒绝并点名。"""
    root = tmp_path / "proj"
    root.mkdir()
    if shape == "git-file":
        (root / ".git").write_text("gitdir: /somewhere\n", encoding="utf-8")
    elif shape == "bare":
        node_git(["init", "-q", "--bare", str(root / ".git")], root)
    else:
        _committed_repo(root)
        if shape == "shallow":
            (root / ".git" / "shallow").write_text("0" * 40 + "\n", encoding="utf-8")
        elif shape == "core.worktree":
            node_git(["config", "core.worktree", "/elsewhere"], root)
        else:
            (root / ".workflow-controller").mkdir()
            (root / ".workflow-controller" / "x.txt").write_text("hi\n", encoding="utf-8")
            node_git(["add", "-f", ".workflow-controller/x.txt"], root)
            node_git(["commit", "-qm", "track managed path"], root)
    with pytest.raises(WorkspaceRepositoryError, match=reason):
        await WorkspaceRepository(root, "run1").inner.precheck()


# ── 基线导入、捕获与恢复 ────────────────────────────────────────


async def _baseline(root: Path) -> tuple[WorkspaceRepository, str, str]:
    """建外层私有仓并导入内层基线，返回私有仓、基线快照与外层集成线头。"""
    repository = WorkspaceRepository(root, "run1")
    await repository.import_baseline(writer_local_pathspecs=(), mirror_inner_git=False)
    return (
        repository,
        await repository.inner.import_baseline(),
        await repository.resolve_ref("refs/heads/integration/line"),
    )


async def test_store_roundtrips_history_refs_and_staging(tmp_path: Path) -> None:
    """节点仓带原历史、分支、注释标签与暂存状态，config 与 hooks 取自用户仓；捕获记下新 HEAD。"""
    root = tmp_path / "proj"
    root.mkdir()
    c1 = _committed_repo(root)
    node_git(["config", "user.name", "local-identity"], root)
    node_git(["branch", "feature"], root)
    node_git(["tag", "-a", "v1", "-m", "release 1"], root)
    hook = root / ".git" / "hooks" / "pre-commit"
    hook.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    hook.chmod(0o755)
    (root / "staged.txt").write_text("staged only\n", encoding="utf-8")
    node_git(["add", "staged.txt"], root)
    (root / "untracked.txt").write_text("untracked\n", encoding="utf-8")

    repository, baseline, line_head = await _baseline(root)
    workspace = await repository.create_scope_workspace(
        "node-a", base_commit=line_head, inner_snapshot=baseline
    )
    assert workspace.path.joinpath(".git").is_dir()
    assert node_git(["rev-parse", "HEAD"], workspace.path).strip() == c1
    assert node_git(["branch", "--format=%(refname:short)"], workspace.path).split() == [
        "feature",
        "main",
    ]
    assert (
        node_git(["for-each-ref", "refs/tags/v1", "--format=%(objecttype)"], workspace.path).strip()
        == "tag"
    )
    assert node_git(["config", "user.name"], workspace.path).strip() == "local-identity"
    assert (workspace.path / ".git" / "hooks" / "pre-commit").stat().st_mode & 0o111
    # 暂存状态原样恢复：staged.txt 仍只暂存未提交，未跟踪的仍未跟踪
    assert node_git(["status", "--porcelain"], workspace.path).split() == [
        "A",
        "staged.txt",
        "??",
        "untracked.txt",
    ]

    node_git(["commit", "-qm", "dev work"], workspace.path)
    node_git(["tag", "dev-done"], workspace.path)
    snapshot = await repository.inner.capture(
        workspace.path / ".git", work_tree=workspace.path, label="node-a terminal"
    )
    captured = await repository.inner.manifest(snapshot)
    assert captured.head == InnerHead(
        symref="refs/heads/main", commit=node_git(["rev-parse", "HEAD"], workspace.path).strip()
    )
    assert [ref.name for ref in captured.refs] == [
        "refs/heads/feature",
        "refs/heads/main",
        "refs/tags/dev-done",
        "refs/tags/v1",
    ]
    # 原对象在节点里经 alternates 借自外层；节点新提交与新标签已打包进外层
    tags = {ref.name: ref.object for ref in captured.refs}
    assert (
        node_git(["rev-parse", f"{tags['refs/tags/v1']}^{{commit}}"], repository.repo_dir).strip()
        == c1
    )
    assert (
        node_git(
            ["rev-parse", f"{tags['refs/tags/dev-done']}^{{commit}}"], repository.repo_dir
        ).strip()
        == captured.head.commit
    )
    # 基线快照登记在内层线上
    assert await repository.resolve_ref(INNER_LINE_REF) == baseline


async def test_absent_baseline_leaves_workspace_without_repository(tmp_path: Path) -> None:
    """根目录没有 .git 时不建仓、捕获落空快照；分离 HEAD 的基线照常恢复。"""
    plain = tmp_path / "plain"
    plain.mkdir()
    make_user_root(plain)
    repository, baseline, line_head = await _baseline(plain)
    assert (await repository.inner.manifest(baseline)).absent
    workspace = await repository.create_scope_workspace(
        "node-a", base_commit=line_head, inner_snapshot=baseline
    )
    assert not (workspace.path / ".git").exists()
    absent = await repository.inner.capture(
        workspace.path / ".git", work_tree=workspace.path, label="node-a terminal"
    )
    assert (await repository.inner.manifest(absent)).absent

    detached = tmp_path / "detached"
    detached.mkdir()
    c1 = _committed_repo(detached)
    node_git(["checkout", "-q", "--detach", c1], detached)
    repository, baseline, line_head = await _baseline(detached)
    workspace = await repository.create_scope_workspace(
        "node-a", base_commit=line_head, inner_snapshot=baseline
    )
    assert node_git(["rev-parse", "HEAD"], workspace.path).strip() == c1
    assert node_git(["symbolic-ref", "-q", "HEAD"], workspace.path, check=False).strip() == ""
