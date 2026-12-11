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

"""工作区编排测试共享基建：用户现场、装配与假编排驱动。"""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import replace
from typing import TYPE_CHECKING

from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    PrepareScopeWorkspace,
    ScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.integration import (
    ConflictPolicy,
    IntegrationCoordinator,
)
from workflow_controller.core.workspace.manager import BackgroundDrainHook, WorkspaceManager
from workflow_controller.core.workspace.manifest import WorkspaceManifest
from workflow_controller.core.workspace.oplog import SagaOplog
from workflow_controller.core.workspace.repository import WorkspaceRepository
from workflow_controller.core.workspace.scope_tree import ScopeGateState, ScopeKind, ScopeTree

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    import pytest

    from workflow_controller.core.workspace.actions import (
        ScopeAbandoned,
        ScopeIntegrated,
        ScopeIntegrationRejected,
        ScopeWorkspacePrepared,
    )
    from workflow_controller.core.workspace.scope_tree import ScopeRecord

# git 一律走绝对路径；测试环境缺 git 直接失败
_GIT = shutil.which("git")
if _GIT is None:
    raise RuntimeError("测试需要 git 可执行文件")


def run_git(args: Sequence[str], cwd: Path, *, env: dict[str, str] | None = None) -> str:
    """测试侧 git 调用：失败即断言；env 给出时整体替换环境（分离环境变量注入用）。"""
    proc = subprocess.run(
        [_GIT, *args], cwd=cwd, capture_output=True, text=True, check=False, env=env
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout


def fake_git_version(fake_dir: Path, monkeypatch: pytest.MonkeyPatch, version: str) -> Path:
    """把假 git 放到 PATH 最前：任何子命令都成功并输出同一行版本；返回按序记录所调用子命令的文件。"""
    fake_dir.mkdir(exist_ok=True)
    log = fake_dir / "git-calls.log"
    (fake_dir / "git").write_text(
        f"#!/bin/sh\n"
        f'while [ "$1" = "-c" ]; do shift 2; done\n'
        f'echo "$1" >> "{log}"\n'
        f'echo "git version {version}"\n',
        encoding="utf-8",
    )
    (fake_dir / "git").chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_dir}{os.pathsep}{os.environ['PATH']}")
    return log


def make_user_root(root: Path) -> None:
    """用户现场：源码、日志与构建产物（含嵌套目录形态）。"""
    (root / "design").mkdir(parents=True)
    (root / "design" / "base.md").write_text("base\n", encoding="utf-8")
    (root / "run.log").write_text("root-log\n", encoding="utf-8")
    (root / "sub").mkdir()
    (root / "sub" / "x.log").write_text("sub-log\n", encoding="utf-8")
    (root / "op" / "build").mkdir(parents=True)
    (root / "op" / "build" / "artifact.bin").write_bytes(b"\x00\x01artifact")


def node_git(args: Sequence[str], cwd: Path, *, check: bool = True) -> str:
    """模拟节点在自己的工作区里执行 git：带提交身份、禁自动 gc，失败即断言（check 为假时放行）。"""
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "node-agent",
        "GIT_AUTHOR_EMAIL": "node-agent@local",
        "GIT_COMMITTER_NAME": "node-agent",
        "GIT_COMMITTER_EMAIL": "node-agent@local",
        "GIT_TERMINAL_PROMPT": "0",
    }
    proc = subprocess.run(
        [_GIT, "-c", "gc.auto=0", "-c", "commit.gpgsign=false", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )
    assert check is False or proc.returncode == 0, proc.stderr
    return proc.stdout


def make_user_git_root(root: Path) -> None:
    """内层 git 托管的用户现场：带历史的用户仓、分支、注释标签、未跟踪 / 被忽略文件与已跟踪的日志。"""
    make_user_root(root)
    node_git(["init", "-q", "-b", "main"], root)
    (root / ".gitignore").write_text("op/\n*.log\n", encoding="utf-8")
    node_git(["add", "-A"], root)
    node_git(["commit", "-qm", "c1: design"], root)
    node_git(["checkout", "-q", "-b", "feature"], root)
    node_git(["checkout", "-q", "main"], root)
    node_git(["tag", "-a", "v1", "-m", "release 1"], root)
    # 已跟踪、路径又属于 writer_local 的文件（run.log 命中默认的 writer_local 路径规格）
    node_git(["add", "-f", "run.log"], root)
    node_git(["commit", "-qm", "c2: track run.log"], root)
    (root / "notes.md").write_text("untracked\n", encoding="utf-8")


def at_rest(record: ScopeRecord) -> ScopeRecord:
    """闸门迁移不落表，行里的闸门状态只是最近一次其它字段落表时的值：比较时按稳态（运行）看。"""
    return replace(record, gate_state=ScopeGateState.RUNNING)


def build_workspace(
    tmp_path: Path,
    *,
    manifest: WorkspaceManifest | None = None,
    conflict_policy: ConflictPolicy = ConflictPolicy.GIT_MERGE,
    tree_id: str = "run-1",
    claims_enforce: bool = False,
    scope_tree: ScopeTree | None = None,
    drain_background_writers: BackgroundDrainHook | None = None,
    inner_git: bool = False,
    fresh_root: bool = False,
) -> tuple[Path, WorkspaceRepository, WorkspaceManager]:
    """装配根目录、私有仓与工作区管理器，不初始化根作用域；记录缺省只在内存维护。

    inner_git 为真时用户现场是带历史的 git 仓；fresh_root 为真时现场是没有 .git
    的全新目录（内层 git 托管下仓由工作流自己建）。
    """
    root = tmp_path / "root"
    root.mkdir()
    if inner_git and not fresh_root:
        make_user_git_root(root)
    else:
        make_user_root(root)
    repository = WorkspaceRepository(root, tree_id)
    manager = WorkspaceManager(
        repository=repository,
        scope_tree=scope_tree if scope_tree is not None else ScopeTree(),
        oplog=SagaOplog(repository.tree_dir),
        manifest=manifest if manifest is not None else WorkspaceManifest(),
        integration_coordinator=IntegrationCoordinator(repository, conflict_policy=conflict_policy),
        drain_background_writers=drain_background_writers,
        claims_enforce=claims_enforce,
        inner_git=inner_git,
    )
    return root, repository, manager


class FakeOrchestrator:
    """假编排驱动：只经动作请求与结果通知同工作区核心交互。"""

    def __init__(self, manager: WorkspaceManager, *, root_scope_id: str = "run-1-root") -> None:
        """绑定管理器与根作用域标识。"""
        self._manager = manager
        self.root_scope_id = root_scope_id
        self._operation_seq = 0

    async def bootstrap_root(self) -> None:
        """建立根作用域（基线导入）。"""
        await self._manager.initialize_root(scope_id=self.root_scope_id)

    async def prepare(
        self,
        scope_key: str,
        *,
        parent_scope_id: str | None = None,
        scope_kind: ScopeKind = ScopeKind.MAIN_WRITER,
        claims: tuple[str, ...] = (),
        owner_ref: str | None = None,
    ) -> ScopeWorkspacePrepared:
        """派发建区动作并回传通知。"""
        self._operation_seq += 1
        return await self._manager.prepare_scope_workspace(
            PrepareScopeWorkspace(
                parent_scope_id=parent_scope_id or self.root_scope_id,
                scope_key=scope_key,
                spec=ScopeWorkspaceSpec(scope_kind=scope_kind, owner_ref=owner_ref, claims=claims),
                client_op_id=f"fake-prepare-{self._operation_seq}",
            )
        )

    async def integrate(self, scope_id: str) -> ScopeIntegrated | ScopeIntegrationRejected:
        """派发集成动作并回传通知（验收回执以通过论）。"""
        self._operation_seq += 1
        return await self._manager.integrate_scope(
            IntegrateScope(
                scope_id=scope_id,
                receipt="verified",
                client_op_id=f"fake-integrate-{self._operation_seq}",
            )
        )

    async def abandon(self, scope_id: str, expected_scope_epoch: int) -> ScopeAbandoned:
        """派发废弃动作并回传通知。"""
        self._operation_seq += 1
        return await self._manager.abandon_scope(
            AbandonScope(
                scope_id=scope_id,
                expected_scope_epoch=expected_scope_epoch,
                client_op_id=f"fake-abandon-{self._operation_seq}",
            )
        )

    async def release(self, scope_id: str) -> ScopeRecord:
        """回收作用域工作区，回传回收后的记录行。"""
        return await self._manager.release_scope(scope_id)
