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

"""内层 git 托管的协调器执行桥测试：带内层快照的检查点行、冲突种类透传、回滚备份事件与运行结束发布。

节点视角的 git 操作由计划函数在动作之间真实执行；断言落在回执通知、
检查点行、run 键事件与用户仓。
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.core.checkpoints import CheckpointStore
from workflow_controller.plugin.workspace import (
    AbandonScope,
    CommitScopeTerminal,
    IntegrateScope,
    IntegrationLineRetracted,
    PrepareScopeWorkspace,
    RetractIntegrationLine,
    RetractTarget,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeTerminalCommitted,
    ScopeWorkspacePrepared,
    WorkspaceActionFailed,
    WorkspaceTreeConfig,
)

from ...workspace._support import make_user_git_root, node_git
from .test_workspace_bridge import BridgeHarness, ProbeDriver, _notes_of

if TYPE_CHECKING:
    from workflow_controller.plugin.run_driver import RunAction

_PUBLISH_EVENT = "workspace.inner_git_publish"
_ROLLBACK_EVENT = "workspace.inner_git_rollback"


def _root(tmp_path: Path, *, with_repo: bool) -> Path:
    """工作区树根目录：with_repo 为真时是带历史的用户仓，否则是没有 .git 的全新目录。"""
    work_root = tmp_path / "root"
    work_root.mkdir()
    if with_repo:
        make_user_git_root(work_root)
    else:
        (work_root / "design").mkdir()
        (work_root / "design" / "base.md").write_text("base\n", encoding="utf-8")
    return work_root


def _config(work_root: Path) -> WorkspaceTreeConfig:
    """内层 git 托管的树配置。"""
    return WorkspaceTreeConfig(root_dir=str(work_root), inner_git="checkpointed")


def _commit_as_node(workspace: Path, relative: str, text: str, message: str) -> str:
    """节点在自己的工作区里提交一个文件，返回提交号。"""
    target = workspace / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")
    node_git(["add", "--", relative], workspace)
    node_git(["commit", "-qm", message], workspace)
    return node_git(["rev-parse", "HEAD"], workspace).strip()


def _prepare(config: WorkspaceTreeConfig, key: str) -> PrepareScopeWorkspace:
    """在集成根下建一个节点工作区的动作。"""
    return PrepareScopeWorkspace(config=config, scope_key=key, client_op_id=f"op-{key}")


async def _checkpoint_rows(run_id: str, h: BridgeHarness) -> dict[str, list[Any]]:
    """run 的检查点行，按触发时机分组。"""
    checkpoints = CheckpointStore(h.store.db_path)
    rows = await checkpoints.list_for_tree(f"{run_id}-root")
    checkpoints.close()
    by_trigger: dict[str, list[Any]] = {}
    for row in rows:
        by_trigger.setdefault(row.trigger.value, []).append(row)
    return by_trigger


# ── 运行结束发布 ────────────────────────────────────────────────


async def test_workflow_repository_is_published_to_a_fresh_root(tmp_path: Path) -> None:
    """工作流在全新目录里自建仓并做分支、标签、合并：Run 完成后根目录原样得到这个仓，检查点行带内层快照。"""
    work_root = _root(tmp_path, with_repo=False)
    workflow_head: dict[str, str] = {}

    def plan(driver: ProbeDriver) -> list[RunAction] | None:
        if _notes_of(driver, ScopeIntegrated):
            return None
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare(_config(work_root), "run")]
        workspace = Path(prepared[0].workspace_path)
        if not _notes_of(driver, ScopeTerminalCommitted):
            node_git(["init", "-q", "-b", "main"], workspace)
            node_git(["commit", "-q", "--allow-empty", "-m", "chore: initialize"], workspace)
            node_git(["checkout", "-q", "-b", "operators/add"], workspace)
            _commit_as_node(workspace, "operators/add.cpp", "int add(){}\n", "feat(add): 1.1")
            node_git(["tag", "operators/add/done"], workspace)
            node_git(["checkout", "-q", "main"], workspace)
            node_git(
                ["merge", "-q", "--no-ff", "-m", "feat(add): merge", "operators/add"], workspace
            )
            node_git(["checkout", "-q", "operators/add"], workspace)
            workflow_head["head"] = node_git(["rev-parse", "HEAD"], workspace).strip()
            return [CommitScopeTerminal(scope_id="run", client_op_id="op-terminal")]
        return [IntegrateScope(scope_id="run", client_op_id="op-integrate")]

    h = BridgeHarness(tmp_path, plan)
    run_id = await h.start_and_finish(work_dir=work_root)

    assert not _notes_of(h.driver, WorkspaceActionFailed)
    rows = await _checkpoint_rows(run_id, h)
    assert [(row.scope_id, len(row.inner_git_commit or "")) for row in rows["scope_start"]] == [
        (f"{run_id}-root", 40),
        ("run", 40),
    ]
    assert len(rows["terminal"][0].inner_git_commit or "") == 40
    [integration] = rows["integration"]
    assert integration.inner_git_commit == rows["terminal"][0].inner_git_commit
    assert (await h.store.get(run_id)).status == "completed"
    assert node_git(["branch", "--show-current"], work_root).strip() == "operators/add"
    assert node_git(["rev-parse", "HEAD"], work_root).strip() == workflow_head["head"]
    assert node_git(["log", "-1", "--format=%s", "main"], work_root).strip() == "feat(add): merge"
    assert node_git(["for-each-ref", "--format=%(refname:short)"], work_root).split() == [
        "main",
        "operators/add",
        "operators/add/done",
    ]
    [event] = h.run_events(run_id, _PUBLISH_EVENT)
    assert event["status"] == "published"


async def test_run_end_publish_is_pending_when_user_committed_during_run(tmp_path: Path) -> None:
    """运行期间用户自己提交：发布置 pending、Run 照常完成，用户仓不被覆盖。"""
    work_root = _root(tmp_path, with_repo=True)

    def plan(driver: ProbeDriver) -> list[RunAction] | None:
        if _notes_of(driver, ScopeIntegrated):
            node_git(["commit", "-q", "--allow-empty", "-m", "user work"], work_root)
            return None
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare(_config(work_root), "node-dev")]
        if not _notes_of(driver, ScopeTerminalCommitted):
            _commit_as_node(
                Path(prepared[0].workspace_path), "design/a.md", "from-dev\n", "dev: add design"
            )
            return [CommitScopeTerminal(scope_id="node-dev", client_op_id="op-terminal")]
        return [IntegrateScope(scope_id="node-dev", client_op_id="op-integrate")]

    h = BridgeHarness(tmp_path, plan)
    run_id = await h.start_and_finish(work_dir=work_root)

    assert (await h.store.get(run_id)).status == "completed"
    assert node_git(["log", "-1", "--format=%s"], work_root).strip() == "user work"
    [event] = h.run_events(run_id, _PUBLISH_EVENT)
    assert event["status"] == "pending"
    # 发布没写用户仓，但根检出文件照常随集成同步
    assert (work_root / "design" / "a.md").read_text(encoding="utf-8") == "from-dev\n"


# ── 冲突种类与回滚备份 ──────────────────────────────────────────


async def test_inner_conflict_kind_reaches_rejection_and_event(tmp_path: Path) -> None:
    """并行写者都改内层 git：拒绝通知与 fault 事件以 conflict_kind=inner_git 透传，没有冲突路径。"""
    work_root = _root(tmp_path, with_repo=True)

    def plan(driver: ProbeDriver) -> list[RunAction] | None:
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare(_config(work_root), "node-a"), _prepare(_config(work_root), "node-b")]
        if not _notes_of(driver, ScopeTerminalCommitted):
            for note, name in zip(prepared, ("a", "b"), strict=True):
                _commit_as_node(
                    Path(note.workspace_path), f"{name}.txt", f"from {name}\n", f"{name} commit"
                )
            return [
                CommitScopeTerminal(scope_id="node-a", client_op_id="op-terminal-a"),
                CommitScopeTerminal(scope_id="node-b", client_op_id="op-terminal-b"),
            ]
        if not _notes_of(driver, ScopeIntegrationRejected):
            return [
                IntegrateScope(scope_id="node-a", client_op_id="op-integrate-a"),
                IntegrateScope(scope_id="node-b", client_op_id="op-integrate-b"),
            ]
        return None

    h = BridgeHarness(tmp_path, plan)
    run_id = await h.start_and_finish(work_dir=work_root)

    outcomes = [
        note
        for note in h.driver.notes
        if isinstance(note, (ScopeIntegrated, ScopeIntegrationRejected))
    ]
    assert [type(note).__name__ for note in outcomes] == [
        "ScopeIntegrated",
        "ScopeIntegrationRejected",
    ]
    [rejected] = _notes_of(h.driver, ScopeIntegrationRejected)
    assert (rejected.scope_id, rejected.conflict_kind, rejected.conflict_paths) == (
        "node-b",
        "inner_git",
        (),
    )
    [event] = h.run_events(run_id, "fault.workspace_conflict")
    assert (event["conflict_kind"], event["conflict_paths"]) == ("inner_git", [])


async def test_abandon_emits_rollback_event_with_backup_ref(tmp_path: Path) -> None:
    """未合并回滚的废弃：workspace.inner_git_rollback 事件带出内层快照引用，被撤销的提交可据此找回。"""
    work_root = _root(tmp_path, with_repo=True)

    def plan(driver: ProbeDriver) -> list[RunAction] | None:
        if _notes_of(driver, ScopeAbandoned):
            return None
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare(_config(work_root), "node-a")]
        _commit_as_node(Path(prepared[0].workspace_path), "design/a.md", "from-a\n", "a commit")
        return [
            AbandonScope(
                scope_id="node-a",
                expected_scope_epoch=prepared[0].scope_epoch,
                client_op_id="rb-abandon-1",
                context="node=a",
            )
        ]

    h = BridgeHarness(tmp_path, plan)
    run_id = await h.start_and_finish(work_dir=work_root)

    [event] = h.run_events(run_id, _ROLLBACK_EVENT)
    assert (event["scope_id"], event["scope_epoch"]) == ("node-a", 1)
    assert event["backup_ref"] == "refs/inner-git/scopes/node-a/1/head"


async def test_retraction_emits_rollback_event_for_invalidated_scope(tmp_path: Path) -> None:
    """已合并回滚：失效作用域的内层快照引用随 workspace.inner_git_rollback 事件带出。"""
    work_root = _root(tmp_path, with_repo=True)

    def plan(driver: ProbeDriver) -> list[RunAction] | None:
        if any(
            _notes_of(driver, kind) for kind in (IntegrationLineRetracted, WorkspaceActionFailed)
        ):
            return None
        if _notes_of(driver, ScopeIntegrated):
            return [
                RetractIntegrationLine(
                    targets=(RetractTarget("node-a", "node-a:scope_start:e1"),),
                    expected_root_epoch=1,
                    client_op_id="rb-retract-1",
                    context="node=a",
                )
            ]
        prepared = _notes_of(driver, ScopeWorkspacePrepared)
        if not prepared:
            return [_prepare(_config(work_root), "node-a")]
        if not _notes_of(driver, ScopeTerminalCommitted):
            _commit_as_node(Path(prepared[0].workspace_path), "design/a.md", "from-a\n", "a commit")
            return [CommitScopeTerminal(scope_id="node-a", client_op_id="op-terminal")]
        return [IntegrateScope(scope_id="node-a", client_op_id="op-integrate")]

    h = BridgeHarness(tmp_path, plan)
    run_id = await h.start_and_finish(work_dir=work_root)

    [event] = h.run_events(run_id, _ROLLBACK_EVENT)
    assert (event["scope_id"], event["scope_epoch"], event["backup_ref"]) == (
        "node-a",
        1,
        "refs/inner-git/scopes/node-a/1/head",
    )
