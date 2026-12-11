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

"""内层 git 托管的 run 平面全链路：graph 引擎发工作区动作、协调器真实执行，
bash 节点在自己的工作区里真实执行 git。

覆盖：工作流在全新目录里自建仓并原样交还用户仓、未合并回滚撤销内层提交并留备份、
已合并回滚两条线一起回退。
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from .run_plane_helpers import GraphRunPlaneEnv, await_operation_succeeded, await_run_status

if TYPE_CHECKING:
    from collections.abc import Callable

_MANIFEST = ".workflow-controller-inner-git/manifest.json"
_INNER_LINE = "refs/inner-git/line/head"
_IDENTITY = (
    "-c",
    "user.name=node-agent",
    "-c",
    "user.email=node-agent@local",
    "-c",
    "commit.gpgsign=false",
)
_GIT = f"git {' '.join(_IDENTITY)}"


def _git(cwd: Path, *args: str) -> str:
    """测试侧 git 调用：带提交身份，失败即断言。"""
    proc = subprocess.run(
        ["git", *_IDENTITY, *args], cwd=cwd, capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, proc.stderr
    return proc.stdout.strip()


def _make_user_repo(work_root: Path) -> None:
    """用户现场：带历史的仓。"""
    work_root.mkdir(parents=True)
    _git(work_root, "init", "-q", "-b", "main")
    (work_root / "README.md").write_text("demo\n", encoding="utf-8")
    _git(work_root, "add", "README.md")
    _git(work_root, "commit", "-qm", "user: init")


def _workflow(tmp: Path, name: str, nodes: list[dict], *, max_parallel: int = 1) -> Path:
    """开启内层 git 托管的工作流（缺省串行）。"""
    path = tmp / f"wf-{name}.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "workflow": name,
                "max_parallel": max_parallel,
                "work_dir": ".",
                "traceback": {"enabled": True, "workspace": {"inner_git": "checkpointed"}},
                "nodes": nodes,
            }
        ),
        encoding="utf-8",
    )
    return path


def _bash(node_id: str, command: str, *, depends_on: list[str] | None = None) -> dict:
    """script 验收恒真的 bash 节点。"""
    return {
        "id": node_id,
        "task_type": "bash",
        "command": command,
        "acceptance": {"enabled": True, "type": "script", "script": "true"},
        **({"depends_on": depends_on} if depends_on else {}),
    }


def _outer_repo(env: GraphRunPlaneEnv, run_id: str) -> Path:
    """run 的外层私有仓目录。"""
    return env.tmp / "wd" / ".workflow-controller" / "scopes" / run_id / "repo.git"


def _run_events(env: GraphRunPlaneEnv, run_id: str, event_type: str) -> list[dict[str, Any]]:
    """指定类型的 run 键事件 payload。"""
    rows = env.so.event_router.default_store.get_run_events_sync(run_id)
    return [dict(row["data"]) for row in rows if row["event_type"] == event_type]


async def _wait_until(predicate: Callable[[], Any], timeout_s: float, message: str) -> None:
    """轮询等待条件成立（失败即抛断言）。"""
    deadline = time.monotonic() + timeout_s
    while True:
        if await predicate():
            return
        if time.monotonic() > deadline:
            raise AssertionError(message)
        await asyncio.sleep(0.05)


def _node_passed(env: GraphRunPlaneEnv, run_id: str, *node_ids: str) -> Callable[[], Any]:
    """等待用谓词：各节点均已通过（集成成功）。"""

    async def passed() -> bool:
        return all(env.node_info(run_id, nid)["status"] == "passed" for nid in node_ids)

    return passed


async def test_workflow_repository_reaches_the_user_root(tmp_path: Path) -> None:
    """工作流在全新目录里自建仓、建分支、打标签并合并回 main：Run 完成后根目录原样得到这个仓。

    对应 ops-registry-invoke 的 a2-a3 工作流：建仓节点只留一笔空提交，安装的文件保持未提交；
    后一个节点在仓里做分支、标签与合并。
    """
    env = GraphRunPlaneEnv(tmp_path)
    work_root = env.tmp / "wd"
    work_root.mkdir(parents=True)
    yaml_path = _workflow(
        env.tmp,
        "inner-git-self-built-repo",
        [
            _bash(
                "install",
                f"{_GIT} init -q -b main . && {_GIT} commit -q --allow-empty -m 'chore: init'"
                " && echo skill > SKILL.md",
            ),
            _bash(
                "run",
                f"{_GIT} checkout -q -b operators/add && mkdir -p operators/add"
                " && echo 'int add(){}' > operators/add/add.cpp"
                f" && {_GIT} add operators/add && {_GIT} commit -qm 'feat(add): 1.1'"
                f" && {_GIT} tag operators/add/done && {_GIT} checkout -q main"
                f" && {_GIT} merge -q --no-ff -m 'feat(add): merge' operators/add"
                f" && {_GIT} checkout -q operators/add",
                depends_on=["install"],
            ),
        ],
    )

    run_id = await env.start_graph_run(yaml_path=yaml_path)

    run = await await_run_status(env, run_id, {"completed"}, timeout_s=60.0)
    assert run.status == "completed", env.node_info(run_id, "run")["failure_reason"]
    assert _git(work_root, "branch", "--show-current") == "operators/add"
    assert _git(work_root, "log", "-1", "--format=%s", "main") == "feat(add): merge"
    assert _git(work_root, "log", "-1", "--format=%s", "refs/heads/operators/add") == (
        "feat(add): 1.1"
    )
    # 提交保留节点自己的作者身份，不是内核的提交身份
    assert _git(work_root, "log", "-1", "--format=%an", "refs/heads/operators/add") != (
        "workflow-controller-workspace"
    )
    assert _git(work_root, "tag", "-l") == "operators/add/done"
    # 建仓节点留下的未提交文件在根目录仍是未提交；历史里没有内核造的提交
    status = _git(work_root, "status", "--porcelain").splitlines()
    assert "?? SKILL.md" in status
    assert all(line.startswith("?? ") for line in status)
    assert not [
        subject
        for subject in _git(work_root, "log", "--all", "--format=%s").splitlines()
        if subject.startswith("integrate ")
    ]
    assert [
        _event["status"] for _event in _run_events(env, run_id, "workspace.inner_git_publish")
    ] == ["published"]


async def test_unmerged_rollback_revokes_inner_commit_and_keeps_backup(tmp_path: Path) -> None:
    """未合并回滚：重跑的节点 git log 不再含被撤销的提交；内层快照引用留住了它，事件带出引用。"""
    env = GraphRunPlaneEnv(tmp_path)
    work_root = env.tmp / "wd"
    _make_user_repo(work_root)
    yaml_path = _workflow(
        env.tmp,
        "inner-git-unmerged-rollback",
        [
            _bash(
                "dev",
                f"echo from-dev > dev.txt && {_GIT} add dev.txt && {_GIT} commit -qm 'dev commit'",
            ),
            _bash(
                "n2",
                "if [ -f dev.txt ]; then git log --topo-order --format=%s > history.txt; "
                f"else {_GIT} commit -q --allow-empty -m 'n2 first attempt' && sleep 300; fi",
            ),
        ],
        max_parallel=3,  # n2 首轮须与 dev 并行：首轮工作区里还没有 dev.txt
    )

    run_id = await env.start_graph_run(yaml_path=yaml_path)

    async def first_attempt_committed() -> bool:
        info = env.node_info(run_id, "n2")
        workspace = info.get("workspace_path")
        return bool(workspace) and _git(Path(workspace), "log", "-1", "--format=%s") == (
            "n2 first attempt"
        )

    await _wait_until(first_attempt_committed, 30.0, "n2 首轮未提交即未进入长眠")
    n2_scope = env.node_info(run_id, "n2")["workspace_scope_id"]  # 首轮的作用域，回滚后会换代
    await _wait_until(_node_passed(env, run_id, "dev"), 60.0, "dev 未集成通过")
    await env.coord.pause_run(run_id)
    await env.coord.request_driver_op(
        run_id, "rollback_node", {"node_id": "n2", "client_op_id": "rb-1", "expected_epoch": 1}
    )
    await await_operation_succeeded(env, run_id, "rb-1", timeout_s=60.0)
    await env.coord.resume_run(run_id)

    run = await await_run_status(env, run_id, {"completed"}, timeout_s=90.0)
    assert run.status == "completed", env.node_info(run_id, "n2")["failure_reason"]
    assert (work_root / "history.txt").read_text(encoding="utf-8").splitlines() == [
        "dev commit",
        "user: init",
    ]
    assert "n2 first attempt" not in _git(work_root, "log", "--format=%s").splitlines()
    [event] = _run_events(env, run_id, "workspace.inner_git_rollback")
    assert (event["scope_id"], event["scope_epoch"]) == (n2_scope, 1)
    repo = _outer_repo(env, run_id)
    backed_up = json.loads(_git(repo, "show", f"{event['backup_ref']}:{_MANIFEST}"))
    assert _git(repo, "log", "-1", "--format=%s", backed_up["head"]["commit"]) == "n2 first attempt"


async def test_integrated_rollback_retracts_inner_line(tmp_path: Path) -> None:
    """已合并回滚：内层线随外层线回到目标的建区时刻，基于其提交的下游一并失效。"""
    env = GraphRunPlaneEnv(tmp_path)
    work_root = env.tmp / "wd"
    _make_user_repo(work_root)
    user_head = _git(work_root, "rev-parse", "HEAD")
    yaml_path = _workflow(
        env.tmp,
        "inner-git-integrated-rollback",
        [
            _bash(
                "n1",
                "echo one > n1.txt && "
                f"{_GIT} add n1.txt && {_GIT} commit -qm 'n1 commit' && {_GIT} rev-parse HEAD > n1-sha.txt",
            ),
            _bash(
                "n2",
                f"echo two > n2.txt && {_GIT} add n2.txt && {_GIT} commit -qm 'n2 commit'",
                depends_on=["n1"],
            ),
            {
                "id": "n3",
                "task_type": "bash",
                "command": "sleep 300",
                "acceptance": {"enabled": False},
            },
        ],
    )

    run_id = await env.start_graph_run(yaml_path=yaml_path)
    await _wait_until(_node_passed(env, run_id, "n1", "n2"), 90.0, "n1/n2 未全部通过")
    old_n1_sha = (work_root / "n1-sha.txt").read_text(encoding="utf-8").strip()
    repo = _outer_repo(env, run_id)
    scopes = {owner: env.node_info(run_id, owner)["workspace_scope_id"] for owner in ("n1", "n2")}

    await env.coord.pause_run(run_id)
    await env.coord.request_driver_op(
        run_id,
        "rollback_node",
        {"node_id": "n1", "client_op_id": "rb-i1", "expected_epoch": 1, "expected_root_epoch": 1},
    )
    done = await await_operation_succeeded(env, run_id, "rb-i1", timeout_s=90.0)
    assert not done["preserved"]
    assert {"n1", "n2"} <= set(done["reset"])
    # 暂停期两条线已回退：内层线的 HEAD 回到用户仓的初始提交
    line = json.loads(_git(repo, "show", f"{_INNER_LINE}:{_MANIFEST}"))
    assert line["head"]["commit"] == user_head
    rollback_events = _run_events(env, run_id, "workspace.inner_git_rollback")
    # 基于 n1、n2 提交的下游 n3 一并失效
    assert {(event["scope_id"], event["scope_epoch"]) for event in rollback_events} >= {
        (scopes[owner], 1) for owner in ("n1", "n2")
    }

    await env.coord.resume_run(run_id)

    async def lineage_rerun_done() -> bool:
        n1, n2 = env.node_info(run_id, "n1"), env.node_info(run_id, "n2")
        return n1["gen"] == 1 and n2["gen"] == 1 and n1["status"] == n2["status"] == "passed"

    await _wait_until(lineage_rerun_done, 150.0, "失效集未在限期内完成重跑")
    await env.coord.stop_run(run_id)
    # 停止的 run 不自动发布；重跑后的提交仍在私有仓的内层线上，旧的已不在
    line = json.loads(_git(repo, "show", f"{_INNER_LINE}:{_MANIFEST}"))
    assert old_n1_sha not in _git(repo, "log", "--format=%H", line["head"]["commit"]).splitlines()
    assert _git(repo, "log", "-1", "--format=%s", line["head"]["commit"]) == "n2 commit"
