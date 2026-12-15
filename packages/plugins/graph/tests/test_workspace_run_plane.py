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

"""工作区隔离的 run 平面全链路：graph 引擎发工作区动作、协调器真实执行，

回执后 bash 进程在作用域工作区内执行、验收通过经真实 git 集成回根检出。
"""

from __future__ import annotations

import asyncio
import sqlite3
import time
from pathlib import Path

import pytest
import yaml

from .run_plane_helpers import GraphRunPlaneEnv, await_run_status


def _write_traceback_workflow(tmp: Path, nodes: list[dict]) -> Path:
    """开启工作区隔离的节点工作流。"""
    path = tmp / "wf-traceback.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "workflow": "traceback",
                "max_parallel": 2,
                "work_dir": ".",
                "traceback": {"enabled": True},
                "nodes": nodes,
            }
        ),
        encoding="utf-8",
    )
    return path


_SUBGRAPH = {
    "workflow": "sub",
    "max_parallel": 1,
    "work_dir": ".",
    "nodes": [
        {
            "id": "s1",
            "task_type": "bash",
            "command": "echo sub-done > sub-out.txt",
            "acceptance": {"enabled": False},
        }
    ],
}


async def test_subgraph_child_with_colon_id_gets_valid_workspace_branch(
    tmp_path: Path,
) -> None:
    """子图子节点（ID 含冒号）建区：分支名转义后合法，run 完成且产出集成。"""
    env = GraphRunPlaneEnv(tmp_path)
    work_root = env.tmp / "wd"
    work_root.mkdir()
    (work_root / "sub.yaml").write_text(yaml.safe_dump(_SUBGRAPH), encoding="utf-8")
    yaml_path = _write_traceback_workflow(
        env.tmp,
        [
            {
                "id": "gen",
                "task_type": "subgraph",
                "file": "sub.yaml",
                "acceptance": {"enabled": False},
            }
        ],
    )
    run_id = await env.start_graph_run(yaml_path=yaml_path)

    run = await await_run_status(env, run_id, {"completed"})

    assert run.status == "completed"
    assert (work_root / "sub-out.txt").read_text(encoding="utf-8").strip() == "sub-done"
    assert env.node_info(run_id, "gen:s1")["status"] == "passed"
    # 子节点作用域分支按转义键留存：冒号编码为 %3A，为合法分支名
    repo_git = work_root / ".workflow-controller" / "scopes" / run_id / "repo.git"
    assert (repo_git / "refs" / "heads" / "scope" / "gen%3As1-w1").is_file()


@pytest.mark.parametrize("generator_type", ["bash", "agent"])
async def test_generator_reads_subgraph_from_its_scope_workspace(
    tmp_path: Path, generator_type: str
) -> None:
    """开启隔离的 generator：子图 yaml 写在作用域工作区、尚未集成，generator 从该工作区读出。

    bash 进程型由生成命令落盘；agent 型由成员会话写进自己的工作目录。
    子图并入后子节点照常隔离执行，整图完成。
    """
    env = GraphRunPlaneEnv(tmp_path)
    subgraph_yaml = yaml.safe_dump(_SUBGRAPH)

    def _write_member_subgraph(cfg) -> None:
        (Path(cfg.cwd) / "sub.yaml").write_text(subgraph_yaml, encoding="utf-8")

    env.so.on_member_spawn = _write_member_subgraph
    yaml_path = _write_traceback_workflow(
        env.tmp,
        [
            {
                "id": "gen",
                "task_type": "generator",
                "generator_type": generator_type,
                "command": f"cat > sub.yaml <<'EOF'\n{subgraph_yaml}EOF",
                "subgraph": {"output": "sub.yaml"},
                "acceptance": {"enabled": True, "type": "script", "script": "test -f sub.yaml"},
            }
        ],
    )
    run_id = await env.start_graph_run(yaml_path=yaml_path)

    run = await await_run_status(env, run_id, {"completed", "failed"})

    assert run.status == "completed", env.node_info(run_id, "gen")["failure_reason"]
    work_root = env.tmp / "wd"
    assert (work_root / "sub-out.txt").read_text(encoding="utf-8").strip() == "sub-done"
    assert env.node_info(run_id, "gen")["status"] == "passed"
    assert env.node_info(run_id, "gen:s1")["status"] == "passed"


async def _wait_until(predicate, timeout_s: float, message: str) -> None:
    """轮询等待条件成立，超时按给定信息判失败。"""
    deadline = time.monotonic() + timeout_s
    while not predicate():
        if time.monotonic() > deadline:
            pytest.fail(message)
        await asyncio.sleep(0.02)


async def _await_n2_rebuilt(
    rebooted: GraphRunPlaneEnv, run_id: str, old_n2: str
) -> tuple[dict[str, dict], list[dict]]:
    """等待崩溃恢复完成旧作用域废弃与新工作区重建，返回作用域表与新 n2 记录。"""
    deadline = time.monotonic() + 30.0
    while True:
        scopes = {s["scope_id"]: s for s in await rebooted.coord.list_run_scopes(run_id)}
        new_n2 = [s for sid, s in scopes.items() if s["owner_ref"] == "n2" and sid != old_n2]
        if new_n2 and scopes[old_n2]["state"] == "discarded":
            return scopes, new_n2
        if time.monotonic() > deadline:
            pytest.fail("恢复后未完成旧作用域废弃与新工作区重建")
        await asyncio.sleep(0.05)


async def test_crash_recovery_rebuilds_workspace_tree_and_resumes(tmp_path: Path) -> None:
    """崩溃后重开：树运行时经深度恢复从作用域记录表重建后续跑。

    n1 已集成（记录重建保留）、n2 崩溃时在跑（重排走欠账清理：旧作用域
    废弃、新工作区重跑）；集成线与根检出原样，根代次不变。
    """
    env = GraphRunPlaneEnv(tmp_path)
    yaml_path = _write_traceback_workflow(
        env.tmp,
        [
            {
                "id": "n1",
                "task_type": "bash",
                "command": "echo one > n1.txt",
                "acceptance": {"enabled": True, "type": "script", "script": "true"},
            },
            {
                "id": "n2",
                "task_type": "bash",
                "command": "sleep 300",
                "acceptance": {"enabled": False},
            },
        ],
    )
    run_id = await env.start_graph_run(yaml_path=yaml_path)
    await _wait_until(
        lambda: (
            env.node_info(run_id, "n1")["status"] == "passed"
            and env.node_info(run_id, "n2")["status"] == "running"
        ),
        20.0,
        "崩溃前现场未就绪",
    )
    old_scopes = {s["scope_id"]: s for s in await env.coord.list_run_scopes(run_id)}
    old_n1 = next(s["scope_id"] for s in old_scopes.values() if s["owner_ref"] == "n1")
    old_n2 = next(s["scope_id"] for s in old_scopes.values() if s["owner_ref"] == "n2")

    # 模拟 kill -9：弃置环境（无 stop 收尾），同库重装配后 boot 恢复
    rebooted = GraphRunPlaneEnv(tmp_path)
    await rebooted.recover()
    scopes, new_n2 = await _await_n2_rebuilt(rebooted, run_id, old_n2)

    # 记录重建断言：n1 已集成的行保留、根代次不变、n2 旧作用域换代废弃
    assert scopes[old_n1]["state"] in ("integrated", "released")
    assert (
        scopes[old_n1]["integration_base_commit"] == old_scopes[old_n1]["integration_base_commit"]
    )
    assert scopes[f"{run_id}-root"]["root_epoch"] == 1
    assert scopes[old_n2]["scope_epoch"] == 2
    assert new_n2[0]["state"] == "active"

    await rebooted.coord.stop_run(run_id)
    # 集成线与根检出经恢复原样：n1 产出仍在
    assert (tmp_path / "wd" / "n1.txt").read_text(encoding="utf-8").strip() == "one"


def _checkpoint_triggers(db_path: Path, scope_id: str) -> set[str]:
    """作用域检查点表中该作用域的全部 trigger。"""
    with sqlite3.connect(db_path) as conn:
        rows = conn.execute("SELECT trigger FROM scope_checkpoints WHERE scope_id = ?", (scope_id,))
        return {row[0] for row in rows}


def _write_agent_chain_workflow(tmp: Path) -> Path:
    """写 agent(a) → bash(b) 的隔离工作流：b 读 a 的产出（下游从集成头建区才读得到）。"""
    return _write_traceback_workflow(
        tmp,
        [
            {
                "id": "a",
                "task_type": "agent",
                "acceptance": {"enabled": True, "type": "script", "script": "test -f a.txt"},
            },
            {
                "id": "b",
                "task_type": "bash",
                "command": "test -f a.txt && echo ok > b.txt",
                "depends_on": ["a"],
            },
        ],
    )


async def test_cold_recovery_reused_member_session_integrates_into_root(tmp_path: Path) -> None:
    """进程重启后复用活动成员会话：终态提交 → 验收 → 集成照常走完。

    重启后工作区树不在内存，终态提交与集成按盘上配置重建树执行；节点
    产出进根检出、作用域工作区释放，下游从集成头建区读得到产出。
    """
    env = GraphRunPlaneEnv(tmp_path, auto_release=False)
    run_id = await env.start_graph_run(yaml_path=_write_agent_chain_workflow(env.tmp))
    await _wait_until(
        lambda: env.node_info(run_id, "a")["workflow_controller_session_id"],
        30.0,
        "崩溃前节点 a 的成员未出生",
    )
    crashed = env.node_info(run_id, "a")
    sid = crashed["workflow_controller_session_id"]
    scope_a = crashed["workspace_scope_id"]
    # 成员崩溃前已落在作用域工作区的产物（假会话不写文件，由测试代写）
    (Path(crashed["workspace_path"]) / "a.txt").write_text("from-a", encoding="utf-8")

    # 模拟 kill -9：弃置环境（无 stop 收尾）；重启后成员从持久层恢复为可续跑的暂停态
    rebooted = GraphRunPlaneEnv(tmp_path)
    rebooted.so.restore_paused_session(sid)
    await rebooted.recover()
    resumed = rebooted.so.sessions[sid]
    await _wait_until(lambda: resumed.state.value == "running", 30.0, "恢复后成员会话未被续跑")
    assert run_id not in getattr(rebooted.coord, "_workspace_trees")  # 工作区树不在内存

    rebooted.so.release_all()
    await _wait_until(
        lambda: rebooted.node_info(run_id, "b")["status"] != "pending",
        60.0,
        "恢复后 a 未收尾、下游 b 未起步",
    )
    work_root = tmp_path / "wd"
    assert (work_root / "a.txt").read_text(encoding="utf-8") == "from-a"
    scopes = await rebooted.coord.list_run_scopes(run_id)
    scope_states = {scope["scope_id"]: scope["state"] for scope in scopes}
    assert scope_states.get(scope_a) in ("integrated", "released")
    assert not Path(crashed["workspace_path"]).exists()  # 集成后工作区释放

    run = await await_run_status(rebooted, run_id, {"completed"})
    assert run.status == "completed"
    assert (work_root / "b.txt").read_text(encoding="utf-8").strip() == "ok"
    assert rebooted.node_info(run_id, "a")["status"] == "passed"
    assert rebooted.node_info(run_id, "b")["status"] == "passed"
    assert _checkpoint_triggers(rebooted.store.db_path, scope_a) == {"scope_start", "terminal"}
