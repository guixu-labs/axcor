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

"""agent 成员目标的暂停期回滚（真实 git、会话宿主替身）。

bash 目标的各条回滚语义由 traceback_scenarios/ 覆盖；这里只守 agent 成员特有
的一条：旧会话在暂停期被停掉，resume 后节点换新会话重跑。
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest
import yaml

from .run_plane_helpers import GraphRunPlaneEnv, await_operation_succeeded


async def _wait_until(predicate, timeout_s: float, message: str) -> None:
    """轮询等待异步条件成立（失败即 pytest.fail）。"""
    deadline = time.monotonic() + timeout_s
    while True:
        if await predicate():
            return
        if time.monotonic() > deadline:
            pytest.fail(message)
        await asyncio.sleep(0.05)


def _write_agent_rollback_workflow(tmp: Path) -> Path:
    """写单 agent 节点（带 script 验收、开工作区隔离）的工作流文件。"""
    yaml_path = tmp / "wf-agent-rollback.yaml"
    yaml_path.write_text(
        yaml.safe_dump(
            {
                "workflow": "agent-rollback",
                "work_dir": ".",
                "traceback": {"enabled": True},
                "nodes": [
                    {
                        "id": "a",
                        "task_type": "agent",
                        "acceptance": {
                            "enabled": True,
                            "type": "script",
                            "script": "test -f a.txt",
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return yaml_path


async def test_paused_rollback_of_agent_target_never_resumes_old_session(tmp_path: Path) -> None:
    """agent 成员目标的暂停期回滚：旧会话在暂停期被停掉，resume 后节点换新会话重跑。

    先 resume 再等回滚会把旧会话续跑回旧工作区，随后工作区在它运行期间被
    移除；回滚在暂停期完成后，resume 只会出生新代次的新会话。
    """
    env = GraphRunPlaneEnv(tmp_path, auto_release=False)
    run_id = await env.start_graph_run(yaml_path=_write_agent_rollback_workflow(env.tmp))

    async def _member_spawned() -> bool:
        return bool(env.node_info(run_id, "a")["workflow_controller_session_id"])

    await _wait_until(_member_spawned, 30.0, "成员未出生")
    before = env.node_info(run_id, "a")
    old_sid = before["workflow_controller_session_id"]
    old_workspace = Path(before["workspace_path"])
    (old_workspace / "a.txt").write_text("from-old", encoding="utf-8")

    await env.coord.pause_run(run_id)
    assert env.so.sessions[old_sid].state.value == "idle"  # 可续跑的暂停断点
    await env.coord.request_driver_op(
        run_id, "rollback_node", {"node_id": "a", "client_op_id": "agent-1", "expected_epoch": 1}
    )
    done = await await_operation_succeeded(env, run_id, "agent-1")
    assert done["reset"] == ["a"]

    # 暂停期：旧会话已停（不再是可以续跑的暂停断点）、旧工作区已移除、目标回 pending；
    # 停会话是落账后异步派发的等待任务，须等它生效
    async def _old_session_stopped() -> bool:
        return env.so.sessions[old_sid].state.value == "stopped"

    await _wait_until(_old_session_stopped, 30.0, "暂停期旧会话未被停掉")
    assert not old_workspace.exists()
    after = env.node_info(run_id, "a")
    assert after["status"] == "pending" and after["gen"] == 1
    assert after["workflow_controller_session_id"] is None

    await env.coord.resume_run(run_id)

    async def _new_member_spawned() -> bool:
        return env.node_info(run_id, "a")["workflow_controller_session_id"] not in (None, old_sid)

    await _wait_until(_new_member_spawned, 30.0, "resume 后节点未换新会话重跑")
    assert env.so.sessions[old_sid].state.value != "running"  # 旧会话从未被续跑
    env.so.release_all()

    async def _new_member_settled() -> bool:
        return env.node_info(run_id, "a")["status"] != "pending"

    await _wait_until(_new_member_settled, 60.0, "新会话未完成")
