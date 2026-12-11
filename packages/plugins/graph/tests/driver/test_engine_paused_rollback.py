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

"""节点回滚链在暂停期的推进与完成、回执可核对字段与运行中事件的检查点引用。

暂停期的 decide 只推进回滚链与落账回执：不调度、不复位成员，图状态保持
暂停；非链的工作区回执滞留到 resume 后处理；链未落账的显式目标不被调度
抢跑。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.plugin.run_driver import EmitEvent, KillProcesses, StartProcess
from workflow_controller.plugin.workspace import (
    AbandonScope,
    PrepareScopeWorkspace,
    ScopeAbandoned,
    WorkspaceActionFailed,
)

from .test_engine import _paused_control, build_driver, decide, pick, proc_exit
from .test_engine_rollback import _op_args, _prepared, _started_driver
from .test_engine_workspace import _TRACEBACK_CFG

if TYPE_CHECKING:
    from pathlib import Path

    from workflow_controller.plugins.graph.driver.engine import GraphDriver


def _node_history(actions: list, status: str) -> list[dict]:
    """本轮动作里指定状态的节点档案事件数据。"""
    return [
        a.data
        for a in actions
        if isinstance(a, EmitEvent)
        and a.event_type == "node_history"
        and a.data.get("status") == status
    ]


def _paused_driver(tmp_path: Path) -> GraphDriver:
    """建区完毕、已进入暂停态的驱动（bash 在跑、档案有作用域映射）。"""
    driver = _started_driver(tmp_path)
    driver.on_control(_paused_control())
    return driver


def test_paused_decide_advances_chain_and_completes_at_accounting(tmp_path: Path) -> None:
    """暂停期登记即推进；落账完成即结束（工作区待 resume），图状态保持暂停、不调度。"""
    driver = _paused_driver(tmp_path)
    driver.handle_op("rollback_node", _op_args())

    actions = decide(driver)
    assert len(pick(actions, AbandonScope)) == 1  # 维护 decide 不需要任何通知即发出废弃
    assert pick(actions, StartProcess) == []

    actions = decide(
        driver,
        (ScopeAbandoned(scope_id="a-w1", new_scope_epoch=2, context="node=a"),),  # type: ignore[arg-type]
    )
    # 回执：实际重置集、还原方式、完成形态；暂停态以落账完成结束，不发建区
    op = driver.handle_op("get_operation", {"operation_id": "co-1"})
    assert op["phase"] == "succeeded"
    assert op["rebuild"] == "deferred"
    assert op["reset"] == ["a"]
    assert op["discarded"] == {}
    assert op["restored"] == {"a": {"mode": "rebuild_on_head", "to": None}}
    assert pick(actions, PrepareScopeWorkspace) == []
    assert pick(actions, StartProcess) == []
    assert driver.state.status("a") == "pending"
    assert driver.state.gen("a") == 1
    assert driver.state.snapshot()["status"] == "paused"


def test_paused_chain_never_stops_processes(tmp_path: Path) -> None:
    """暂停期不发结束进程的动作：进程已随暂停结束（退出回执滞留到 resume），动作挂起到 resume 后派发会误中新一轮。"""
    driver = _paused_driver(tmp_path)  # bash 活动仍在表里，相位还是执行中
    driver.handle_op("rollback_node", _op_args())

    actions = decide(driver)
    assert len(pick(actions, AbandonScope)) == 1
    assert pick(actions, KillProcesses) == []

    actions = decide(
        driver,
        (ScopeAbandoned(scope_id="a-w1", new_scope_epoch=2, context="node=a"),),  # type: ignore[arg-type]
    )
    assert driver.handle_op("get_operation", {"operation_id": "co-1"})["phase"] == "succeeded"
    assert pick(actions, KillProcesses) == []


def test_paused_decide_keeps_failed_graph_status(tmp_path: Path) -> None:
    """暂停期落账回滚：有失败节点时图状态保持 failed，不被回滚落账改写。"""
    driver = build_driver(
        tmp_path,
        [_bash(), {"id": "b", "task_type": "bash", "command": "true"}],
        traceback=_TRACEBACK_CFG,
        max_parallel=1,
    )
    decide(driver)
    decide(driver, (_prepared("node=a", "a-w1"),))  # type: ignore[arg-type]
    driver.state.set_node_status("b", "failed")
    driver.on_control(_paused_control())
    assert driver.state.snapshot()["status"] == "failed"
    driver.handle_op("rollback_node", _op_args())
    decide(driver)
    decide(
        driver,
        (ScopeAbandoned(scope_id="a-w1", new_scope_epoch=2, context="node=a"),),  # type: ignore[arg-type]
    )
    assert driver.handle_op("get_operation", {"operation_id": "co-1"})["phase"] == "succeeded"
    assert driver.state.snapshot()["status"] == "failed"


def test_paused_chain_failure_fails_op_and_keeps_paused(tmp_path: Path) -> None:
    """暂停期链动作失败：操作置 failed 留因，Run 仍暂停、不调度。"""
    driver = _paused_driver(tmp_path)
    driver.handle_op("rollback_node", _op_args())
    actions = decide(driver)
    abandon = pick(actions, AbandonScope)[0]

    actions = decide(
        driver,
        (
            WorkspaceActionFailed(
                action="AbandonScope",
                client_op_id=abandon.client_op_id,
                error="作用域代次不匹配",
                context="node=a",
            ),
        ),  # type: ignore[arg-type]
    )
    op = driver.handle_op("get_operation", {"operation_id": "co-1"})
    assert op["phase"] == "failed"
    assert "代次不匹配" in op["error"]
    assert driver.state.snapshot()["status"] == "paused"
    assert pick(actions, PrepareScopeWorkspace) == []
    assert pick(actions, StartProcess) == []


def test_paused_decide_holds_non_chain_workspace_receipts_until_resume(tmp_path: Path) -> None:
    """不属于回滚链的工作区回执在暂停期滞留，不在暂停期触发重试路径的重建。"""
    driver = _started_driver(tmp_path)
    driver._nodes["a"].phase = "workspace"  # 测试直置相位：模拟重试路径的欠账清理进行中
    driver.on_control(_paused_control())
    stale = ScopeAbandoned(scope_id="a-w1", new_scope_epoch=2, context="node=a")  # type: ignore[arg-type]

    actions = decide(driver, (stale,))
    assert pick(actions, PrepareScopeWorkspace) == []  # 未被回滚链认领：滞留，不在暂停期重建
    assert driver.state.node_workspace("a") is not None


def test_schedule_skips_targets_claimed_by_inflight_chain(tmp_path: Path) -> None:
    """链未落账的显式未合并目标不被调度抢跑；切片落账后再起步。"""
    driver = _started_driver(tmp_path)
    driver.handle_op(
        "rollback_nodes",
        {"targets": [{"node_id": "a", "expected_epoch": 1}], "client_op_id": "batch-1"},
    )
    actions = decide(driver)  # 废弃进行中：a 被链认领
    assert len(pick(actions, AbandonScope)) == 1
    # 模拟他者（如 resume 复位）把 a 重排为 pending——链尚未落账、映射仍指向旧作用域
    driver.state.set_node_status("a", "pending")
    actions = decide(driver)
    assert pick(actions, StartProcess) == []
    assert pick(actions, AbandonScope) == []  # 重试路径的欠账清理不抢跑

    actions = decide(
        driver,
        (ScopeAbandoned(scope_id="a-w1", new_scope_epoch=2, context="batch=batch-1/a"),),  # type: ignore[arg-type]
    )
    assert len(pick(actions, PrepareScopeWorkspace)) == 1  # 切片落账后由常规调度起步
    assert driver.state.node_workspace("a") is None


def test_running_history_carries_scope_start_checkpoint(tmp_path: Path) -> None:
    """running 事件携带本次尝试的 scope_start 检查点引用。"""
    driver = build_driver(tmp_path, [_bash()], traceback=_TRACEBACK_CFG)
    actions = decide(driver)
    assert _node_history(actions, "running") == []  # 未建区不起步

    actions = decide(driver, (_prepared("node=a", "a-w1", path="/tmp/ws"),))  # type: ignore[arg-type]
    (running,) = _node_history(actions, "running")
    assert running["checkpoint"] == {
        "kind": "git",
        "ref": "a-w1:scope_start:e1",
        "commit": "b" * 40,
    }
    # 终态事件不带检查点引用
    exited = decide(driver, (proc_exit("node=a", 1, proc_id="p1"),))  # type: ignore[arg-type]
    assert all("checkpoint" not in row for row in _node_history(exited, "failed"))


def test_prepare_recovery_restores_paused_context(tmp_path: Path) -> None:
    """重启恢复到暂停档：驱动恢复暂停语境，首个 decide 走只推进链的分支。"""
    driver = _started_driver(tmp_path)
    driver.handle_op("rollback_node", _op_args())
    driver.prepare_recovery(running=False, paused=True)
    actions = decide(driver)
    assert len(pick(actions, AbandonScope)) == 1
    assert pick(actions, StartProcess) == []


def _bash() -> dict:
    """script 验收的 bash 节点清单项。"""
    return {
        "id": "a",
        "task_type": "bash",
        "command": "true",
        "acceptance": {"enabled": True, "type": "script", "script": "true"},
    }
