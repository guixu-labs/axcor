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

"""回滚生成器时，旧子图在工作区映射清理前已经从活动图移除。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from workflow_controller.plugin.workspace import (
    RestoreCommitted,
    RetractIntegrationLine,
)
from workflow_controller.plugins.graph.driver import scheduler

from .test_engine import _paused_control, decide, pick
from .test_engine_batch_rollback import (
    _batch_args,
    _drive_passed,
    _generator_with_two_children_driver,
    _op_record,
    _retracted_note,
)

if TYPE_CHECKING:
    from pathlib import Path

    from workflow_controller.plugins.graph.driver.engine import GraphDriver

CHILDREN = ["gen:s1", "gen:s2"]
INVALIDATED = (("gen-w1", 2), ("gen:s1-w1", 2), ("gen:s2-w1", 2))


def _start(tmp_path: Path, *, batch: bool = False) -> tuple[GraphDriver, RetractIntegrationLine]:
    """让两个子节点均已合入，再在暂停状态下回滚生成器。"""
    driver = _generator_with_two_children_driver(tmp_path)
    for child in CHILDREN:
        _drive_passed(driver, child)
    driver.on_control(_paused_control())
    if batch:
        driver.handle_op("rollback_nodes", _batch_args(("gen",), root_epoch=1))
    else:
        driver.handle_op(
            "rollback_node",
            dict(node_id="gen", client_op_id="co-1", expected_epoch=1, expected_root_epoch=1),
        )
    [action] = pick(decide(driver), RetractIntegrationLine)
    return driver, action


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_discarded_children_are_archived_but_not_cleared_twice(tmp_path: Path, batch: bool) -> None:
    """回执覆盖父子时清空生成器映射、保留历史，并且只登记一次回滚。"""
    driver, action = _start(tmp_path, batch=batch)
    note = replace(_retracted_note(INVALIDATED), context=action.context)
    decide(driver, (note,))
    state = driver.state
    record = _op_record(driver)
    assert record["phase"] == "succeeded"
    assert record["discarded"] == {"gen": CHILDREN}
    assert state.node_workspace("gen") is None
    assert state.subgraph_node_ids("gen") == []
    snap = state.snapshot()
    for child in CHILDREN:
        assert child not in snap["nodes"] and child not in driver.dag.all_ids()
        assert snap["retired_instances"][f"{child}#0"]["workspace_scope_id"] == f"{child}-w1"
    assert state.gen("gen") == 1
    assert len(snap["rollback_edges"]) == 1


def _interrupted(
    tmp_path: Path, *, cleared: bool = True
) -> tuple[GraphDriver, RetractIntegrationLine]:
    """模拟旧版本已写入换代记录，尚未发出 RestoreCommitted 的中断点。"""
    driver, action = _start(tmp_path)
    plan = scheduler.plan_integrated_restore(
        driver.state,
        driver.dag,
        "gen",
        scheduler.RollbackReason("gen", "rollback"),
        0,
        {"gen", *CHILDREN},
    )
    assert plan is not None
    scheduler.apply_rollback(driver.state, driver.dag, plan)
    if cleared:
        driver.state.clear_node_workspace("gen")
    driver.prepare_recovery(running=False, paused=True)
    return driver, action


@pytest.mark.parametrize("cleared", [False, True], ids=["before_clear", "after_clear"])
def test_recover_interrupted_cleanup_once(tmp_path: Path, cleared: bool) -> None:
    """原操作号取回相同回执后只补确认，不再次换代。"""
    driver, action = _interrupted(tmp_path, cleared=cleared)
    assert pick(decide(driver), RetractIntegrationLine) == [action]
    note = replace(_retracted_note(INVALIDATED), context=action.context)
    assert len(pick(decide(driver, (note,)), RestoreCommitted)) == 1
    assert _op_record(driver)["phase"] == "succeeded"
    assert driver.state.node_workspace("gen") is None
    assert _op_record(driver)["reset"] == sorted(["gen", *CHILDREN])
    assert not pick(decide(driver, (note,)), RestoreCommitted)
    snap = driver.state.snapshot()
    assert driver.state.gen("gen") == 1
    assert len(snap["rollback_edges"]) == 1
    assert snap["rollbacks"] == {"gen:gen": 1}


def test_reject_different_workspaces_on_recovery(tmp_path: Path) -> None:
    """回执少了一个工作区时不得把原回滚登记为成功，原因指向证据核对。"""
    driver, action = _interrupted(tmp_path)
    assert pick(decide(driver), RetractIntegrationLine) == [action]
    note = replace(_retracted_note(INVALIDATED[:-1]), context=action.context)
    assert not pick(decide(driver, (note,)), RestoreCommitted)
    record = _op_record(driver)
    assert record["phase"] == "failed"
    assert record["error"] == "中断的回滚无法接续：回执失效清单与归档工作区不一致"
    assert driver.state.gen("gen") == 1


def test_recovery_does_not_rewind_a_started_generation(tmp_path: Path) -> None:
    """新代已启动时拒绝重发，不能误删新工作区。"""
    driver, _ = _interrupted(tmp_path)
    driver.state.increment_attempts("gen")
    assert not pick(decide(driver), RetractIntegrationLine)
    assert _op_record(driver)["phase"] == "failed"
    assert driver.state.attempts("gen") == 1


def test_recovery_does_not_clear_reassigned_workspace(tmp_path: Path) -> None:
    """重发和收到回执之间如果工作区被替换，保留新映射并拒绝确认。"""
    driver, action = _interrupted(tmp_path)
    assert pick(decide(driver), RetractIntegrationLine) == [action]
    driver.state.set_node_workspace("gen", "gen-w1", 2, str(tmp_path))
    note = replace(_retracted_note(INVALIDATED), context=action.context)
    assert not pick(decide(driver, (note,)), RestoreCommitted)
    record = _op_record(driver)
    assert record["phase"] == "failed"
    assert record["error"] == "中断的回滚无法接续：当前映射与归档工作区不一致：gen"
    assert driver.state.node_workspace("gen") == ("gen-w1", 2, str(tmp_path))
