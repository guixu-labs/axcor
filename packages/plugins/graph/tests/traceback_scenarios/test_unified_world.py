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

"""统一示例世界上的五条用例：未合并回滚、已合并回滚（含只回滚单个目标的变体），以及两者混合的批量请求。

每条用例的骨架相同：搭现场 → 暂停 → 请求回滚 → 断言暂停态 → resume → 跑完断言
终态。暂停路径是修复闭环实际走的路径（规格 §12.1 第 6 条）：回滚链在暂停期推进，
并以落账完成结束。各情形的图见 README.md。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
import yaml

from .harness import TracebackWorld, UnifiedTimeline

if TYPE_CHECKING:
    from pathlib import Path


async def test_merge_rolled_back_nodes_and_resume_same_run(tmp_path: Path) -> None:
    """回归合并 A、B 的候选图，验证产物、代次和 Run ID 都能原地接续。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    await UnifiedTimeline(world).play_to("D")
    await world.pause()
    receipt = await world.rollback_nodes("merge-a-b", ["A", "B"], root_epoch=1)
    assert receipt["phase"] == "succeeded"
    assert world.root_files() == {"f.txt": "f", "u.txt": "u"}

    source = tmp_path / "program" / "unified-world.yaml"
    config = yaml.safe_load(source.read_text(encoding="utf-8"))
    config["nodes"] = [node for node in config["nodes"] if node["id"] not in {"A", "B"}]
    for node in config["nodes"]:
        if node["id"] in {"C", "D"}:
            node["depends_on"] = ["AB"]
    config["nodes"].append(
        {
            "id": "AB",
            "task_type": "bash",
            "command": "test -f u.txt && test -f f.txt && echo ab > ab.txt",
            "depends_on": ["U", "F"],
        }
    )
    replacement = source.with_name("merged.yaml")
    replacement.write_text(yaml.safe_dump(config), encoding="utf-8")
    before = world.env.driver_of(world.run_id).snapshot()

    with pytest.raises(ValueError, match="既有状态无法保留"):
        await world.api.reload_run_definition(world.run_id, replacement)
    with pytest.raises(ValueError, match="回滚操作不存在"):
        await world.api.reload_run_definition(
            world.run_id, replacement, rollback_operation_id="unknown-rollback"
        )
    # 回执保留了 F。如果删掉 F，即使前置依赖也在新定义里改掉，仍应拒绝。
    invalid = source.with_name("drops-preserved-node.yaml")
    invalid_nodes = [
        {**node, "depends_on": ["U"]} if node["id"] == "AB" else node
        for node in config["nodes"]
        if node["id"] != "F"
    ]
    invalid.write_text(yaml.safe_dump({**config, "nodes": invalid_nodes}), encoding="utf-8")
    with pytest.raises(ValueError, match=r"需先回滚这些节点.*F"):
        await world.api.reload_run_definition(
            world.run_id, invalid, rollback_operation_id=receipt["operation_id"]
        )
    assert world.env.driver_of(world.run_id).snapshot() == before

    merged = await world.api.reload_run_definition(
        world.run_id, replacement, rollback_operation_id=receipt["operation_id"]
    )
    assert merged["added_nodes"] == ["AB"]
    assert merged["removed_nodes"] == ["A", "B"]
    assert merged["rollback_operation_id"] == receipt["operation_id"]
    driver = world.env.driver_of(world.run_id)
    assert driver.state.gen("AB") == receipt["new_gen"]
    assert driver.dag.all_ids().isdisjoint({"A", "B"})
    history = driver.state.snapshot()["retired_instances"]
    assert {"A#0", "B#0"} <= history.keys()
    assert world.node("F") == before["state"]["nodes"]["F"]
    changed = (await world.events("definition_reloaded"))[-1]["data"]
    assert changed["removed_nodes"] == ["A", "B"]
    assert changed["rollback_operation_id"] == receipt["operation_id"]

    await world.resume()
    assert await world.finish() == "completed"
    assert world.node("AB")["status"] == "passed"
    assert world.root_files() == {
        "ab.txt": "ab",
        "c.txt": "c",
        "d.txt": "d",
        "e.txt": "e",
        "f.txt": "f",
        "g.txt": "g",
        "u.txt": "u",
    }


async def test_unmerged_pair_reruns_descendants_without_touching_the_line(tmp_path: Path) -> None:
    """情形一：A、B 都未合并。线一动不动，新一轮自当前集成头重建。

    规格 §9.1、§9.3、§17 第 6、13 项。reset 集看 DAG 后代闭包：未起步的 C、D、E
    也在里面，与 A、B 毫无依赖的 G 不在。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("U")
    await timeline.release("F")  # 只放行 F：A、B 继续停在闸门
    line_before = world.line_commits()

    await world.pause()
    receipt = await world.rollback_nodes("rb-1", ["A", "B"])

    rerun = ["A", "B", "C", "D", "E"]
    assert (receipt["kind"], receipt["targets"], receipt["merged_from"]) == (
        "rollback_nodes",
        ["A", "B"],
        {},
    )
    assert receipt["reset"] == rerun
    assert receipt["restored"] == {
        node: {"mode": "rebuild_on_head", "to": None} for node in "AB"
    }  # 暂停态：新工作区待 resume 后建立
    assert (receipt["new_gen"], receipt["new_root_epoch"], receipt["rebuild"]) == (1, 0, "deferred")
    assert world.line_commits() == line_before  # 集成线连提交哈希都没变
    assert world.root_files() == {"f.txt": "f", "u.txt": "u"}
    assert world.generations() == {1: rerun}  # G 不在 reset 集，留在第 0 代
    assert await world.scopes() == {
        "A": ("discarded", 2),
        "B": ("discarded", 2),
        "F": ("released", 1),  # 失效集外：一行没动
        "U": ("released", 1),
        "root": ("active", 1),  # 线没动：根代次不变
    }

    await world.resume()
    await world.held("A", "B")
    assert world.sees("A") == ["a.txt", "f.txt", "u.txt"]  # 自当前线头重建：带 F 的成果
    settled = await world.operation("rb-1")
    assert settled["rebuild"] == "ready"
    assert settled["restored"]["A"]["to"] == world.line_commit("F")

    assert await world.finish() == "completed"
    assert world.generations() == {1: rerun}


async def test_passed_pair_resets_by_build_lineage_not_by_dag(tmp_path: Path) -> None:
    """情形三：A、B 都已合并。失效集按建区基线的谱系算，保留者换序重放。

    规格 §9.2、§9.2.1、§9.3、§17 第 7、29 项。F 比 A 晚合入，却保留不重跑：它建区
    早，工作区里没有 A 的成果。G 与 A、B 毫无依赖，却要重跑：它建区晚，工作区里
    有 A 的成果。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("D")
    h0 = world.line_commit("U")  # A、B 建区时的线头：回退点
    f_commit = world.line_commit("F")
    assert world.sees("G") == ["a.txt", "g.txt", "u.txt"]  # G 建区时线上已有 A 的成果

    await world.pause()
    receipt = await world.rollback_nodes("rb-1", ["A", "B"], root_epoch=1)

    rerun = ["A", "B", "C", "D", "E", "G"]
    assert (receipt["reset"], receipt["preserved"]) == (rerun, ["F"])
    assert receipt["restored"] == {node: {"mode": "retract_line", "to": h0} for node in "AB"}
    assert (receipt["new_gen"], receipt["new_root_epoch"], receipt["rebuild"]) == (1, 2, "deferred")
    assert await world.invalidated() == rerun  # nodes_rollback 事件与回执同源
    # 回退点是最早的建区基线 H0：U 的成果原样留在线上；F 被重放：提交换了、内容不变
    assert world.line() == ["baseline", "U", "F"]
    assert world.line_commit("F") != f_commit
    assert world.root_files() == {"f.txt": "f", "u.txt": "u"}
    assert world.generations() == {1: rerun}
    assert await world.scopes() == {
        **{node: ("discarded", 2) for node in "ABCDEG"},
        "F": ("released", 1),  # 保留者：一行没动
        "U": ("released", 1),
        "root": ("active", 2),  # 集成线动了：根代次 +1
    }

    await world.resume()
    await world.held("A", "B", "G")
    assert world.sees("A") == ["a.txt", "f.txt", "u.txt"]  # 自回退后的头重建：带 F
    assert world.sees("G") == ["f.txt", "g.txt", "u.txt"]  # A 的成果已撤下

    assert await world.finish() == "completed"
    assert world.generations() == {1: rerun}


async def test_rolling_back_only_a_keeps_b_but_still_reruns_its_child_d(tmp_path: Path) -> None:
    """情形三变体：同一现场只回滚 A。B 保留重放，B 的孩子 D 却照样重跑。

    规格 §9.2、§9.2.1 边界表。D 的依赖里没有 A，但 D 建区时线头是 I_B，祖先链里有
    I_A：无法证明它没消费过 A 的成果，所以失效。换序只救基线谱系不含目标的写者，
    不沿 DAG 往下传。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("D")
    f_commit = world.line_commit("F")
    b_commit = world.line_commit("B")

    await world.pause()
    receipt = await world.rollback_node("rb-1", "A", root_epoch=1)

    rerun = ["A", "C", "D", "E", "G"]
    assert receipt["kind"] == "rollback_integrated"
    assert (receipt["reset"], receipt["preserved"], receipt["new_root_epoch"]) == (
        rerun,
        ["B", "F"],
        2,
    )
    # 线回退到 H0 后按原集成序重放 F、B：提交都换了
    assert world.line() == ["baseline", "U", "F", "B"]
    assert (world.line_commit("F"), world.line_commit("B")) != (f_commit, b_commit)
    assert world.root_files() == {"b.txt": "b", "f.txt": "f", "u.txt": "u"}
    assert world.generations() == {1: rerun}  # B 保留在第 0 代，它的孩子 D 照样重跑

    await world.resume()
    await world.held("D")
    assert world.sees("D") == ["b.txt", "d.txt", "f.txt", "u.txt"]  # D 重跑时线上已无 A

    assert await world.finish() == "completed"
    assert world.generations() == {1: rerun}


async def test_late_building_inflight_target_is_absorbed_by_the_retraction(tmp_path: Path) -> None:
    """情形四：已合并目标与未合并目标混合，未合并目标的基线含已合并目标的集成提交。

    规格 §9.3 执行链、§17 第 20 项。请求 [A, G]：G 还停在闸门上、没有合并，但建区
    晚，基线含 I_A。回退已经把 G 的工作区连带废弃，链内不再单独对它发废弃动作
    （吸收），请求等效于只回滚 A。吸收的依据是建区基线，不是 DAG 关系：G 与 A
    毫无依赖。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("B")
    h0 = world.line_commit("U")

    await world.pause()
    receipt = await world.rollback_nodes("rb-1", ["A", "G"], root_epoch=1)

    rerun = ["A", "C", "D", "G"]
    assert (receipt["targets"], receipt["merged_from"]) == (["A", "G"], {"G": "集成线回退"})
    assert (receipt["reset"], receipt["preserved"], receipt["new_root_epoch"]) == (
        rerun,
        ["B", "F"],
        2,
    )
    assert receipt["restored"] == {
        "A": {"mode": "retract_line", "to": h0},
        "G": {"mode": "rebuild_on_head", "to": None},
    }
    assert await world.invalidated() == rerun  # 回退亲自废弃了 G；C、D 是连带失效的非目标
    assert world.line() == ["baseline", "U", "F", "B"]
    assert world.root_files() == {"b.txt": "b", "f.txt": "f", "u.txt": "u"}
    assert world.generations() == {1: rerun}  # E 未起步、没有作用域，不在 reset 集里

    await world.resume()
    await world.held("G")
    assert world.sees("G") == ["b.txt", "f.txt", "g.txt", "u.txt"]

    assert await world.finish() == "completed"
    assert world.generations() == {1: rerun}


async def test_early_building_inflight_target_is_abandoned_in_the_chain(tmp_path: Path) -> None:
    """情形五：未合并目标的建区基线早于回退点，由链内的废弃动作单独处理。

    规格 §9.3 执行链、§17 第 20、21 项。B 未合并、基线是 H0，回退波及不到它，但仍要
    废弃重建：与谱系失效集共用同一个新回滚代。D、E 靠 B 的切片进 reset 集。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("F")
    h0 = world.line_commit("U")

    await world.pause()
    receipt = await world.rollback_nodes("rb-1", ["A", "B"], root_epoch=1)

    rerun = ["A", "B", "C", "D", "E", "G"]
    assert (receipt["merged_from"], receipt["preserved"]) == ({}, ["F"])
    assert receipt["reset"] == rerun
    assert receipt["restored"] == {
        "A": {"mode": "retract_line", "to": h0},
        "B": {"mode": "rebuild_on_head", "to": None},
    }
    assert (receipt["new_gen"], receipt["new_root_epoch"]) == (1, 2)
    assert await world.invalidated() == ["A", "C", "G"]  # 回退只废弃 A、C、G；B 由链内废弃
    assert world.line() == ["baseline", "U", "F"]
    assert world.root_files() == {"f.txt": "f", "u.txt": "u"}
    assert await world.scopes() == {
        **{node: ("discarded", 2) for node in "ABCG"},  # 由回退废弃的与由链内废弃的进同一个新代
        "F": ("released", 1),
        "U": ("released", 1),
        "root": ("active", 2),
    }
    assert world.generations() == {1: rerun}

    await world.resume()
    await world.held("A", "B")
    assert world.sees("B") == ["b.txt", "f.txt", "u.txt"]  # 新工作区检出自回退后的头

    assert await world.finish() == "completed"
    assert world.generations() == {1: rerun}
