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

"""四种情形之外的三个变体：没带进请求的运行中节点、验收失败回滚、未合并后代目标的归并。

前两个仍在统一世界上跑（第二个加一处覆盖），第三个凑不出统一世界的现场，
用独立世界 worlds/unmerged-descendant.yaml。各情形的图见 README.md。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .harness import TracebackWorld, UnifiedTimeline

if TYPE_CHECKING:
    from pathlib import Path

# 验收失败回滚的世界：只改 C 的验收，其余与统一世界相同。C 的验收读控制目录里的
# 故障标记；重试为零，验收失败即回滚到 A
_FAULTY_C = {
    "C": {
        "acceptance": {
            "enabled": True,
            "type": "script",
            "script": "test ! -e {{CTRL}}/C.fail",
            "max_retries": 0,
            "on_exhaust": "rollback",
            "rollback_to": "A",
        }
    }
}


async def test_inflight_sibling_left_out_of_the_request_keeps_its_generation(
    tmp_path: Path,
) -> None:
    """回滚已合并的 A 时，同基线、仍在运行的节点 B 不在请求里：B 全程留在第 0 代。

    B 不在回退的失效范围里（基线是 H0，不含 I_A）：作用域一行没动。resume 后 B
    换了新进程、新工作区从头重跑，这是暂停自身的语义，不是回滚造成的。不暂停的
    运行路径是已知缺口③，见 test_running_rollback_gaps.py。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("F")
    b_scope_before = await world.scope_rows("B")

    await world.pause()
    receipt = await world.rollback_node("rb-1", "A", root_epoch=1)

    assert (receipt["reset"], receipt["preserved"]) == (["A", "C", "G"], ["F"])
    assert await world.scopes() == {
        "A": ("discarded", 2),
        "B": ("active", 1),  # 没被请求，也没被回退波及
        "C": ("discarded", 2),
        "F": ("released", 1),
        "G": ("discarded", 2),
        "U": ("released", 1),
        "root": ("active", 2),
    }
    assert await world.scope_rows("B") == b_scope_before  # 一行没动：基线仍属旧根代次
    assert world.generations() == {1: ["A", "C", "G"]}  # D、E 未起步，不在 reset 集

    await world.resume()
    await world.held("B")
    assert world.sees("B") == ["b.txt", "f.txt", "u.txt"]  # 自回退后的头重建：带 F

    assert await world.finish() == "completed"
    assert world.generations() == {1: ["A", "C", "G"]}  # B 第 0 代通过


async def test_acceptance_failure_rollback_reruns_upstream_without_retracting_files(
    tmp_path: Path,
) -> None:
    """验收失败回滚：C 验收失败后自动回滚到 A，不撤文件。

    规格 §9 表下说明、§17 第 17 项。它按未合并语义处理：集成线不动，A 的既有成果
    留在线上；没有操作记录、不经过 rollback op，由 node_rollback 事件取证。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml", patch=_FAULTY_C)
    timeline = UnifiedTimeline(world)
    await timeline.play_to("F")
    line_before = world.line_commits()

    world.mark("C.fail")
    world.release("C")
    await world.held("A")  # 自动回滚与失败落账发生在同一轮：要等的是 A 换新进程停在闸门

    rollbacks = await world.events("node_rollback")
    assert [(event["data"]["node_id"], event["data"]["rollback_to"]) for event in rollbacks] == [
        ("C", "A")
    ]
    assert world.operations() == {}  # 不走 op 通道
    assert world.line_commits() == line_before  # 自动回滚不动集成线，根代次也就不变
    assert world.root_files() == {"a.txt": "a", "f.txt": "f", "u.txt": "u"}  # 不撤文件
    assert world.generations() == {1: ["A", "C", "E"]}  # A 立即重排、从头重跑

    world.mark("C.fail", present=False)
    await timeline.release("A")
    assert world.line_commits() == line_before  # A 重跑的产出与线上一致：空集成，线不变
    await world.held("C")
    assert world.sees("C") == ["a.txt", "c.txt", "f.txt", "u.txt"]

    assert await world.finish() == "completed"
    assert world.generations() == {1: ["A", "C", "E"]}


async def test_unmerged_descendant_target_merges_into_its_ancestor(tmp_path: Path) -> None:
    """情形二：leaf 是 mid 的未合并后代，rollback_nodes([mid, leaf]) 等价于只回滚 mid。

    规格 §9.3 受理面第 4 点、§17 第 19 项。统一世界里 C 要等 A 通过才能起步，凑不出
    「祖先与后代都未合并」的现场，所以用独立世界：mid 验收默认失败，leaf 用
    run_on_failure 在 mid 失败后起步。leaf 归并入 mid，两次执行只有归并记录不同。
    """
    (tmp_path / "with-descendant").mkdir()
    (tmp_path / "ancestor-only").mkdir()
    both, both_outcome = await _roll_back_mid(tmp_path / "with-descendant", ["mid", "leaf"])
    ancestor_only, anchor_outcome = await _roll_back_mid(tmp_path / "ancestor-only", ["mid"])

    assert (both["targets"], both["merged_from"]) == (["mid"], {"leaf": "mid"})
    assert ancestor_only["merged_from"] == {}
    for receipt in (both, ancestor_only):
        assert (receipt["reset"], receipt["new_gen"], receipt["new_root_epoch"]) == (
            ["leaf", "mid"],
            1,
            0,
        )
    assert both_outcome == anchor_outcome  # 归并只改记录，不改执行
    assert both_outcome == (
        {1: ["leaf", "mid"]},  # 暂停态
        {1: ["leaf", "mid"]},  # 终态：seed 留在第 0 代
        {"leaf.txt": "leaf", "mid.txt": "mid", "seed.txt": "seed"},
        ["baseline", "seed", "mid", "leaf"],
    )


async def _roll_back_mid(tmp_path: Path, targets: list[str]) -> tuple[dict[str, Any], tuple]:
    """情形二的现场（seed 通过、mid 验收失败、leaf 停在闸门）上回滚 targets，再让全图通过。

    返回回执与执行记录：暂停态与终态各节点跑在第几代、根检出、集成线。
    """
    world = await TracebackWorld.start(tmp_path, "unmerged-descendant.yaml")
    await world.passed("seed")
    await world.held("mid")
    world.release("mid")
    await world.failed("mid")
    await world.held("leaf")  # mid 失败后 leaf 仍起步（run_on_failure）

    await world.pause()
    receipt = await world.rollback_nodes("rb-1", targets)
    paused = world.generations()
    await world.resume()

    await world.held("mid")
    world.mark("mid.pass")  # mid 的新一轮可以通过验收了
    world.release("mid")
    await world.passed("mid")
    await world.held("leaf")
    world.release("leaf")
    assert await world.finish() == "completed"
    return receipt, (paused, world.generations(), world.root_files(), world.line())
