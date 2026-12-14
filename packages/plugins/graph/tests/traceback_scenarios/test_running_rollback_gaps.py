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

"""运行态回滚：不暂停，直接请求回滚。

覆盖原先标注的运行态缺口①—③：链不等无关事件推进、被替换的 bash 进程被结束、
未列入请求的同基线活动写者照常集成。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .harness import TracebackWorld, UnifiedTimeline

if TYPE_CHECKING:
    from pathlib import Path


async def test_running_rollback_chain_advances_without_unrelated_events(tmp_path: Path) -> None:
    """run 在跑、没有任何事件在流动时请求回滚，链立即推进到完成。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("U")
    await timeline.release("F")

    await world.request_rollback("rb-1", ["A", "B"])  # 不暂停

    receipt = await world.observe_rollback("rb-1", for_s=5.0)  # 只观察 5 秒，到限不判失败
    assert receipt["phase"] == "succeeded"
    assert receipt["rebuild"] == "ready"


async def test_running_rollback_stops_the_processes_it_replaces(tmp_path: Path) -> None:
    """回滚替换节点后，旧一轮的 bash 进程被结束，只剩新一轮进程在闸门。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("U")
    await timeline.release("F")

    await world.rollback_nodes("rb-1", ["A", "B"])
    await world.held("A", "B")  # 新一轮进程停在闸门
    assert world.orphans() == {}


async def test_inflight_writer_left_out_of_the_request_still_integrates(tmp_path: Path) -> None:
    """回滚已合并的 A 时，同基线、仍在运行的节点 B 没带进请求，B 完成后照常集成。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("F")

    await world.rollback_node("rb-1", "A", root_epoch=1)  # 只带 A
    world.release("B")  # B 随后完成：集成照常受理

    assert await world.finish() == "completed"
    assert world.generations() == {1: ["A", "C", "G"]}  # B 留在第 0 代
