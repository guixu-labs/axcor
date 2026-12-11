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

"""运行态回滚的已知缺口：不暂停，直接请求回滚。

每条缺口一个用例，只断言那条缺口对应的期望行为，免得修好一处让另一处的 xfail
变成意外通过。缺口修好后用例转绿，strict 会提醒去掉标记。

标记收窄为 raises=AssertionError：harness 的等待超时、现场自检失败照常报红，
只有「期望的行为没达到」才记 xfail。要看缺口现场，加 --runxfail 跑：用例失败时
会打印世界报告。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from .harness import TracebackWorld, UnifiedTimeline

if TYPE_CHECKING:
    from pathlib import Path

_GAP_1 = "缺口①：运行态受理回滚后链不推进，要等无关事件到来才走完"
_GAP_2 = "缺口②：运行态回滚不停止被替换节点的 bash 进程"
_GAP_3 = "缺口③：运行中的写者没带进请求时，集成被旧根代次挡下"


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_GAP_1)
async def test_running_rollback_chain_advances_without_unrelated_events(tmp_path: Path) -> None:
    """缺口①：run 在跑、没有任何事件在流动时请求回滚，链应立即推进到完成。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("U")
    await timeline.release("F")

    await world.request_rollback("rb-1", ["A", "B"])  # 不暂停

    receipt = await world.observe_rollback("rb-1", for_s=5.0)  # 只观察 5 秒，到限不判失败
    assert receipt["phase"] == "succeeded"
    assert receipt["rebuild"] == "ready"


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_GAP_2)
async def test_running_rollback_stops_the_processes_it_replaces(tmp_path: Path) -> None:
    """缺口②：回滚替换节点后，旧一轮的 bash 进程应被结束，只剩新一轮进程在闸门。"""
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    world.mark("heartbeat")  # 缺口①：先开心跳让链推进，才轮得到缺口②暴露
    timeline = UnifiedTimeline(world)
    await timeline.play_to("U")
    await timeline.release("F")

    await world.rollback_nodes("rb-1", ["A", "B"])
    await world.held("A", "B")  # 新一轮进程停在闸门
    assert world.orphans() == {}  # 第一轮的进程仍活着，工作目录指向已废弃的工作区


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_GAP_3)
async def test_inflight_writer_left_out_of_the_request_still_integrates(tmp_path: Path) -> None:
    """缺口③：回滚已合并的 A 时，同基线、仍在运行的节点 B 没带进请求，B 完成后应照常集成。

    期望只断言到「B 最终通过、整图完成」：B 是被回退纳入失效集重跑，还是保持原
    代次重跑，取决于设计上的取舍，定了之后再收紧。
    """
    world = await TracebackWorld.start(tmp_path, "unified-world.yaml")
    world.mark("heartbeat")
    timeline = UnifiedTimeline(world)
    await timeline.play_to("F")

    await world.rollback_node("rb-1", "A", root_epoch=1)  # 只带 A
    world.release("B")  # B 随后完成：集成应照常受理

    assert await world.finish() == "completed"
    assert world.generations() == {1: ["A", "C", "G"]}  # B 留在第 0 代
