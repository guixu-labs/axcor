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

"""重载当前工作流定义的 run 平面入口测试：准入门、工厂 payload 与换装 op 通道。

驱动为静默玩具（不派发不收尾，run 停在 running 等控制）；工厂可选
实现 reload_definition（翻译侧 I/O 替身），换装经 op 应答通道回执。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from workflow_controller.core.run_coordinator import RunConfig, RunCoordinator
from workflow_controller.core.runs import RunStore
from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService

from ._run_plane_stubs import StubBus
from .test_run_coordinator import FakeSO


class IdleDriver:
    """静默驱动：不派发不收尾；记录收到的 op 供断言。"""

    def __init__(self) -> None:
        self.ops: list[tuple[str, dict]] = []
        self.fail_ops: set[str] = set()

    @staticmethod
    def decide(world, notifications):
        return []

    @staticmethod
    def on_control(control):
        return []

    @staticmethod
    def projection():
        return {"schema_version": 1}

    @staticmethod
    def snapshot():
        return {"schema_version": 1, "state": {}, "pending_timers": []}

    def handle_op(self, op, args):
        self.ops.append((op, dict(args)))
        if op in self.fail_ops:
            raise ValueError("驱动拒绝换装")
        return {"echo": op}


class ReloadFactory:
    """支持重载的工厂：翻译侧返回合成 payload 并留档调用。"""

    def __init__(self, error: Exception | None = None) -> None:
        self.format = "fake@1"
        self.driver = IdleDriver()
        self.error = error
        self.reload_calls: list[tuple[str, Path]] = []

    def create(self, run, program_path, params):
        return self.driver

    def restore(self, run, snapshot, sessions):
        return self.driver

    def reload_definition(self, run, driver, source):
        if self.error is not None:
            raise self.error
        self.reload_calls.append((run.run_id, Path(source)))
        return {"program": object(), "subgraph_plans": []}


class BareFactory:
    """无重载能力的工厂（仅 create/restore）。"""

    def __init__(self) -> None:
        self.format = "bare@1"
        self.driver = IdleDriver()

    def create(self, run, program_path, params):
        return self.driver

    def restore(self, run, snapshot, sessions):
        return self.driver


class ReloadHarness:
    """run 平面装配（静默驱动 + 可选重载工厂）。"""

    def __init__(self, tmp_path: Path, factory: ReloadFactory | BareFactory) -> None:
        self.store = RunStore(tmp_path / "events.db")
        self.affiliation = SessionRunAffiliationService(self.store)
        self.bus = StubBus()
        self.so = FakeSO(self.affiliation, self.bus, tmp_path)
        self.factory = factory
        self.coord = RunCoordinator(
            orchestrator=self.so,
            run_store=self.store,
            bus=self.bus,
            driver_factories={factory.format: factory},
            affiliation=self.affiliation,
        )
        self.program = tmp_path / "prog.txt"
        self.program.write_text("format: fake\n", encoding="utf-8")

    async def start(self) -> str:
        run = await self.coord.start_run(
            RunConfig(format=self.factory.format, program_ref=str(self.program)),
            self.program,
        )
        return run.run_id


async def test_reload_routes_through_factory_and_driver_op(tmp_path: Path) -> None:
    """暂停态受理全链路：工厂翻译 → 冻结随行 → 换装 op 在 run 任务内执行。"""
    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)
    harness.program.write_text("format: fake v2\n", encoding="utf-8")

    result = await harness.coord.reload_run_definition(run_id)

    assert result == {"echo": "reload_definition"}
    assert harness.factory.reload_calls == [(run_id, harness.program)]
    op, args = harness.factory.driver.ops[-1]
    assert op == "reload_definition"
    frozen = Path(args["yaml_path"])
    # 换装 op 发出前新定义已冻结落盘：快照指向的入口不随崩溃漂移回旧定义
    assert frozen.is_file()
    assert frozen.read_text(encoding="utf-8") == "format: fake v2\n"
    assert args["agents_dir_base"] == str(harness.program.parent)
    program_dir = harness.coord.run_data_root(run_id) / "program"
    # 旧入口零改写、清单推进到新重载目录
    assert (program_dir / harness.program.name).read_text(encoding="utf-8") == "format: fake\n"
    marker = (program_dir / ".workflow-controller-entry").read_text(encoding="utf-8").strip()
    assert marker == f"{frozen.parent.name}/{frozen.name}"
    assert program_dir / marker == frozen
    await harness.coord.stop_run(run_id)


async def test_reload_rejection_orphan_face_converges_on_next_success(tmp_path: Path) -> None:
    """换装被拒：清单不推进、旧入口零改写；残留重载面由下次成功重载清走。"""
    factory = ReloadFactory()
    factory.driver.fail_ops.add("reload_definition")
    harness = ReloadHarness(tmp_path, factory)
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)
    harness.program.write_text("format: fake v2\n", encoding="utf-8")

    with pytest.raises(ValueError, match="驱动拒绝换装"):
        await harness.coord.reload_run_definition(run_id)

    program_dir = harness.coord.run_data_root(run_id) / "program"
    marker_before = (program_dir / ".workflow-controller-entry").read_text(encoding="utf-8")
    assert marker_before.strip() == harness.program.name
    assert (program_dir / harness.program.name).read_text(encoding="utf-8") == "format: fake\n"
    orphan_dirs = [p for p in program_dir.glob("reload-*") if p.is_dir()]
    assert len(orphan_dirs) == 1  # 被拒的新冻结面留存待收敛

    factory.driver.fail_ops.clear()
    result = await harness.coord.reload_run_definition(run_id)

    assert result == {"echo": "reload_definition"}
    assert (program_dir / harness.program.name).read_text(encoding="utf-8") == "format: fake\n"
    marker = (program_dir / ".workflow-controller-entry").read_text(encoding="utf-8").strip()
    live_dirs = [p for p in program_dir.glob("reload-*") if p.is_dir()]
    assert live_dirs == [program_dir / marker.split("/", 1)[0]]
    assert (program_dir / marker).read_text(encoding="utf-8") == "format: fake v2\n"
    await harness.coord.stop_run(run_id)


async def test_reload_rejected_while_running(tmp_path: Path) -> None:
    """运行中（非暂停）重载被拒绝，工厂不被触达。"""
    factory = ReloadFactory()
    harness = ReloadHarness(tmp_path, factory)
    run_id = await harness.start()

    with pytest.raises(ValueError, match="仅暂停态受理"):
        await harness.coord.reload_run_definition(run_id)

    assert factory.reload_calls == []
    await harness.coord.stop_run(run_id)


async def test_reload_rejected_after_terminal(tmp_path: Path) -> None:
    """终态 run 重载被拒绝（恢复前置不满足）。"""
    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.stop_run(run_id)

    with pytest.raises(ValueError, match="已终态"):
        await harness.coord.reload_run_definition(run_id)


async def test_reload_rejected_for_container_run(tmp_path: Path) -> None:
    """非 workflow 形态（纯容器）不支持重载。"""
    harness = ReloadHarness(tmp_path, ReloadFactory())
    run = await harness.coord.create_run("box")

    with pytest.raises(ValueError, match="不支持重载定义"):
        await harness.coord.reload_run_definition(run.run_id)


async def test_reload_rejected_for_factory_without_capability(tmp_path: Path) -> None:
    """驱动工厂未实现重载能力时明确拒绝。"""
    harness = ReloadHarness(tmp_path, BareFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)

    with pytest.raises(ValueError, match="不支持重载定义"):
        await harness.coord.reload_run_definition(run_id)

    await harness.coord.stop_run(run_id)


async def test_reload_rejected_for_missing_source(tmp_path: Path) -> None:
    """源文件不存在明确拒绝（可读错误带路径）。"""
    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)

    missing = tmp_path / "nope.yaml"
    with pytest.raises(ValueError, match=f"源文件不存在.*{missing.name}"):
        await harness.coord.reload_run_definition(run_id, missing)

    await harness.coord.stop_run(run_id)


async def test_reload_wraps_translation_failure(tmp_path: Path) -> None:
    """翻译失败包装为可读错误；run 保持暂停态。"""
    harness = ReloadHarness(tmp_path, ReloadFactory(error=RuntimeError("yaml 坏了")))
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)

    with pytest.raises(ValueError, match=r"工作流定义重读失败.*yaml 坏了"):
        await harness.coord.reload_run_definition(run_id)

    assert (await harness.store.get(run_id)).status == "paused"
    await harness.coord.stop_run(run_id)


async def test_reload_api_translates_missing_runtime_to_state_error(tmp_path: Path) -> None:
    """run 记录仍是暂停态但无可用运行时（关停后）：API 层翻译为状态错误而非裸 RuntimeError。"""
    from workflow_controller.api.run_api import RunAPI, RunApiInvalidStateError

    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)
    await harness.coord.shutdown()

    api = RunAPI(harness.coord)
    with pytest.raises(RunApiInvalidStateError):
        await api.reload_run_definition(run_id)


async def test_reload_api_rejects_invalid_rollback_operation_id(tmp_path: Path) -> None:
    """非 HTTP 调用方传非字符串回执 ID：在翻译/冻结等任何 I/O 前拒绝，不留冻结候选目录。"""
    from workflow_controller.api.run_api import RunAPI

    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)

    api = RunAPI(harness.coord)
    for invalid in ("", "  ", 123):
        with pytest.raises(ValueError, match="rollback_operation_id 需为非空字符串"):
            await api.reload_run_definition(run_id, rollback_operation_id=invalid)

    assert harness.factory.reload_calls == []
    program_dir = harness.coord.run_data_root(run_id) / "program"
    assert list(program_dir.glob("reload-*")) == []
    await harness.coord.stop_run(run_id)


async def test_reload_api_strips_rollback_operation_id_whitespace(tmp_path: Path) -> None:
    """SDK 传入带首尾空白的回执 ID：API 层归一后再转发，与 HTTP 路由口径一致。"""
    from workflow_controller.api.run_api import RunAPI

    harness = ReloadHarness(tmp_path, ReloadFactory())
    run_id = await harness.start()
    await harness.coord.pause_run(run_id)

    api = RunAPI(harness.coord)
    await api.reload_run_definition(run_id, rollback_operation_id="  rb-1  ")

    op, args = harness.factory.driver.ops[-1]
    assert op == "reload_definition"
    assert args["rollback_operation_id"] == "rb-1"
    await harness.coord.stop_run(run_id)
