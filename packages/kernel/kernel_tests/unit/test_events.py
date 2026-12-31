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

"""独立事件总线的发布和订阅行为。"""

from __future__ import annotations

import asyncio
import gc
import sys
from copy import copy
from functools import partial
from importlib.machinery import ModuleSpec
from inspect import markcoroutinefunction
from types import ModuleType
from weakref import ref

import pytest
from pydantic import BaseModel, Field

from workflow_controller.events import Event, EventBus, EventName


class Report(EventName):
    """报告协议只声明本地名称。"""

    START = "start"
    READY = "ready"


class Other(EventName):
    """同包的另一份协议，有一个名字与报告重复。"""

    NEW = "new"
    IMPOSTOR = "ready"


class ReportData(BaseModel, extra="forbid"):
    """报告的输入字段。"""

    version: int
    labels: list[str] = Field(default_factory=list)


def register(bus: EventBus):
    """登记两个共用输入格式的名称。"""
    return bus.register_many(Report, schemas=dict.fromkeys(Report, ReportData))


def protocol(monkeypatch, module_name, *, package=False):
    """在指定模块中定义同名枚举，模拟不同事件协议包。"""
    module = ModuleType(module_name)
    module.__spec__ = ModuleSpec(module_name, loader=None, is_package=package)
    monkeypatch.setitem(sys.modules, module_name, module)
    return EventName("Notifications", {"READY": "ready"}, module=module_name)


async def test_publisher_is_ready_and_payload_is_isolated() -> None:
    """注册后直接发布，订阅者和调用者各自修改嵌套数据。"""
    seen = []

    async def consume(event: Event):
        """修改读取结果不能污染事件快照。"""
        event.payload["labels"].append("consumer")
        seen.append((event.event_type, event.namespace, event.payload))

    async with EventBus() as bus:
        writer = register(bus)
        bus.subscribe({Report.READY: consume})
        data = {"version": 1, "labels": ["first"]}
        sent = await writer.publish(Report.READY, payload=data)
        data["labels"].append("producer")

    assert seen == [(Report.READY, __spec__.parent, {"version": 1, "labels": ["first"]})]
    assert sent.payload == seen[0][2]


async def test_schema_defaults_are_not_added_to_payload() -> None:
    """模型为 labels 提供默认值，发布者和订阅者仍只看到原始字段。"""
    seen = []

    async def record(event):
        """记录消费端实际收到的字段。"""
        seen.append(event.payload)

    async with EventBus() as bus:
        writer = register(bus)
        bus.subscribe({Report.READY: record})
        sent = await writer.publish(Report.READY, {"version": 1})
    assert sent.payload == {"version": 1}
    assert seen == [{"version": 1}]


async def test_package_names_route_identical_local_names_separately(monkeypatch) -> None:
    """普通模块使用所属包全名，包自身声明的枚举仍使用完整包名。"""
    combined = []
    graph = protocol(monkeypatch, "acme.graph.events")
    sibling = protocol(monkeypatch, "acme.graph.lifecycle")
    build = protocol(monkeypatch, "acme.build", package=True)
    seen = []

    async def collect(event):
        """一次订阅接收同一枚举的所有业务来源。"""
        seen.append((event.namespace, event.payload["version"]))

    async def on_graph(event):
        """检查同一条队列内的图事件。"""
        combined.append(("graph", event.namespace))

    async def on_build(event):
        """检查同一条队列内的构建事件。"""
        combined.append(("build", event.namespace))

    async with EventBus() as bus:
        graphs = bus.register_many(graph, schemas={graph.READY: ReportData})
        with pytest.raises(ValueError):
            bus.register_many(sibling, schemas={sibling.READY: ReportData})
        builds = bus.register_many(build, schemas={build.READY: ReportData})
        bus.subscribe({graph.READY: collect})
        bus.subscribe({graph.READY: on_graph, build.READY: on_build})
        await graphs.publish(graph.READY, {"version": 1})
        other = await builds.publish(build.READY, {"version": 2})
        assert other.namespace == "acme.build"
        await graphs.publish(graph.READY, {"version": 3})
        with pytest.raises(PermissionError):
            await graphs.publish(build.READY, {"version": 4})
    assert seen == [("acme.graph", 1), ("acme.graph", 3)]
    assert combined == [("graph", "acme.graph"), ("build", "acme.build"), ("graph", "acme.graph")]


async def test_only_bootstrap_can_claim_kernel_and_plugins_can_subscribe(monkeypatch) -> None:
    """插件不能注册内核名称或借同名事件取得内核发布权。"""

    class KernelEvent(EventName):
        """宿主提供的内核定义。"""

        READY = "ready"

    bus, kernel = EventBus.with_kernel_events(KernelEvent, schemas={KernelEvent.READY: ReportData})
    seen = []

    async def observe(event):
        """只关心内核事件。"""
        seen.append((event.namespace, event.event_type))

    async with bus:
        writer = register(bus)
        bus.subscribe({KernelEvent.READY: observe})
        with pytest.raises(ValueError):
            bus.register_many(KernelEvent, schemas={KernelEvent.READY: ReportData})
        for module in ("kernel.events", "kernel.tools.events"):
            fake = protocol(monkeypatch, module)
            with pytest.raises(ValueError):
                bus.register_many(fake, schemas={fake.READY: ReportData})
        with pytest.raises(PermissionError):
            await writer.publish(KernelEvent.READY, {"version": 1})
        await writer.publish(Report.READY, {"version": 2})
        await kernel.publish(KernelEvent.READY, {"version": 3})
    assert seen == [("kernel", KernelEvent.READY)]


def test_registration_is_atomic_and_cannot_replace_existing_definitions() -> None:
    """后一个名称冲突时，前一个名称仍可单独注册。"""
    bus = EventBus()
    register(bus)
    with pytest.raises(ValueError):
        bus.register_many(Other, schemas=dict.fromkeys(Other, ReportData))
    bus.register_many([Other.NEW], schemas={Other.NEW: ReportData})


@pytest.mark.parametrize("nested", [Report.READY, Other.IMPOSTOR])
def test_reentrant_registration_rejects_the_entire_conflicting_batch(nested) -> None:
    """遍历期间先登记的同一成员或同包同名事件不能被外层批次覆盖。"""
    bus = EventBus()

    def names():
        """在外层已产出 READY 后占用它的名称。"""
        yield Report.READY
        bus.register_many([nested], schemas={nested: ReportData})
        yield Report.START

    with pytest.raises(ValueError, match="duplicate event"):
        bus.register_many(names(), schemas=dict.fromkeys(Report, ReportData))
    bus.register_many([Report.START], schemas={Report.START: ReportData})


def test_close_during_registration_cannot_issue_a_publisher() -> None:
    """遍历注册项时关停总线，未提交的批次不能取得发布权。"""
    bus = EventBus()

    def names():
        """在批次提交前关闭总线。"""
        yield Report.READY
        asyncio.run(bus.close())

    with pytest.raises(RuntimeError, match="closed"):
        bus.register_many(names(), schemas={Report.READY: ReportData})


def test_reject_invalid_declarations_before_registration() -> None:
    """拒绝空定义、同值别名、显式前缀和缺失或无效的数据模型。"""

    class Alias(EventName):
        """同一值对应两个名字。"""

        START = "start"
        OPEN = "start"

    class Prefixed(EventName):
        """不能通过事件名指定命名空间。"""

        SPOOF = "kernel:ready"

    unknown = EventName("Unknown", {"READY": "ready"}, module="missing_plugin.events")
    bus = EventBus()
    for names, schemas in (
        (unknown, {unknown.READY: ReportData}),
        ([], {}),
        (Alias, {Alias.START: ReportData}),
        (Prefixed, {Prefixed.SPOOF: ReportData}),
        (Report, {Report.START: ReportData}),
        (Report, dict.fromkeys(Report, dict)),
        (["ready"], {}),
    ):
        with pytest.raises(ValueError):
            bus.register_many(names, schemas=schemas)
    register(bus)


async def test_revoking_a_publisher_does_not_disable_other_publishers() -> None:
    """发布权只属于注册时返回的原始句柄，撤销不影响其他批次。"""
    async with EventBus() as bus:
        writer = register(bus)
        other = bus.register_many([Other.NEW], schemas={Other.NEW: ReportData})
        for pub, name in (
            (copy(writer), Report.READY),
            (writer, Other.IMPOSTOR),
            (writer, "ready"),
            (writer, Other.NEW),
        ):
            with pytest.raises(PermissionError):
                await pub.publish(name, {"version": 1})
        writer.revoke()
        with pytest.raises(PermissionError):
            await writer.publish(Report.READY, {"version": 2})
        assert (await other.publish(Other.NEW, {"version": 3})).event_type is Other.NEW


async def test_data_validation_precedes_delivery() -> None:
    """字段错误和有损 JSON 转换都不能产生通知。"""

    class Flexible(BaseModel):
        """允许任意内容的事件。"""

        content: object

    seen = []

    async def record(event):
        """记录任何意外投递。"""
        seen.append(event)

    async with EventBus() as bus:
        report = register(bus)
        other = bus.register_many([Other.NEW], schemas={Other.NEW: Flexible})
        bus.subscribe({Report.READY: record, Other.NEW: record})
        for data in ({}, {"version": "1"}, {"version": True}):
            with pytest.raises(ValueError):
                await report.publish(Report.READY, data)
        for value in ((1, 2), {1: 2}, float("nan"), object()):
            with pytest.raises(ValueError):
                await other.publish(Other.NEW, {"content": value})
    assert not seen


async def test_invalid_subscriptions_are_rejected_and_closed_bus_stays_closed() -> None:
    """无效定义不能创建消费任务，关停后不再接纳新工作。"""

    async def receive(event):
        """仅供注册检查。"""
        raise AssertionError

    async with EventBus() as bus:
        writer = register(bus)
        for handlers in ({}, {Other.IMPOSTOR: receive}, {Report.READY: None}):
            with pytest.raises(ValueError):
                bus.subscribe(handlers)
    await bus.close()
    with pytest.raises(RuntimeError):
        await writer.publish(Report.READY, {"version": 2})
    with pytest.raises(RuntimeError):
        bus.subscribe({Report.READY: receive})
    with pytest.raises(RuntimeError):
        register(bus)


async def test_sync_handler_rejects_whole_subscription_before_delivery() -> None:
    """订阅时直接拒绝同步回调，不能试调用或留下同批的有效回调。"""
    seen = []

    async def receive(event):
        """检查被拒订阅是否发生了部分投递。"""
        seen.append(event)

    def sync_handler(event):
        """记录任何误调用。"""
        seen.append(event)

    async with EventBus() as bus:
        writer = register(bus)
        for handler in (sync_handler, partial(sync_handler), seen.append):
            with pytest.raises(ValueError, match="ready"):
                bus.subscribe({Report.START: receive, Report.READY: handler})
        await writer.publish(Report.START, {"version": 1})
    assert not seen


async def test_async_callable_instances_partials_and_marked_wrappers() -> None:
    """支持异步可调用对象、偏函数和显式标记的协程包装函数。"""
    seen = []

    class Receiver:
        """记录传入回调的事件及预绑定参数。"""

        async def __call__(self, event, *, source="instance"):
            """记录回调来源。"""
            seen.append((source, event.payload["version"]))

    receiver = Receiver()

    @markcoroutinefunction
    def forward(event):
        """返回协程，由消费者等待执行。"""
        return receiver(event, source="wrapper")

    async with EventBus() as bus:
        writer = register(bus)
        for handler in (
            receiver,
            partial(receiver, source="partial"),
            partial(receiver.__call__, source="method"),
            forward,
        ):
            bus.subscribe({Report.READY: handler})
        assert not seen
        await writer.publish(Report.READY, {"version": 1})
    assert sorted(seen) == [("instance", 1), ("method", 1), ("partial", 1), ("wrapper", 1)]


def test_reject_value_equality_before_it_can_merge_handler_keys() -> None:
    """混入 str 会让不同包的同名事件在订阅字典中互相覆盖。"""

    class TextName(str, EventName):
        """与同值字符串比较相等。"""

        READY = "ready"

    with pytest.raises(ValueError):
        EventBus().register_many(TextName, schemas={TextName.READY: ReportData})


async def test_independent_subscription_groups_keep_their_own_order() -> None:
    """一组等待时另一组已能收到同一批事件，跨名称顺序仍保留。"""
    entered, release, received = asyncio.Event(), asyncio.Event(), asyncio.Event()
    slow, fast = [], []

    async def blocked(event):
        """停在第一条消息上。"""
        entered.set()
        await release.wait()
        slow.append(event.event_type)

    async def other(event):
        """第二组可独立运行。"""
        fast.append(event.event_type)
        if event.event_type is Report.READY:
            received.set()

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        bus.subscribe(dict.fromkeys(Report, blocked))
        bus.subscribe(dict.fromkeys(Report, other))
        try:
            await writer.publish(Report.START, {"version": 1})
            await entered.wait()
            await writer.publish(Report.READY, {"version": 2})
            await received.wait()
            assert not slow
        finally:
            release.set()
    assert slow == fast == [Report.START, Report.READY]


async def test_slow_subscriber_drains_all_events_in_order() -> None:
    """消费者阻塞时，积压超过 256 条和 1 MiB 的数据仍按序处理。"""
    started, release = asyncio.Event(), asyncio.Event()
    seen = []

    async def slow(event):
        """第一条阻塞，后续消息等待同一消费者。"""
        started.set()
        await release.wait()
        seen.append(event.payload["version"])

    async with asyncio.timeout(5), EventBus() as bus:
        writer = register(bus)
        bus.subscribe({Report.READY: slow})
        try:
            await writer.publish(Report.READY, {"version": 0})
            await started.wait()
            for version in range(1, 301):
                await writer.publish(Report.READY, {"version": version})
            await writer.publish(Report.READY, {"version": 301, "labels": ["x" * (1024 * 1024)]})
        finally:
            release.set()
    assert seen == list(range(302))


async def test_callback_failure_logs_and_continues_with_pending_and_new_events(caplog) -> None:
    """记录异常类型，既不丢积压和新事件，也不把异常中的业务内容写入日志。"""
    started, release, caught_up = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen, audit = [], []

    async def flaky(event):
        """等第二条入队后，让第一条失败。"""
        version = event.payload["version"]
        seen.append(version)
        if version == 1:
            started.set()
            await release.wait()
            raise ValueError(event.payload["labels"][0])
        caught_up.set()

    async def independent(event):
        """其他订阅仍收到全部事件。"""
        audit.append(event.payload["version"])

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        bus.subscribe({Report.READY: flaky})
        bus.subscribe({Report.READY: independent})
        await writer.publish(Report.READY, {"version": 1, "labels": ["private-content"]})
        await started.wait()
        await writer.publish(Report.READY, {"version": 2})
        release.set()
        await caught_up.wait()
        await writer.publish(Report.READY, {"version": 3})

    assert seen == audit == [1, 2, 3]
    assert any("ValueError" in r.message and "ready" in r.message for r in caplog.records)
    assert "private-content" not in caplog.text


async def test_cancelled_dependency_does_not_end_subscription(caplog) -> None:
    """回调等待的操作取消后，积压和新发布的通知仍会送达。"""
    dependency = asyncio.get_running_loop().create_future()
    caught_up = asyncio.Event()
    seen = []

    async def consume(event):
        """只有首条通知依赖被取消的操作。"""
        version = event.payload["version"]
        if version == 1:
            await dependency
        seen.append(version)
        caught_up.set()

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        bus.subscribe({Report.READY: consume})
        await writer.publish(Report.READY, {"version": 1})
        await writer.publish(Report.READY, {"version": 2})
        dependency.cancel()
        await caught_up.wait()
        await writer.publish(Report.READY, {"version": 3})
    assert seen == [2, 3]
    assert "CancelledError" in caplog.text


async def test_close_from_callback_is_idempotent_and_removes_the_subscription() -> None:
    """订阅者可在处理过程中退出，不等待自身或接收后续事件。"""
    seen = []
    detached = asyncio.Event()

    async def consume(event):
        """第一条后自行注销。"""
        seen.append(event.payload["version"])
        await sub.close()
        detached.set()

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        sub = bus.subscribe({Report.READY: consume})
        await writer.publish(Report.READY, {"version": 1})
        await detached.wait()
        await writer.publish(Report.READY, {"version": 2})
        await sub.close()
    assert seen == [1]


async def test_close_timeout_cancels_a_blocked_callback() -> None:
    """关闭期限到了应释放未完成的等待，重复关闭可正常返回。"""
    entered, cancelled = asyncio.Event(), asyncio.Event()

    async def hang(event):
        """观察实际取消。"""
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    async with asyncio.timeout(3):
        bus = EventBus()
        writer = register(bus)
        sub = bus.subscribe({Report.START: hang})
        await writer.publish(Report.START, {"version": 1})
        await entered.wait()
        await bus.close(timeout=0)
        assert cancelled.is_set()
        await sub.close()


async def test_closed_subscription_releases_backlog_after_timeout() -> None:
    """保留订阅句柄时，超时取消的消费任务也应释放积压队列。"""
    entered = asyncio.Event()

    async def hang(event):
        """阻塞首条回调，使下一条留在队列中。"""
        entered.set()
        await asyncio.Event().wait()

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        sub = bus.subscribe({Report.READY: hang})
        queue_ref = ref(sub._consumer._queue)
        await writer.publish(Report.READY, {"version": 1})
        await entered.wait()
        await writer.publish(Report.READY, {"version": 2})
        await sub.close(timeout=0)
    gc.collect()
    assert queue_ref() is None
    await sub.close()


async def test_expired_drain_does_not_run_more_callbacks_if_cancellation_is_caught() -> None:
    """回调捕获取消时也不能在关闭期限过后开始下一条。"""
    started = asyncio.Event()
    versions = []

    async def consume(event):
        """模拟收到取消后正常返回的回调。"""
        versions.append(event.payload["version"])
        if len(versions) == 1:
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return

    async with asyncio.timeout(3), EventBus() as bus:
        writer = register(bus)
        sub = bus.subscribe({Report.READY: consume})
        await writer.publish(Report.READY, {"version": 1})
        await started.wait()
        await writer.publish(Report.READY, {"version": 2})
        await sub.close(timeout=0)
    assert versions == [1]


async def test_a_callback_ignoring_cancel_cannot_hold_shutdown_forever() -> None:
    """超时处理不能再次无限等待不响应取消的任务。"""
    entered, release = asyncio.Event(), asyncio.Event()

    async def uncooperative(event):
        """只在测试结束时退出。"""
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()

    async with EventBus() as bus:
        writer = register(bus)
        sub = bus.subscribe({Report.START: uncooperative})
        await writer.publish(Report.START, {"version": 1})
        await entered.wait()
        try:
            async with asyncio.timeout(1):
                with pytest.raises(TimeoutError):
                    await sub.close(timeout=0)
        finally:
            release.set()
