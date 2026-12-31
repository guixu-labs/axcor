# 独立事件总线

`workflow_controller.events` 在单个 asyncio 事件循环内分发已经发生的事实。每条事件提供三个字段。

| 字段 | 含义 | 来源 |
| --- | --- | --- |
| `event_type` | 事件枚举成员，例如 `Report.READY` | 定义方声明，发布者选择 |
| `namespace` | 定义枚举的完整 Python 包名，内核固定为 `kernel` | 登记时由总线确定 |
| `payload` | 业务数据，例如报告编号和版本 | 发布者提供，按该事件的数据模型校验 |

同一条总线中，订阅某个枚举成员即可接收所有来源发布的该事件。需要区分任务、运行实例或节点时，由事件定义方把相关信息放入 payload，订阅者自行筛选。持久化策略以后由总线内部处理。本版只在内存中通知，重启时重新注册和订阅，不回放历史。现有 [业务事件系统](../event-system.md) 继续使用原有模块。

## 发布和订阅

生成器声明报告事件，索引服务订阅报告更新。两者引用同一份公开枚举。新建总线后先登记定义，再安装订阅，最后启动生产者。以下示例可以直接运行。

```python
import asyncio

from pydantic import BaseModel

from workflow_controller.events import Event, EventBus, EventName


class Report(EventName):
    READY = "ready"


class ReportReady(BaseModel, extra="forbid"):
    report_id: str
    version: int


async def main():
    indexed = []

    async def update_index(event: Event):
        payload = event.payload
        indexed.append((payload["report_id"], payload["version"]))

    async with EventBus() as bus:
        reports = bus.register_many(Report, schemas={Report.READY: ReportReady})
        bus.subscribe({Report.READY: update_index})
        for version in (1, 2):
            await reports.publish(Report.READY, {"report_id": "r7", "version": version})

    assert indexed == [("r7", 1), ("r7", 2)]


asyncio.run(main())
```

## 命名和发布权限

- `EventName` 的值只写本地名称，例如 `node_finished`。声明在 `acme.graph.events` 模块中的枚举使用包名 `acme.graph`。在包的 `__init__.py` 中定义时使用该包的全名。独立脚本和顶层模块没有所属包，使用模块名。重新导出枚举不改变其归属，移动定义到别的包会改变命名空间。
- 一批定义先整体检查，再一次登记。不同包可以使用相同的本地名称。同一个包内重复名称、别名、无效名称或缺失数据模型都会导致整批失败。如果遍历期间总线关闭，或另一次注册占用了本批的名称或成员，本批也会整体失败。订阅和发布必须使用已登记的原枚举成员。协议可以放在独立的共享包中，消费者无需导入插件实现。
- 直接继承 `EventName`，保留枚举成员的身份比较。混入 `str` 会使不同包的同值成员在构造回调字典时合并，因此注册时拒绝这类定义。
- 宿主可以用 `EventBus.with_kernel_events(KernelEvent, schemas=...)` 在创建时一次性登记内核枚举，拿到总线和内核专用 Publisher。普通注册没有命名空间参数，不能占用 `kernel` 或获取已有的内核发布权。内核的发布句柄由宿主保管。这里约束可信的同进程代码，不提供 Python 安全沙箱。
- `register_many` 返回的 Publisher 只能发布本批次登记的类型。`revoke()` 撤销这个句柄的发布权，已登记的类型和其他发布者不受影响。

## 投递和关停

1. `publish` 核对发布权、枚举成员和 JSON 对象，使用登记的 Pydantic 模型严格校验。总线保存发布者提交的原始 JSON 快照。模型的默认值和 `default_factory` 仅用于校验，不会补入 `event.payload`。例如发布 `{"version": 1}` 时，即使模型给 `labels` 设置了默认空列表，订阅者收到的仍只有 `version`。每次读取 `event.payload` 都得到独立的嵌套数据，修改它不会改变其他订阅读到的内容。
2. 校验失败不会投递。成功时总线将事件放入每个匹配的订阅队列，返回 Event，无需等待回调执行。取消不能撤回已经入队的通知，重新发布会产生新的通知。
3. `subscribe` 在创建队列前检查所有回调，支持 `async def` 函数、带异步 `__call__` 的实例及其 `functools.partial`。总线不会在订阅时试调用回调。用普通 `def` 返回协程的包装函数需加 `@inspect.markcoroutinefunction`，或改用 `async def`。存在无法识别为异步的回调时，整个订阅抛出 `ValueError`。
   每次订阅成功后创建一个消费协程和一条无界 `asyncio.Queue`。同一订阅的多个类型按入队顺序处理，不同订阅独立消费。消费者长期落后时，积压会持续占用内存。回调中的阻塞操作仍会拖慢整个事件循环。
4. 回调抛出普通异常，或回调等待的操作被取消时，记录命名空间、事件类型和异常类型，跳过该条后继续消费下一条。日志中不复制业务数据或异常正文。总线不重试、不清空队列。消费任务自身收到取消请求时停止消费。
5. `await subscription.close()` 停止接收新事件并排空已入队的通知，回调可自行注销。总线关闭时统一停止注册和发布，再排空所有订阅。两种关闭操作默认等待 5 秒，超时后请求取消。回调仍不退出时抛出 `TimeoutError`，清理完成后可再次关闭。消费任务退出后，即使调用方保留订阅句柄，句柄也不会继续持有积压的通知。
