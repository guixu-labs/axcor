# 同目录单实例守卫设计

## 状态

- 设计阶段：待评审
- 作用范围：`Orchestrator.start()`、`Orchestrator.shutdown()`、`boot()`

## 背景

同一 `default_project_dir` 的两个 controller 进程共享同一个 `events.db`。旧进程的 loop 卡在长 query 里持续产出事件，新进程 `boot()` 时 `load_sessions()` 读到 `state=running` 的 session，`_restore_session_from_entry()` 归一为 IDLE + `user_pause`（假设"重启时没有 loop 在跑"），激活后注入"请继续你之前的工作。"到同一 SDK 会话 → 双引擎并发 → 前端 iteration 2-3 跳转。

不同目录的 controller 各有独立 `events.db`，互不影响。

## 目标

1. 同一 `default_project_dir` 同一时刻只有一个 controller 实例运行。
2. 不同目录的实例互不影响。
3. 旧进程被 SIGKILL 后文件锁自动释放，新进程可正常启动。
4. 代码防御用最简方案：检测到已有实例运行时显式报错退出，不做协调共存。

## 非目标

1. 不做跨进程会话租约（claim/heartbeat/release）。
2. 不做进程健康探活。
3. 不做全局单例（不同目录可并行）。

## 设计要点

### 进程级文件锁

`Orchestrator.start()` 在 `load_sessions()` 之前，对 `.workflow-controller/controller.lock` 加排他 `flock`。锁获取失败时抛出 `InstanceAlreadyRunningError`，`boot()` 捕获后转 `BootError` 退出。

```python
import fcntl

lock_path = self._default_project_dir / ".workflow-controller" / "controller.lock"
lock_path.parent.mkdir(parents=True, exist_ok=True)
self._instance_lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
try:
    fcntl.flock(self._instance_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    os.close(self._instance_lock_fd)
    raise InstanceAlreadyRunningError(...)
```

- `flock` 是 OS 级排他锁，进程退出（含 SIGKILL）时自动释放
- `LOCK_NB` 非阻塞：获取失败立即报错，不卡住启动
- 不同目录的 `controller.lock` 是不同文件，互不影响
- 文件锁 fd 存在实例属性上，进程生命周期内持有；`shutdown()` 用 try/finally 释放，异常或取消中断关停流程时也必须释放锁

### 报错退出

`boot()` 捕获 `InstanceAlreadyRunningError`，转 `BootError` 退出。三种使用面（web / serve / headless）已有 `BootError` 处理链路，无需额外改动。

### 与 shutdown 修复的关系

- shutdown 修复（`asyncio.wait` + 超时）解决"进程收到 shutdown 但 loop 卡在 query 里导致 `pool.stop_all()` 走不到"
- 文件锁解决"两个进程同时运行"——防止新进程在旧进程还活着时启动
- shutdown 的两次有界等待会消费已完成 runtime task 的异常，避免强杀驱动断流后 task 异常遗留到事件循环关闭时触发告警；若最终等待后仍有 task 存活，先取消并做最后一轮短回收，仍未退出则记录 warning 后继续 shutdown

### 调用链

```
boot() (core_api.py)
  └→ Orchestrator.__init__()
       └→ _default_project_dir = Path.cwd().resolve()
  └→ await orch.start()
       ├→ flock(controller.lock)  ← 新增：获取失败 raise InstanceAlreadyRunningError
       ├→ pool.load_sessions()
       ├→ bus.start() / watchdog.start()
       └→ hook_server / plugin / reviewer
  └→ orch.affiliation.recover_at_boot()
  └→ coordinator.recover_at_boot()
```
