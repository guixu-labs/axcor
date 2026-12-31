# Driver 执行准备与查询生命周期

本文定义所有 Worker Driver 共同遵循的执行约定。Session 持有执行上下文与原生会话 ID，并为每轮创建新的 Driver。各 Driver 实现自身必需条件的准备、复查和执行，包括进程内与子进程运行时。没有额外权限或配置要求的 Driver 可以直接返回就绪，仍经过同一调用流程。

## 公开接口

| 入口 | 调用时机与行为 |
| --- | --- |
| `Driver.prepare_execution(...)` | 启动或恢复时调用。输入是已经选定的执行上下文，包括工作目录、适用的供应商绑定、执行环境和 hook 配置。完成运行所需的配置准备，补齐允许自动授予的首次授权，确认必需条件就绪。失败时抛错。 |
| `Driver.query(...)` | 每轮执行前只读检查当前必需条件。条件缺失、禁用或失效时发出查询错误，本轮不得启动执行。 |
| `Driver.prepare_and_query(...)` | 直接调用且允许首次准备时使用。参数名称、类型和默认值与 `query()` 一致。首次执行复用同一准备逻辑，再进入与 `query()` 相同的检查、执行和清理路径。此 Driver 对同一执行上下文的后续调用只复查。 |
| `Driver.interrupt(reason)` | 中断本轮查询。驱动按暂停、停止、切换供应商或原生 ID 登记失败的意图执行清理。 |

### 会话控制

SessionAPI 保留启动、暂停、停止、恢复和发消息的入口。启动和恢复时，编排器通过 `get_driver_class(driver_id)` 读取驱动声明。未知驱动立即抛出 `ValueError`，不使用基类的默认规则。编排器检查供应商绑定后，用 `prepare_hook_validator()` 准备运行时配置和校验回调，再调用 `prepare_execution()`。回调只读检查当前目录和服务地址，已启用校验的驱动在目标消失时拒绝执行。

每轮 `Session.query()` 通过 `create_driver(driver_id=..., resume=...)` 创建驱动。显式恢复或第二轮起，`resume` 使用已记录的原生 ID，其余情况传 `None`。`Driver.query()` 接收提示词和本轮绑定，驱动据此解释 `query_status()` 的错误和结束原因，不修改原始事件。限流时由绑定驱动的 `limit_error()` 提供错误提示。Session 负责状态、计时、队列和结局事件。配置和转录读取继续共用原字段 `codex_subscription_home`。

例如，查询中调用 `SessionAPI.send_message(id, text)` 时，`pause_session()` 先把会话从 RUNNING 置为 IDLE，调用当前驱动的 `interrupt("pause")`。旧任务退出后才注入消息并调用 `resume_session()`，返回 `True`。排空超时不入队，重试时再次排空。等待人工输入时仅入队并返回 `False`。显式停止先置 STOPPED。切换供应商只中断请求当时的驱动，登记失败从查询内部清理时不能等待自身。准备失败或取消时保留原绑定，重试重新准备。

## 会话恢复时的驱动选择

会话请求的 `runtime` 和实际执行的 `driver_id` 分开保存。例如，请求 `claude_code` 时若 `WORKFLOW_CONTROLLER_DRIVER=opencode`，首次执行会产生 OpenCode 原生会话。进程重启后即使移除环境变量，`resume_session()` 也必须把这个原生 ID 交还 OpenCode。

1. 新会话或显式重新开始时，工厂按环境、请求和默认配置选择驱动。已有绑定时 `create_driver(driver_id=...)` 直接使用该键。`claude_code` 是 `claude_sdk` 的别名。激活时 `_StagedActivation.driver_id` 保存选定的工厂键，准备副本和原配置中的 `runtime` 都保留请求值。供应商检查、Hook、执行准备和逐轮查询共用同一选择。独立调用 `Session.query()` 时，查询前选定驱动，构造成功后才记录该键。
2. `Orchestrator._activate_session()` 在准备副本上校验。准备失败或取消保留旧身份，重试重新校验。显式重新开始成功后清除旧原生 ID。新绑定写入失败时不能启动新一轮。处理驱动的启动事件时登记原生 ID，延迟到达的旧通知不得覆盖新绑定。
3. `SessionPool` 把实际驱动键写入会话行的 `config_json`，与 `native_session_id` 一起读回。导入原生会话时按来源驱动绑定。旧行有原生 ID 但缺失驱动键时沿用已记录的 runtime，缺少选择依据时按原规则解析。
4. `SessionAPI.effective_runtime()` 优先读取内存或持久化的绑定。历史配置损坏时，运行时查询回落到默认选择，转录定位和执行恢复仍校验配置。读取历史、导出或查询已移出内存的会话不会启动执行。恢复时仍逐次检查权限与已记录的认证目录。文件变更记录和检查点回放同样使用规范化的驱动键。
   - 已保存的 `driver_id` 为空白字符串、类型错误，或已有原生 ID 却显式存为 `null` 时，`SessionPool` 仅保留只读历史，列表和详情通过 `error` 提示绑定损坏。启动恢复不创建可执行会话，也不改写原记录。回收隐式 Run 及原生 ID 路由前，须确认数据库中确实没有对应会话行。
   - 对这类记录，Session 和 Run 拒绝续跑和消息注入，不写手动消息事件。Run 导出标记转录缺失，Agent Traceback 不预填驱动，回放预检返回错误。不能按请求的 `runtime` 或环境覆盖推测原生 ID 的归属。
5. Breather 更新已有会话标题时，用绑定的驱动操作原生 ID。普通交接、整组交接和接续 Worker 都是新会话，继承父会话的实际运行时和供应商索引，不复用父会话的原生 ID。尚未绑定的父会话沿用配置中的运行时。

供应商探测和缓存指纹都使用工厂解析后的驱动键。来自配置、环境覆盖或已保存绑定的 `claude_code` 与 `claude_sdk` 共用验证结果，切换到其他驱动则需要独立验证。`ensure_provider_capability()` 收到 `runtime` 时，对 Worker 和 Reviewer 都检查供应商是否匹配。使用独立供应商的 Reviewer 不传入 Worker 的运行时。

Claude CLI 的 OAuth 健康检查固定使用 Claude CLI，即使新会话配置了其他默认驱动。

### 重新开始时如何保存会话和 Hook 路由

`restart_session()` 完成驱动准备后，先在副本上清除旧原生 ID 和上一轮的停止原因、结果、错误、计时和迭代进度。保存到 `sessions` 的第一条新绑定记录已经是待启动状态。即使 Reviewer 随后启动失败，也能读回一致的驱动和执行状态。普通续跑保留迭代进度。

`ITERATION_START` 经 `Orchestrator._register_session()` 登记原生 ID，先写 `run_sessions` 再更新内存映射。登记与清除按会话串行执行。登记途中收到取消时，等待已经开始的写入和映射更新完成后再释放会话锁，避免后台写入晚于重置。已有绑定时忽略其他 ID，重新开始期间的旧事件也不能重新占用路由。换绑必须先清除旧 ID，再由新一轮登记，`fresh=True` 不接受原生 ID。

会话执行中的首次原生 ID 保存或路由登记失败时，停止本轮执行，记录错误并发出一次 `failed` 结局。存储可写时同步保存失败状态。若已保存原生 ID，重试仍使用它。提前结束查询时，Session 等待直接驱动流提供的 `aclose()`，超时则取消清理。清理异常只记日志，保留原来的失败结局或取消。

普通会话写入与绑定变更共用会话锁。普通写入在锁内读取会话快照，取消时等待已提交的写操作结束，防止旧快照覆盖重新开始后的身份。

清理旧 Hook 路由时，只清除 `run_sessions` 中仍指向该原生 ID 的绑定。成功后再移除内存映射。若清理期间取消，等待 SQLite 写入结束，恢复本次清除且尚未转给其他会话的路由，再恢复原会话记录。回滚成功后透传取消，回滚失败则向调用方报告恢复错误。

## 职责与状态

- `Orchestrator.start_session_with_config()`、`play_session()`、`resume_session()`、`continue_session()` 和 `restart_session()` 均经 `_activate_session()` 进入 Session 执行准备。Orchestrator 暂存 Worker/Reviewer 配置，选定供应商绑定后准备受管 hooks。Session 将拟生效的目录、供应商配置、执行环境和 hook 回调交给 `Driver.prepare_execution()`。Driver 成功返回就绪或抛出错误。
- 准备成功后 Orchestrator 才提交暂存配置，推进 Session 的状态并启动循环。若准备过程中会话配置或原生会话 ID 变化，本次准备结果失效，调用方须按新上下文重试。超时续跑在准备通过后恢复运行状态、重置执行段预算，再将续跑提示放入程序化反馈队列。FRESH 先通过准备，再清除旧原生会话并持久化新绑定。准备失败或取消时不提交暂存配置或新的 active 状态，重试重新读取运行时当前配置。
- 每轮经 `Session.query()` → 新建 Driver → `Driver.query()`。Driver 在执行前复查实际权限。会话启动时的验证结果不作为轮次授权依据。`DriverHooks` 传递回调和配置。
- 只有执行准备可以修改授权。执行准备只补齐允许自动授予的首次缺失，保留显式拒绝或禁用状态。执行上下文曾经确认就绪后，其必需授权被删除或变为无效时，启动、恢复和查询均须报错，包括服务重启后的恢复。
- 持久记录已确认的授权范围，至少区分 runtime、实际配置目录、工作区和必需权限项。该记录用于区分首次缺失与授权被删除，当前授权是否有效仍以运行时实际状态为准。准备成功需要先完成当前授权校验和记录持久化。
- Driver 在有效配置目录内保存授权历史。同一目录内按 runtime、规范化工作区和权限项区分记录。查询不读取历史来判定当前权限。准备时先确认运行时状态，重新校验写入结果后才记录就绪。
- 供应商探测走专用入口，验证凭证和模型可用性，不写入工作区授权。
- Driver 执行准备读取并写入授权历史，启动和恢复均使用这条入口。`query()` 只读取运行时的当前信任。Session 的供应商切换、激活和 FRESH 重启更新会话绑定，逐轮查询和转录定位读取有效绑定。

## 运行时必需条件

| 运行时 | 何时要求额外授权 | 状态来源与处理 |
| --- | --- | --- |
| Claude CLI | 执行依赖项目设置中的受管 hooks、权限或 MCP 时，工作区信任是硬条件。无需这些能力的直接调用可以执行。 | 用实际执行的工作目录和配置环境定位 Claude 的工作区信任状态。执行准备可补齐首次授权，每轮只读复查。依赖受管 hooks 时，还须确认受管配置与 Hook Server 可用。 |
| Codex CLI（订阅和 API Key） | 执行依赖受管 hooks 时，项目及各必需 hook 均须受信任。 | 在实际使用的 Codex 配置目录中，通过 app-server 查询项目和受管 hook 状态。两种认证模式都使用显式预授权与只读复查。 |
| 其他 Worker Driver | 依据其运行所依赖的权限和配置判定。 | 走统一入口。没有额外要求的 Driver 直接报告就绪。 |

Codex 的执行准备与逐轮复查通过 app-server 的 JSONL 管道读取 `config/read` 和 `hooks/list`。预检分段读取消息，每条上限为 8 MiB，并分别报告超限和响应中途断开。

项目自身的信任状态由 Codex 的有效配置和项目层共同确认。首次授权识别依赖 Codex 返回的当前目录信任提示，已验证 CLI 0.146.1 和 0.174.0。其他禁用原因阻止准备和查询。若复查或授权记账失败，使用最后一次成功写入的配置版本恢复写入前的用户信任表。版本冲突时保留并发写入。回滚因版本冲突或连接中断而失败时记录警告。

Claude CLI 将项目 `env` 配置纳入工作区信任检查。项目配置损坏时阻止直接查询。信任检查从工作区向上查找，包含最近的 Git 工作树根目录。非 Git 工作区查找到文件系统根目录。只有 `hasTrustDialogAccepted: true` 表示信任。首次准备可补齐缺失的授权。若授权历史已登记且当前范围内没有有效授权，启动、恢复和查询均阻止执行。

## 执行准备时序

```mermaid
sequenceDiagram
    actor Caller as 调用方
    participant Orchestrator
    participant Session
    participant Driver
    participant Requirements as 运行时前置条件
    participant Execution as 运行时执行

    rect rgb(232, 242, 255)
        Caller->>Orchestrator: 启动或恢复
        Orchestrator->>Orchestrator: 选定执行上下文
        Orchestrator->>Session: 准备执行上下文
        Session->>Driver: prepare_execution(...)
        Driver->>Requirements: 准备并确认必需条件
        Requirements-->>Driver: 当前就绪状态
        alt 必需权限就绪
            Driver-->>Session: 准备成功
            Session-->>Orchestrator: 可以激活
            Orchestrator-->>Caller: 激活成功
        else 准备失败或取消
            Driver-->>Session: 返回错误或取消
            Session-->>Orchestrator: 准备未完成
            Orchestrator-->>Caller: 启动或恢复未完成
        end
    end

    rect rgb(236, 248, 240)
        loop 已激活会话的每一轮
            Session->>Session: 创建本轮 Driver
            Session->>Driver: query(...)
            Driver->>Requirements: 只读复查当前权限
            Requirements-->>Driver: 当前就绪状态
            alt 必需权限有效
                Driver->>Execution: 运行本轮查询
                Execution-->>Driver: 推理事件
                Driver-->>Session: 转发查询事件
            else 必需条件不满足
                Driver-->>Session: 查询错误，本轮未执行
            end
        end
    end

    rect rgb(255, 246, 225)
        Caller->>Driver: prepare_and_query(...)
        opt 此 Driver 首次处理该执行上下文
            Driver->>Requirements: 运行同一准备流程
            Requirements-->>Driver: 准备结果
        end
        alt 准备失败或取消
            Driver-->>Caller: 查询未执行
        else 可以进入查询
            Driver->>Driver: 进入与 query 相同的执行路径
            Driver->>Requirements: 只读复查当前权限
            Requirements-->>Driver: 当前就绪状态
            alt 必需权限有效
                Driver->>Execution: 运行本轮查询
                Execution-->>Driver: 推理事件
                Driver-->>Caller: 转发查询事件
            else 必需条件不满足
                Driver-->>Caller: 查询错误，本轮未执行
            end
        end
    end
```

## 迁移与验收

- 所有 Worker Driver 接入统一入口。用 `prepare_execution()` 取代旧的 `validate_session_hooks()`，移除 `ClaudeCLIDriver` 的公开参数 `pre_trust`（及 `create_driver` 中与之关联的 `for_provider_probe` 交互）。需要首次准备的直接调用迁移到 `prepare_and_query()`。当前无已知仓外调用，按一次性迁移处理。会话恢复与授权历史记录仅覆盖采用本约定后创建的会话。
- 已有的按轮授权写入应迁移到准备路径。具体信任机制由各 runtime 定义，包括 [Codex 的 hook 信任](codex-cli-runtime.md#执行准备与信任校验)。
- 通过 Session 的启动与恢复入口验证成功、失败、取消及重试，通过公开 Driver 查询入口验证权限撤销后本轮未执行、直接调用的首次准备与后续复查，以及供应商探测无授权写入。已就绪的会话还需覆盖删除授权、重启服务后恢复失败。没有额外前置条件的 Driver 也应覆盖同一启动和查询入口。

## 范围外

采用本约定前创建的会话，其授权记录回填与恢复兼容均在范围外。

## Worker 启动探测遇到额度耗尽

新会话的调用链为 `Orchestrator._stage_session_activation → _bind_worker_for_activation → _validate_session_provider_bindings → AuthRotator.ensure_provider_capability`。驱动探测在第一条业务查询之前结束。只有探测返回结构化的拒绝事件，且上游给出明确的配额错误码，才允许从已配置的同认证类型、同运行时的 Worker 供应商中再选一个。HTTP 429 本身、普通网络异常、鉴权错误、提示词和任务输出均不能触发此路径。

绑定本地订阅目录或恢复原生会话时保持原绑定。每个候选只验证一次，耗尽后保留失败。新绑定和模型先写入启动副本，沿用原有锁内激活与持久化检查。Reviewer 保持原配置。取消、不可用的备选、并发改配都不启动业务查询。已启动会话的限额事件继续交给现有处理器。
