---
type: spec
title: "traceback 工作区隔离与统一回滚技术规格（git worktree 写者作用域树）"
status: Frozen
owner: "chenyangwang"
created: 2026-11-23
updated: 2026-12-04
related_adrs:
  - docs/adr/0001-worktree-scope-tree-unified-rollback.md
related_specs:
  - docs/specs/rsi-online-repair-loop.md
related_plans:
  - docs/plans/rsi-online-loop-implementation.md
---

# traceback 工作区隔离与统一回滚技术规格（git worktree 写者作用域树）

> 本规格是 [ADR-0001](../adr/0001-worktree-scope-tree-unified-rollback.md) 的协议全文，已于 2026-11-24 冻结（S0a 三轮评审落档）；修改须先走设计评审。方案选型理由与被否决方案见 ADR，本文不重复。前置阅读：[RSI 在线时长修复闭环规格](rsi-online-repair-loop.md)；本文只定义闭环中「回滚」的文件态实现与归属模型。
>
> 2026-11-30 评审核对修订（决策见 ADR 补充决策 D17–D19）：暂停期推进节点回滚链与暂停态完成判据（§9.1、§9.4）、回执可核对字段（§9.4）、换序重放的一般情形与失败语义（§9.2.1）、运行中事件的检查点引用（§14）；措辞修正「集成线始终绿色」（§1.2、§6.1）与「重试优先复用工作区」（§6.1）。
>
> **落地范围（2026-12-02）**：本文描述 `traceback` 分支的完整终态；main 当前只落地**节点级回滚**。子代理级回滚（§9.3）、派发屏障与组仲裁（§10）、`agent_traceback` 插件退役（§13 第 4、5 条）暂不落地，相关条款保留为设计记录并逐处标注「main 暂不落地」。

## 1. 需求与术语

### 1.1 两级回溯与运行形态

| 级别 | 含义 | 恢复位置 | 触发者 |
|---|---|---|---|
| **节点级回溯** | 废弃该节点本轮作用域，在**当前集成头**重启该节点（redo on latest integration head：新 attempt 包含目标运行期间兄弟已集成的成果，不宣称精确回到节点开始前的集成基线），并按编排规则重置其后失效的任务 | 节点作用域 `scope_start` 检查点 | RSI 修复闭环、用户在 Web 手动触发 |
| **子代理级回溯** | 回退到所属 **dispatch_group 组检查点**之前（文件与对话同点），恢复父对话上下文后重新派发 | 父作用域 `dispatch_group_start` 组检查点 | RSI 修复闭环（`fault.subagent_timeout`）、用户手动 |

| 运行形态 | 节点级回滚 | 子代理级回滚 |
|---|---|---|
| Graph Run | **必须** | **必须**（节点 session 内）；两级同一套回滚 API，一次请求只产生一个新代次/epoch |
| 独立单 session | 不适用（无节点概念） | **必须**（含终态检查点，沿用现有重放语义） |

两种形态共用同一套文件态技术路线：单 session 同样可能并行派发写文件的子代理。

### 1.2 术语

| 术语 | 含义 |
|---|---|
| 作用域（scope） | 「集成根 → 主写者 → 子代理」执行树上的节点；核心对编排层概念的唯一抽象 |
| 集成根 / 主写者 / 子代理作用域 | Graph Run 集成线根 / 节点 executor、单 session 主 agent、bash 进程节点 / 主写者的直接子代理（默认 writer，可声明 reader） |
| 集成线（integration line） | 集成根的分支；每个集成提交对应一个验收通过的写者 diff。线整体的正确性不由集成保证：并行写者各自只在建区时的视图里通过验收，`git_merge` 档下同一文件还可能是两方片段的自动合并结果，由下游验收节点或 `strict` 档补（§8.1、§16 第 22 条） |
| scope epoch / root epoch | 作用域自身代次（回退/废弃递增）/ 集成线代次（集成线回退时递增）；两者独立 |
| 写入闸门（write gate） | 单作用域内的局部写入静止协议（§3.2） |
| 检查点（checkpoint） | 可回滚恢复点：作用域文件态引用 + 可选对话恢复锚点 + 编排状态引用 |
| `dispatch_anchor` / 派发屏障 | pre-dispatch 屏障内的对话恢复锚点（§7）/ 子代理真正创建前的同步生命周期点（§10） |
| snapshot 兼容模式 | 整目录快照的显式产品模式，仅用于历史数据读取与离线导入（`plugins/agent_traceback/snapshot_engine.py`） |

### 1.3 硬性约束

- 回滚 API 幂等：客户端操作 ID + 预期 epoch 校验；重复请求返回原结果，旧请求拒绝。
- 未开启 traceback 或无有效检查点时明确拒绝文件回滚。
- 恢复后的 session 仍归属原 Run、原节点、新代次。
- 遵守 G.CLS.11：不用 `getattr` 等字符串形态访问受保护成员。
- fail-fast（D2）：无法建立安全隔离时显式失败，不自动降级。
- 架构门禁：`plugins.<name>` 禁止依赖 `core/driver/store/api/web`；核心禁止依赖具体插件；迁移期插件经 SDK 端口访问核心。

产品决策 D1–D9（统一作用域树、fail-fast、选择性保留、默认 writer、终态同步、单基线历史、双轨屏障、协作式隔离、冲突检测默认 `git_merge` 档）见 ADR-0001，本文直接引用。

## 2. 现状盘点与差距

**共享目录**：graph 插件 `driver/engine.py` 中全部成员出生都指向同一目录（7 处 `cwd=self._work_dir`），`WORK_DIR` 注入所有 session；并行节点、执行与验收、bash 子进程全部直接读写同一物理目录，框架层面无隔离、归属或冲突检测。

**agent_traceback 插件为「已跑完的单 session」设计**：

| 能力 | 现状 | 差距 |
|---|---|---|
| 文件态快照 | `SnapshotEngine`：rsync 镜像 → `git add -A --force` → commit；内部 git 状态经保留路径 `.workflow-controller-inner-git/` 镜像 | 无并发单元归属；保留路径机制可被私有仓布局复用（§5.2） |
| 打点时机 | SUBAGENT_START 拦截器 + `session_complete` 观察 | 屏障质量随 runtime 不同（§10） |
| 检查点账本 | `checkpoints` 表（`git_ref`/`main_part_id` 等） | 无作用域/epoch 字段；`main_part_id` 锚点在子代理运行后才形成，不能用于前置屏障 |
| 对话恢复 | message 级截断 + 复制整库 + seed + `start_session_with_resume` | 机制可复用，但 fork 模式脱离 Run 归属 |
| 失败语义 | best-effort | 与回滚强前提冲突 |

**可复用资产**：内部 git 保留路径机制、SubagentTracker、graph `driver/state.py` 与 `scheduler.py::plan_rollback` 账本原语、`api/run_api.py` 的 `driver/op` 通道、watchdog fault 词表（`watchdog/fault.py`）、FileChangeCapture 与 `file_provenance`（不在删除范围）、`SessionConfig.cwd`/`env_overrides` 注入点、插件的 SnapshotEngine/CheckpointStore/l2_reader/seed 链路（迁入安排见 §13）。

## 3. 统一模型：写者执行作用域树

### 3.1 作用域树

```mermaid
flowchart TD
    subgraph GRAPH["Graph Run"]
        GR["集成根作用域<br/>集成线 ｜ 根检出 = $WORK_DIR"]
        NA["节点 A 主写者作用域（executor session）"]
        NB["节点 B 主写者作用域"]
        SA1["子代理 A1 作用域（writer，默认）"]
        SB1["子代理 B1 作用域（reader，只读快照）"]
        GR --> NA
        GR --> NB
        NA --> SA1
        NB --> SB1
    end
    subgraph SINGLE["独立单 session"]
        SR["会话集成根作用域<br/>终态检出（D5：完成后同步回原目录）"]
        MA["主 agent 主写者作用域"]
        M1["子代理 M1 作用域（writer，默认）"]
        SR --> MA
        MA --> M1
    end
    classDef root fill:#e8f5e9,stroke:#2e7d32,color:#173a19;
    classDef main fill:#e3f2fd,stroke:#1565c0,color:#10395f;
    classDef sub fill:#fff3e0,stroke:#e07b00,color:#643500;
    class GR,SR root;
    class NA,NB,MA main;
    class SA1,SB1,M1 sub;
```

统一规则：

1. **每个可能写文件的执行单元默认拥有独立工作区**（D4）；reader 子代理获得已发布 commit 的只读快照（§6.2）。
2. 子代理完成 → 在父作用域闸门内、结果交付前合并到父作用域（§3.2/§8.1）。
3. Graph 节点验收通过 → `awaiting_integration` → 集成成功才 `passed` 并解锁下游（§6.1）；单 session 主写者在 session 完成时集成到会话根。
4. 单 session 与 Graph 仅编排语义不同，文件隔离、检查点、对话恢复、回滚 API 完全共用。

单 session 可见性（D5）：主 agent 工作在托管工作区，运行期间原目录保持基线不变，经 live view 端点观察，完成后终态同步回原目录——这是**产品行为变更**。

**不变量**：

1. 单写者分支 + 闸门：每个分支同一时刻只有一个自由写者；协调器操作时该作用域必须闸门静止。
2. 串行集成 + 定序：验收通过 ≠ 集成完成。
3. 依赖可见性 = 集成历史：作用域基线 = 父作用域当时的头；并行兄弟互看不见未合并修改。
4. epoch 单调（两层）：旧 epoch 的回执、集成请求、回滚请求一律拒绝。
5. 检查点先于发布：文件态与编排状态引用都持久化成功后才可用。

**隔离强度（D8）**：协作式保证——在遵守 cwd/相对路径契约的执行者之间提供隔离与可归因，**不是对抗任意进程逃逸的安全沙箱**；配套 `file_provenance` 审计跨边界写、闸门与集成前对根检出 `git status` 对账。

### 3.2 作用域本地写入闸门

协调器不能对父 agent 正在写的脏工作区做路径扫描与 merge（扫描会过期、merge 与工具写入交错）；检查点 commit 也不能拍到后台进程的半写文件。闸门状态机（每个作用域独立）：

```mermaid
stateDiagram-v2
    RUNNING --> QUIESCING: 进入闸门（拒绝新写入安排）
    QUIESCING --> QUIESCED: 在途工具与后台写进程排空
    QUIESCED --> RUNNING: 操作完成解冻
    QUIESCED --> GATE_FAILED: 排空超时或不可静止
    GATE_FAILED --> RUNNING: 延迟到可达边界（父未阻塞）/<br/>fault 收口（父阻塞在 result 上）
```

静止的三层来源（保证程度递减）：

| 层 | 机制 | 保证 |
|---|---|---|
| ① 会话静止 | 父 agent 对话停在 tool 调用上（等子代理结果/处于屏障回调内） | 结构性 |
| ② 同步工具排空 | 层①成立时父已发出的同步工具都已返回 | 结构性 |
| ③ 后台进程排空 | 父此前启动的后台/detached 写进程到达可暂停点，等待可配置窗口 | 尽力 + 声明 |

**闸门内操作序列**（子代理集成示例；检查点与恢复同序）：冻结父作用域 → 提交未提交修改、确认 clean → 校验 epoch/基线（§12）→ 路径集检测（§8.1）→ merge 更新父工作树 → 发布 → 解冻。

**子代理集成时机 = 结果交付前**：task result 交还父 agent 之前必须完成向父作用域的集成，否则父会根据结果继续行动却看不到子代理的文件。

**层③失败的降级规则**（等待有界，`background_drain_timeout_s`）：

- **父未阻塞在该结果上**（检查点、根集成、executor→verifier 交接等）：延迟到 join/终态边界；仍不可静止则 fail-fast（`fault.scope_quiesce_failed`）。
- **父正阻塞在 task result 上**（子代理集成）：**延迟不可用**（父等 result、result 等集成、集成等排空会形成等待环）——直接 `fault.scope_quiesce_failed`，task result 以 fault 收口，子代理按失败进入重试/回滚预算；仍无法静止则暂停 Run 等待处理。**绝不让父 agent 无限等待 task result。**

两种情况都不允许在活动脏工作区中直接合并。这是单作用域的局部静止，不依赖停掉整个 Run。

## 4. 量化 spike（前置）

进入大面积铺开前，用 fix-findings 真实目录测五项指标：初始基线导入耗时、单节点 worktree 检出耗时、`op/build` 纳入 checkpointed 后每次打点的提交耗时与磁盘增量、回滚恢复耗时、下游继承构建产物的成本。任一指标不可接受（如 GB 级产物频繁打点导致提交分钟级或磁盘翻倍）时，该类路径改 `rebuildable` 或评估内容寻址产物仓 / reflink·CoW 副本，**不强制全部纳入 Git**；结论回填 ADR-0001 备注。

## 5. 核心架构

### 5.1 组件与职责边界

```mermaid
flowchart TD
    subgraph CORE["主代码（新增/迁移）"]
        WS["core/workspace/<br/>ScopeTree ｜ WorkspaceManager ｜ Repository<br/>Gate ｜ IntegrationCoordinator ｜ Manifest"]
        CP["core/checkpoints.py CheckpointStore"]
        RS["core/restore/ConversationRestorer"]
        OP["core/workspace/oplog.py（三阶段 saga）"]
    end
    subgraph RUNPLANE["Run 平面（既有）"]
        RC["RunCoordinator（Run 唯一写者/动作执行者）"]
        GD["GraphDriver（纯决策）"]
        WD["Watchdog"]
    end
    subgraph DRV["驱动层（既有）"]
        SESS["Session / SubagentTracker + 派发屏障"]
    end
    subgraph WEB["控制台发行包（跨仓，不在本仓）"]
        RA["runs_routes（薄 handler）"]
    end
    CA["CoreAPI（api/，本仓）"]
    RA --> CA
    CA --> RC
    RC <-->|"动作 → / 通知 ←"| GD
    RC -->|"执行动作（唯一 I/O 手）"| WS
    RC --> CP
    RC --> RS
    WS -->|"fault.workspace_conflict / fault.scope_quiesce_failed"| WD
    SESS -->|"屏障请求（经宿主转发，hook 不直写核心）"| RC
    classDef core fill:#fff3e0,stroke:#e07b00,color:#643500;
    class CORE,RS,OP core;
```

职责边界：**核心只认识作用域**；节点、验收、代次、DAG 留在 Graph 插件内。RunDriver 契约保持：驱动纯决策（同步方法、world/notifications 只读），一切 I/O 经动作交宿主执行、结果经通知回投，context 对核心不透明。

### 5.2 通用动作 / 通知协议

| 动作（编排层 → 核心，经宿主执行） | 语义 | 通知（核心 → 编排层） |
|---|---|---|
| `PrepareScopeWorkspace(parent_scope, scope_key, spec)` | 闸门确认父静止 → 从父当前头建子工作区（含物化） | `ScopeWorkspacePrepared(scope_id, scope_epoch, base_commit)` |
| `IntegrateScope(scope_id, receipt)` | 父闸门内串行集成；预检不过发 `fault.workspace_conflict`，集成不发生 | `ScopeIntegrated(...)` / `ScopeIntegrationRejected(...)` |
| `RestoreScope(scope_id, checkpoint_id, client_op_id, expected_epoch)` | 闸门内把作用域文件态恢复到检查点（§9.2 集成线回退、§9.3 子代理组检查点恢复；可选附对话恢复）；epoch 不符拒绝 | `ScopeRestored(scope_id, new_scope_epoch, root_epoch)` |
| `AbandonScope(scope_id)` | 废弃作用域及后代工作区，scope epoch+1（§9.1 未合并回滚的废弃步；§9.2 失效传播） | `ScopeAbandoned(scope_id, new_scope_epoch)` |
| `RestoreCommitted(scope_id)` | 编排层确认失效计划已持久化——此前核心不得重建工作区/创建绑定恢复 session（§9.1/§9.3 定序保证） | 无独立通知；紧随的 `PrepareScopeWorkspace`/绑定动作回执即确认 |
| （检查点由核心在生命周期点自动打） | `scope_start` / `before_child` / `terminal` | `CheckpointRecorded(scope_id, checkpoint_id)` |

动作用法分工：未合并回滚（§9.1）= `AbandonScope` →（编排层持久化失效计划）`RestoreCommitted` → `PrepareScopeWorkspace`；已合并回滚（§9.2）= `RestoreScope`（根，集成线回退）+ 逐失效作用域 `AbandonScope`；子代理回滚（§9.3）= `RestoreScope`（父作用域，组检查点）→ `RestoreCommitted` → 创建并绑定恢复 session。

屏障请求是另一个入口：Session host 经 RunCoordinator（Graph）或会话宿主（单 session）发起（§10.2），同样遵守「协调器/宿主是唯一 I/O 手」。

Graph 映射（住在 graph 插件内）：executor 出生 → `PrepareScopeWorkspace`（含 `inherit_from` 解析）；verifier 通过 → `IntegrateScope`；未合并回滚 → `AbandonScope` →（失效计划持久化）`RestoreCommitted` → `PrepareScopeWorkspace`（当前集成头）+ Graph 失效计划；子代理回滚 → `RestoreScope(dispatch_group_start)` + 对话恢复 + 重新绑定；驱动状态快照 → 不透明 `orchestration_state_ref`。

### 5.3 模块清单

| 模块 | 路径 | 职责 | 来源 |
|---|---|---|---|
| ScopeTree | `core/workspace/scope_tree.py` 新增 | 作用域树记录（两层 epoch、闸门状态、不透明编排引用）；行随动作落表（§7），存储可选装配 | 新写 |
| ScopeLedgerStore | `core/workspace/scope_ledger.py` 新增 | 作用域记录表 `scopes` 的读写面：按树绑定、多行同一事务、按建区序号读出；建表归 RunStore 统一迁移，本模块只读写不建表 | 新写 |
| WorkspaceManager | `core/workspace/manager.py` 新增 | worktree 生命周期编排、物化、GC（git 调用经 Repository，不直接拼 git 命令） | 新写 |
| Gate | `core/workspace/gate.py` 新增 | 闸门状态机 | 新写 |
| Repository | `core/workspace/repository.py` 新增 | 私有仓、基线导入、首层物化与 `scope_base_commit`；**git 子进程出口之一**（仓布局/worktree/提交/refs/核验） | 自 SnapshotEngine 提炼 |
| IntegrationCoordinator | `core/workspace/integration.py` 新增 | 集成线、串行集成、按路径集成树、两档冲突检测（§8.1）、集成线回退；**git 子进程出口之二**（diff/merge-tree/集成树） | 新写 |
| Manifest | `core/workspace/manifest.py` 新增 | 两维路径策略、物化/重建脚本登记、`inherit_from` 绑定 | 新写 |
| oplog | `core/workspace/oplog.py` 新增 | 持久化操作状态机（§11）；**横切 saga 记账**——跨 workspace/checkpoint/restore 的多步操作（含会话替换、检查点落账）均经此记账；留在 workspace/ 因 PREPARED/GIT_WRITTEN 阶段强绑 Git 提交 | 新写 |
| CheckpointStore | `core/checkpoints.py` 迁移（平铺单文件，对偶 `core/runs.py`，避免与顶层 `store/` 包重名） | 检查点记录（新表 `scope_checkpoints`，与插件旧 `checkpoints` 表并存至 P5，§7）；schema 经 RunStore 统一迁移管理 | 插件迁移 |
| ConversationRestorer | `core/restore/conversation.py`（自插件迁移提炼） | **只做对话态重建编排**：message 级截断、seed、`start_session_with_resume` + Run/作用域/epoch 绑定；L2 读取经 `transcript/`、会话创建经 `session/`，不自行实现 | 插件迁移 |
| SnapshotEngine | 已随插件退役删除；历史快照兼容读取面于 2026-11-27 一并退役（§13 第 5 条） | — | 已删除 |
| 派发屏障 | 驱动层 `DriverHooks` 扩展 | `before_subagent_dispatch`（§10） | 新增契约 |
| Graph 集成 | graph 插件 `driver/engine.py` 修改 | cwd 注入、映射表、异步回滚 op | 修改 |
| Web 端点 | 内核 `api/run_api.py` 扩展（CoreAPI 方法）+ 控制台发行包路由装配（`web/routes/runs_routes.py` 住控制台仓，不在本仓） | 异步回滚 op、作用域/检查点查询 | 内核修改 + 控制台仓 PR |

**git 子进程出口收敛**：git CLI 调用只允许出现在 `repository.py` 与 `integration.py`，其余模块（manager/gate/scope_tree/manifest/oplog）经二者 API；由 `tests/architecture/` 的 grep 型架构测试强制（plan §4.2）。

### 5.4 私有仓、根检出与内部 Git 状态

普通 worktree 需在根目录放 `.git` 指针，与保留用户 `.git` 冲突；Git 也不能把 `.git` 当普通内容导入。规则：

| 项 | 规则 |
|---|---|
| 私有仓 | `<root>/.workflow-controller/scopes/<run_id 或 session_id>/repo.git`：独立对象库与 refs；`core.hooksPath` 置空 |
| 根检出 | **不用 worktree**：以 `GIT_DIR=<repo.git> GIT_WORK_TREE=<根检出落点>` 分离环境操作，落点一律取根记录的 `workspace_ref`（Graph 为根目录；单会话为树内 `root/`，D5 原目录运行期保持基线）；检出目录不出现任何 OpsBot git 元数据。分离环境共用私有仓共享索引，索引状态与该落点绑定——对别的目录做根检出操作（状态复核、检出重置）会踩掉根检出的索引现场 |
| 子作用域工作区 | 标准 `git worktree add`（`.git` 指针在托管目录树内） |
| 基线提交 | 全量导入工作树实际状态：脏文件 + 未跟踪文件 + 用户内部 git 状态（`.git` → `.workflow-controller-inner-git/` 保留路径镜像，独立趟、不受 ignore 约束）；排除私有仓/工作区/快照目录自身 |
| 用户仓 | 完全不被修改（分支、HEAD、index、stash、hooks） |
| 历史视图（D6） | 默认单基线提交；可选 `history_import: readonly` 把原仓 refs/objects 只读导入 `import/original/*` |
| 核心表 schema | 经 RunStore 统一迁移管理，不各建表 |

**内部 Git 状态的恢复按目标分三种**（把保留路径直接 rmtree 再改名回 `.git` 的做法会摧毁托管 worktree 的 `.git` 指针，不可用）：

| 恢复目标 | 处理 |
|---|---|
| 托管作用域 worktree / 根检出 | 保留托管 `.git` 指针；原项目 git 状态只作为保留路径下的基线内容存在 |
| 离线导出 | 可把保留路径恢复成真实 `.git`（snapshot 兼容模式的离线重放 fork 已随快照代退役，不再是恢复目标） |
| 单 session 终态同步回原目录（D5） | 默认不改原 `.git`；保留路径不参与同步 |

### 5.5 工作区物理布局

```text
$WORK_DIR/（Graph）/ <session cwd>/（单 session）
├── .git/                            # 用户自己的仓：只读保留路径导入，不改
├── design/ op/ dev-package/ ...     # 根检出
└── .workflow-controller/
    ├── snapshots/                   # snapshot 兼容模式（历史数据）
    └── scopes/<run_id 或 session_id>/
        ├── repo.git/                # 私有仓
        ├── root/                    # 单 session 终态检出（Graph 根检出直接用 $WORK_DIR）
        └── workspaces/<转义作用域键>/  # 作用域工作区
```

不用 /tmp：容量、重启清理与误删风险；生命周期与 Run/session 绑定统一 GC；可配置替代根目录。

Git 分支名中的作用域键保留字母、数字、`_`、`-`，其余字符按 UTF-8 字节编码为 `%XX`。工作区目录使用同一字节映射，但将转义标记写作 `~XX`，避免 CLI 把目录名当作 URL 转义。原有工作区保持旧路径。作用域记录、检查点行与编排引用保存原始键。

## 6. 作用域生命周期与路径策略

### 6.1 生命周期与集成定序

```mermaid
stateDiagram-v2
    [*] --> Preparing: PrepareScopeWorkspace（父闸门确认静止）
    Preparing --> Active: worktree 建立成功（失败即 fail-fast）
    Active --> AwaitingIntegration: 验收通过（Graph）或子代理/session 完成
    AwaitingIntegration --> Integrated: 闸门 + 冲突预检通过（§8.1 档位）+ 串行集成成功
    AwaitingIntegration --> Conflicted: strict 档路径集重叠 / git_merge 档合并冲突 / 闸门失败降级待定
    Integrated --> Discarded: 验收失败回滚（§9：不动集成线，作用域废弃换代重建）
    Released --> Discarded: 同上（工作树已 prune，仅账面换代，重建时重新检出）
    Integrated --> Released: 立即释放（默认）或保留窗口后释放
    Active --> Discarded: 未合并回滚 / 重试（scope epoch+1，新工作区自当前集成头重建）
    Released --> [*]: worktree prune
    Discarded --> Preparing: 新 attempt 从新基线重建
```

要点：

1. 验收通过与集成分离：verifier 通过只进入 `awaiting_integration`；集成成功才 `passed`；冲突时节点未通过。
2. **executor → verifier 交接必须过闸门**：executor 完成 → 闸门静止并提交 terminal 执行态 commit → verifier 启动 → 验收通过 → `awaiting_integration`，否则 verifier 可能验收仍在变化的文件。两者共用节点作用域工作区；验收失败重试一律废弃旧作用域、自当前集成头重建（redo on latest integration head）——重试丢掉上一次尝试的工作区内容，agent 只带着验收失败原因的文本从头重来；「在同一现场上接着改」不是本版能力。
3. 集成线不保证整体正确：线上每个集成提交对应一个验收通过的写者 diff，但并行写者的成果合在一起从未被任何一方验收（§1.2）。需要硬保证的场景开 `strict` 档或 `claims.enforce`。
4. 所有工作区/集成/回滚操作由 RunCoordinator（Graph）或会话宿主（单 session）串行执行，先过闸门。
5. `AbandonScope` 对已 `released`（工作树已 prune）的作用域只做账面废弃 + scope epoch+1，重建走 `Preparing` 重新检出——验收失败回滚的目标必已集成、默认已释放（§9），这条迁移是常态路径而非边角。

### 6.2 路径策略：集成策略 × 回滚策略

两个正交维度，在 workflow YAML `traceback.workspace.manifest` 声明（未声明取默认）：

| 集成策略 | 含义 | 默认 |
|---|---|---|
| `merge` | 进基线、参与冲突检测、集成时 diff 应用到父树 | 默认全部（除下列三类） |
| `writer_local` | 不进集成线；每工作区自建 | `build/`、`dist/`、`__pycache__/`、`*.log` 等 |
| `shared_readonly` | 共享只读（仅文件系统/沙箱能强制只读时是硬保证，否则为审计约定，严格模式拒绝该配置） | 空；显式声明 |
| `shared_exclusive` | 共享独占租约（§8.2） | 空；显式声明 |

| 回滚策略 | 含义 | 要求 |
|---|---|---|
| `checkpointed` | 随检查点 commit 流动，恢复即精确恢复 | `merge` 类默认即此 |
| `rebuildable` | 确定性脚本重建 | 必须有脚本 + 验收；缺则退回 `checkpointed` |
| `external` | 不在恢复范围 | 固定脚本重建核对 |

**存储与恢复算法核心规则：每个作用域的检查点 commit 捕获全部 `checkpointed` 路径；集成时只把 `merge` 路径的 diff 应用到父树。**

| 组合 | 进检查点 commit | 进父集成线 | 建区时继承 | 回滚恢复 |
|---|---|---|---|---|
| `merge` + `checkpointed`（默认） | ✓ | ✓（diff 应用） | 随基线检出 | reset + checkout 作用域分支 |
| `writer_local` + `checkpointed` | ✓（`git add -f` 绕过 ignore） | ✗ | 从父作用域当前 commit 物化；首层从 `root_seed_checkpoint` 物化 | reset + checkout（含这些路径） |
| `writer_local` + `rebuildable` | ✗ | ✗ | 留空，执行重建脚本 | 重跑重建脚本 |
| `shared_*` / `external` | ✗ | ✗ | 符号链接 / 不处理 | 租约回收 + 外部重建协议 |

集成用**按路径构造集成树**：`git diff integration_base_commit..head -- <merge 路径集>` 生成补丁，在父闸门内应用到父树并提交；路径集相交时按 §8.1 档位处理（`git_merge` 档对相交路径取 merge-tree 三方合并结果入集成树，`strict` 档已在冲突检测拒绝、到不了本步）；`writer_local + checkpointed` 路径永远留在作用域分支与检查点里，不进集成 diff。

**作用域的两个基线字段**（职责严格分离）：

- `scope_base_commit`：作用域分支起点（首层 = integration parent + 物化 writer_local）——只用于文件恢复（`scope_start`）与子作用域建区继承。
- `integration_base_commit`：建区时父集成头——用于集成 diff、路径集冲突检测（§8.1）、已合并回滚的根 reset 目标（§9.3）。

误用后果：若用 `scope_base_commit` 做冲突基准，其包含的物化产物会被 diff 算成父侧删除，writer 一修改 `op/build/x` 即误报 `fault.workspace_conflict`（fix-findings 首期即触发）。

**根的两个引用**：`root_seed_checkpoint`（原目录完整初始状态，含全部 checkpointed 路径，不可变）与 `root_integration_head`（merge 路径集成状态）。首层写者建区：检出自 `root_integration_head` → `writer_local + checkpointed` 路径从 seed 物化 → 物化结果先提交为 `scope_base_commit` → 发布 `scope_start` → 才允许 executor 启动（物化后工作树必然不同于集成头，不能拿集成头当检查点）。非首层子作用域从父作用域当前 commit 物化。本地缓存跨作用域共享必须显式选择：重建（`rebuildable`）、指定上游复制（`inherit_from`）或提升为根种子；**不得默认从集成头获得**。

**`inherit_from` 定义**（声明分两层，静态 YAML 不含运行时 ID）：

- 逻辑声明层（YAML）：`inherit_from: {producer_node: upstream-build, checkpoint: terminal}`——节点 id + 检查点类型（`scope_start`/`terminal`）。
- 运行时解析层（Graph 插件，`PrepareScopeWorkspace` 之前）：解析为精确三元组 `{producer_scope_id, producer_scope_epoch, checkpoint_id}`；上游已回滚/废弃时**解析拒绝**，下游不获得失效产物；解析结果随请求记账，可审计。
- 绑定：核心只接受精确三元组（不理解 Graph 概念）；生产者后续推进不改变已物化副本。
- 保留：上游释放后下游副本不受影响；需要「最新终态」须重新声明绑定。
- 失效：上游回滚且被判定级联失效时，编排层按绑定记录向下游发失效，下游基于失效产物的通过结果一并重置；账上找不到绑定记录的物化副本按审计告警处理。
- 组合：多上游须显式列出全部绑定且各 merge 路径集与物化路径集两两不相交，相交即拒绝建区；**第一版只做单上游绑定**。
- 动态 manifest：由接入层运行期生成时，生成者与生成时机须记录并可审计。

铁律：**凡标记 `rebuildable` 而无法给出确定性脚本与验收的路径，一律按 `checkpointed` 处理。**

fix-findings 落点：`op/build/**` 为 `writer_local + rebuildable`，重建脚本必须确定性并经验收；RSI 隔离测试 Run 复现旧版时无法保证同口径重建则显式改 `writer_local + checkpointed`。

**reader 子代理**：不共享父工作树，获得某个已发布 commit 的 detached worktree / 只读快照（默认父作用域最近检查点 commit）；无分支、永不集成；其写入不构成保证（严格模式由只读挂载/沙箱强制，做不到则只作审计约定并告警）。

### 6.3 检查点类型与持久化顺序

| 检查点 | 打点时机 | 内容 |
|---|---|---|
| `scope_start` | 主写者作用域建立时（闸门确认父静止后） | 基线 commit（首层 = `scope_base_commit`）+ 已持久化的编排状态版本引用 + 对话起点 |
| `before_child` | 派发屏障内（§10.2） | 组检查点 `dispatch_group_start` commit + `dispatch_anchor` + 编排状态版本引用 + 组内子作用域身份 |
| `terminal` | session 完成时（闸门内） | 终态 commit；单 session 主写者此时集成到会话根 |

**持久化顺序（反了文件与编排状态会错位）**：① 编排层状态版本先持久化（Graph：PersistDriverState；单 session：会话账本）→ ② 核心（闸门内）提交文件态 commit → ③ 检查点行记录①② → ④ 发布（此时才可用于回滚）。

`before_child` 的精确性以屏障能力为前提：runtime 无前置屏障时严格模式不提供子代理级回滚（fail-closed），compat 模式显式标注 `late_barrier`、保证弱化。

## 7. 数据模型

核心新建 `scope_checkpoints` 表（schema 经 RunStore 统一迁移管理）。**与插件旧 `checkpoints` 表并存至 P5**：旧表由插件以旧列集继续读写、零改动（「旧单 session 与插件路径 P5 前不动」的硬约束）——核心新列均 NOT NULL 无默认值，若加进旧表，插件并存期的旧形态 `INSERT` 会撞约束失败，且 SQLite `ALTER TABLE ADD COLUMN NOT NULL` 必须带默认值，同表迁移在并存期不成立；P5 插件删除后旧表不再有任何读写方（历史快照兼容读取器已随快照代退役删除，§13 第 5 条），存量库中的旧表原样留存、统一迁移不触碰：

```sql
CREATE TABLE IF NOT EXISTS scope_checkpoints (
    checkpoint_id    TEXT PRIMARY KEY,
    scope_id         TEXT NOT NULL,       -- 核心唯一理解的归属
    scope_kind       TEXT NOT NULL,       -- root | main_writer | subagent
    parent_scope_id  TEXT,
    scope_epoch      INTEGER NOT NULL,
    root_epoch       INTEGER NOT NULL,
    trigger          TEXT NOT NULL,       -- scope_start | before_child | terminal
    barrier_quality  TEXT NOT NULL,       -- precise | late_barrier
    workspace_branch TEXT,
    workspace_commit TEXT,
    integration_commit TEXT,              -- 建点时父作用域头（子代理 = child_base_commit；
                                         --   首层 scope_start = integration_base_commit；
                                         --   已合并回滚的根 reset 目标）
    dispatch_anchor  TEXT,                -- JSON: {parent_native_session_id, parent_message_id,
                                        --        tool_use_id, preallocated_scope_id,
                                        --        exclude_message_id, dispatch_group_id}
    child_session_map TEXT,               -- JSON: {scope_id -> native_child_session_id}，启动后回填
    claims           TEXT,                -- JSON: 声明写路径 glob（§8.3）
    orchestration_state_ref TEXT,         -- 不透明编排状态引用，核心仅存不解析
    created_at TEXT NOT NULL,
    file_count INTEGER DEFAULT 0, byte_size INTEGER DEFAULT 0,
    status TEXT DEFAULT 'ok'
);
```

`dispatch_anchor`：现有插件的 `main_part_id` 锚点是子代理运行后才形成的，前置屏障里子 session 尚不存在，故锚点改为派发时即可形成的六元组，子代理启动后由 `child_session_map` 回填；旧 `main_part_id` 仅作历史检查点兼容格式。

**截断必须是 message 级**：恢复时丢弃 `exclude_message_id` 所指 message 的全部 part 及其后内容（part 级截断会留下「我将调用 X」孤儿文本）；当前 message 未完整持久化时锚点保存上一个完整 message 边界；同一 message 的多个 task 调用共用一个恢复边界。

**dispatch_group：文件恢复点与对话边界必须表示同一逻辑时刻（硬不变量）**。message 级截断丢弃整个 message（含同 message 更早的 task A 与写文件工具调用）；若文件只恢复到 B 的 `before_child`，A 的修改留在文件、A 的记录从对话消失，续跑可能重跑 A 造成重复副作用。规则：

- message 内**第一个可产生副作用的工具调用（含 task 与写文件工具）之前**建立组检查点 `dispatch_group_start`；同组全部副作用共享该文件恢复点与对话边界；回滚组内任一 task = reset 到组检查点，同组全部副作用一并撤回重跑。
- **组恢复点不可变、子基线可前进**：`dispatch_group_start.commit` 创建后不再移动；组内后续派发只产生 `child_base_commit`（可含组内前序成果），用于该子建区与 saga 补账，不作为恢复目标。
- **组仲裁依赖能力 ⑤**（§10.3）：仅有 task 前置屏障时，「写文件工具 → task」顺序下组检查点会落在写副作用之后——此时按能力缺失 fail-closed。
- 严格模式可选强化 `one_side_effect_per_message`（默认关闭，强制执行同样依赖 ⑤）。
- 兼容读取：无组信息的旧检查点按「组 = 该 message」处理。

`scopes` 表（作用域记录，schema 经 RunStore 统一迁移管理，与 `scope_checkpoints` 同库）：

```sql
CREATE TABLE IF NOT EXISTS scopes (
    root_scope_id TEXT NOT NULL,          -- 所属树的根作用域标识
    scope_id      TEXT NOT NULL,
    parent_scope_id TEXT,
    scope_kind    TEXT NOT NULL,          -- root | main_writer | subagent
    workspace_ref TEXT,                   -- 工作区路径|分支 ref；根检出与 reader 快照无分支段
    scope_base_commit TEXT,               -- 文件恢复 / 子作用域建区继承
    integration_base_commit TEXT,         -- 集成 diff / 路径集冲突检测 / 根 reset 目标；
                                          --   子代理场景 = 其 child_base_commit
    scope_epoch   INTEGER NOT NULL,       -- 作用域代次（回退/废弃递增）
    root_epoch    INTEGER NOT NULL,       -- 建区时集成线 epoch（判断基线是否失效）
    gate_state    TEXT NOT NULL,          -- running | quiescing | quiesced
    state         TEXT NOT NULL,          -- preparing/active/awaiting_integration/
                                        -- integrated/conflicted/discarded/released
    owner_ref     TEXT,                   -- 不透明：编排层执行单元标识
    abandon_op_id TEXT,                   -- 最近一次废弃该作用域的操作号（重放幂等的识别键）
    created_at    TEXT NOT NULL,
    seq           INTEGER NOT NULL,       -- 建区序号：树内单调递增
    PRIMARY KEY (root_scope_id, scope_id)
);
```

- **主键取（根作用域标识, 作用域标识）**：Graph 平面的作用域键不含 run 标识，同一库内多个 run 的同名节点靠树根区分；一棵树的全部行以根作用域标识锚定。
- **`seq` 保证遍历序**：`created_at` 的时间精度不足以定序；行首次落表时分配建区序号，同键换代重建不改变序号。重建后的遍历序（根最先、子作用域按建区序）与重建前一致。
- **`abandon_op_id` 识别废弃的重放**：废弃不经操作日志，发起废弃的操作号随目标行落表。同一操作号、同一预期代次的废弃请求再次到达而目标已废弃在下一代，即崩溃前已换代、回执未达的重放，按原结果回执、不再换代；操作号不同（他者先行废弃）照旧按代次不符拒绝。
- **记录行是作用域状态的事实源**：状态、两层代次、工作区引用、双基线与属主一律以行为准，不从检查点行或盘上事实推断。根行随建树落表，先于树运行时对外可用；新建树前清掉同根的残留行（作用域记录与检查点行一并：检查点代次随新树从头起算，旧代行跨代残留会污染查询面——上一代的 `terminal` 行 `workspace_commit` 指向已回收的私有仓）。作用域行在其首次转为 `active` 时写入，`preparing` 不落表（废弃后同键重建的行保持 `discarded` 直到重新 `active`）。闸门状态是进程内瞬态，闸门迁移不落表；重建时一律归 `running`（崩溃的进程没有持有中的闸门）。
- **落表时机**：记录行的每次变化都随动作落表，动作成功返回前受影响的行已在表里；一次动作涉及多行（废弃或恢复的目标与后代）时同一事务。写序两类：只改状态的操作（废弃、释放、转待集成）先落表，其中带工作区移除的（废弃、释放）落表之后才移除工作区；含 git 写的多步操作（建区、集成、组检查点恢复、集成线回退）按 §11 经操作日志记账，记录变更在 git 写落定之后、操作收尾之前落表。直接使用作用域记录或管理器时存储可选装配，未装配即只在内存维护；生产接线（Graph run 与单会话两棵树）必须装配。表未建（库未经统一迁移）时作用域记录显式失败。
- **恢复读表并核对**：重建读出该树的全部行（含子代理作用域），再与操作日志、盘上事实核对（§11）。检查点行仍是检查点标识、派发定位、子会话映射、恢复点与 claims 的来源。

`scope_epoch` 标识「这个作用域的第几代实例」，旧回执按 `(scope_id, scope_epoch)` 拒绝；`root_epoch` 只在集成线回退时递增，拒绝基于失效基线的集成与回滚请求。回滚请求的 `expected_epoch` 按操作对象取对应层。

`workspace_trees` 表（单会话树位置登记，schema 经 RunStore 统一迁移管理，与上两表同库）。只登记单会话树——Graph run 的工作区树与单会话树同住 `scopes/` 目录，但不经会话宿主、从不登记：

```sql
CREATE TABLE IF NOT EXISTS workspace_trees (
    tree_id     TEXT PRIMARY KEY,          -- 单会话树标识 = 会话标识
    scopes_root TEXT NOT NULL              -- 树所在的 scopes 目录（<原目录>/.workflow-controller/scopes）
);
```

- **登记先于建树**：会话宿主接入（或崩溃后复用）会话树之前先落登记行，同键刷新落点；树一旦落盘必在册，不留「树已落盘、无行可寻」的崩溃窗。
- **回收顺序**：终态同步干净与会话删除都是整树回收，按「整目录移除 → 删该树的检查点行与作用域记录行 → 注销登记行」推进；任一步未完成即停在该步、登记行保留，残留清理按登记行重走。守护进程重启后删除崩溃前接入的会话，同样按登记行找到盘上的树即时回收，不等 TTL。
- **残留清理只以登记行为候选**：清理器逐行判定——会话仍在池内不回收；会话已消失且树目录超 TTL 才回收；树目录已不在盘上的登记行连同其记录行一并清掉。不按目录名枚举 `scopes/` 目录：run 号不在会话集里，按目录名枚举会把存活 run 的工作区树（私有仓、操作日志、作用域记录）误当会话残留删除。

## 8. 冲突检测：默认可合并性为准，strict 档按路径集重叠

### 8.1 硬保证：两档判定（闸门内执行）

冲突判定由配置项 `traceback.workspace.conflict_policy` 选档（§15），按集成根生效：

- `git_merge`（默认）：以 Git 三方合并结果为准——同一 merge 路径被双方修改、但合并干净（hunk 不相交，如一方改文件上半、另一方改下半）即放行；只有真实合并冲突才发 `fault.workspace_conflict`。
- `strict`：路径集重叠即违规——任何两个并发写者改同一 merge 路径（无论 Git 能否自动合并）都拒绝，适用于「并发单元不得改同一文件」需硬保证的场景。

判定（全部在父作用域闸门内，扫描与 merge 之间无竞态）：

```text
[闸门] 冻结父作用域 → 提交父未提交修改（parent_head 前进到工作树实际状态）→ 确认 clean
R = 本作用域的 integration_base_commit（不是含物化产物的 scope_base_commit）
writer_paths = pathset(diff(R, writer_head))  ∩ merge 路径集
parent_paths = pathset(diff(R, parent_head))  ∩ merge 路径集
overlap = writer_paths ∩ parent_paths
overlap = ∅            → 按路径构造集成树（base = R）应用 merge 路径 diff → 发布 → 解冻
overlap ≠ ∅ 且 strict  → fault.workspace_conflict（集成不发生）
overlap ≠ ∅ 且 git_merge → 对 overlap 路径做三方合并（git merge-tree，base = R）：
    合并干净 → 合并结果随集成树一并提交 → 发布 → 解冻
    合并冲突 → fault.workspace_conflict（集成不发生）
```

父或写者工作区在暂存后以索引与当前提交的差异为准。若外层仓只报告嵌套仓内部有未跟踪文件，嵌套仓的提交引用保持原值，索引无差异时直接沿用当前提交。若有已暂存的变更，则照常提交。该无操作判定与回退路径的「根检出干净」闸门（`root_status_clean`）存在已知分歧：闸门在回退受理时仍以 `git status --porcelain` 核对根工作区，同一状态（仅嵌套仓内部未跟踪文件）在回退视角下仍是脏的、照旧被拒；此类文件不构成可经集成落账的内容，该拒绝属既有严格性，本段的无操作判定不放宽它。

同一公式覆盖三个冲突来源：并行子代理互撞（parent_paths 含先到者已合入的 diff）；父后台写入与子代理撞（闸门内落账的父写入）；Graph 并行节点撞（节点集成时 parent_paths = 建区时 root_integration_head 之后的集成线变化）。

`strict` 档必须覆盖的路径事件（路径出现于双侧变更集即命中，全部拒绝）：modify/modify（即使 hunk 不重叠、Git 可自动合并）、add/add（即使内容相同）、delete/modify、delete/delete 后重建、rename（按旧删+新增计）、目录/文件替换、symlink 与普通文件互换、类型/模式变化。

`git_merge` 档下同一事件集由 merge-tree 判定：modify/modify 不相交 hunk 放行、相交即冲突；add/add 内容相同放行、不同即冲突；delete/modify、delete/delete 后重建、rename 交叉、目录/文件替换、symlink 与普通文件互换、类型/模式变化等 Git 判冲突的事件照常拒绝。

`git merge-tree` 的角色随档位变化：`git_merge` 档它是「同文件是否冲突」的判定器与合并内容生成器；`strict` 档它只在路径集预检通过后作可合并性检查，不承担「是否同文件」判定。符号链接目标内容的修改不经过任何 writer 的 git diff，共享路径靠 §8.2 强制手段。

fault payload：冲突路径、双方身份、双侧 commit、共同基线（`git_merge` 档冲突路径以 merge-tree 报告为准）。冲突策略：`fail_unit`（执行单元 failed，进重试/回滚预算）或 `pause_for_repair`（Run 暂停等修复）。

### 8.2 共享路径

- `shared_readonly`：仅文件系统/沙箱能强制只读时是硬保证；只能标注为审计约定时严格模式拒绝该配置。
- `shared_exclusive`：协调器授予/回收独占租约，请求冲突即拒绝并行执行。
- 内容哈希仅作审计证据（`file_provenance`），不承担多写者识别。

### 8.3 软预检：claims

```yaml
nodes:
  - id: kernel-bringup
    writes: ["op/op_kernel/**", "op/build/autogen/**"]
```

单元出生/派发时登记 claims。`claims.enforce` 与 `conflict_policy` 正交，组合语义写死：

| | `git_merge`（默认） | `strict` |
|---|---|---|
| `claims.enforce: false`（默认） | 只登记；集成时 merge-tree 判定 | 只登记；集成时路径集判定 |
| `claims.enforce: true` | 出生期 claims 相交即拒绝第二个单元出生（事件 `workspace.claim_rejected`，显式开启的硬预检）；集成时仍 merge-tree 判定 | 出生期拒绝 + 集成时路径集判定（最严组合） |

声明与实际不符不阻塞——§8.1 判定兜底，`file_provenance` 事后核对记审计事件。不声明 `writes` 的单元只受 §8.1 判定约束。

### 8.4 与 RSI 闭环的衔接

`fault.workspace_conflict` 与 `fault.scope_quiesce_failed` 进 watchdog 开放词表；RSI 适配器把它们与超时信号同级映射为停止信号（节点超时信号由适配器自算）；诊断证据里的 merge-path diff 即「谁改了什么」。

## 9. 回滚语义：统一异步确认链

> 节点回滚与子代理回滚由同一组核心动作（`AbandonScope`/`RestoreScope`/`PrepareScopeWorkspace`）经同一条异步动作/通知确认链完成，区别仅在于选哪些动作、恢复哪个检查点、是否恢复对话、编排层附加什么失效动作。

| 回滚类型 | 统一操作 | 编排层附加动作 |
|---|---|---|
| 节点回滚（未合并） | 废弃目标作用域及后代 + 在当前 `root_integration_head` 重建（redo on latest integration head），目标 scope epoch+1 | Graph：目标节点回 pending、gen+1（reset 集 = `descendants(target) ∪ {target}`；验收失败回滚另含 `failed_node`；target 为动态子图节点时另含父 generator，特例见 §9.1.1）；失效集外作用域零变化 |
| 节点回滚（已合并） | 集成线回退到目标检查点的 `integration_commit`（**不得用 `scope_base_commit`**）+ 保留者按原集成序换序重放 + root epoch+1 | Graph：基线谱系含目标集成提交的作用域失效重跑、不含的保留不重跑（选择性保留，D3，§9.2.1） |
| Graph 内子代理回滚 | `RestoreScope(node_scope, dispatch_group_start)` + 截断父对话 | Graph：目标节点原验收失效，重绑新 executor/epoch |
| 单 session 子代理回滚 | 同上（父作用域 = 主 agent 作用域） | 无 DAG，替换当前执行代次 |
| 批量节点回滚（§9.4） | 集成线回退（含已合并目标时）+ 逐目标 `AbandonScope` + 重建，单 operation 整体推进 | Graph：受理原子校验与重叠归并、统一失效计划、全部目标共用单一新回滚代 |

**验收失败回滚的目标必已集成**：`rollback_to` 被校验为失败节点的严格祖先，而 §6.1 下祖先 `passed` ⟺ 集成成功。因此验收失败回滚一律按上表「未合并」行（§9.1）的编排语义执行——废弃目标作用域及后代、在当前集成头重建，目标既有集成成果保留在集成线、不做文件撤回（与改造前共享目录行为一致，§9.1.1 对 generator 的处理即此通则的特例化）；§9.2 的集成线回退只服务显式的已合并回滚请求，不由验收失败回滚触发。**P4.3 之前显式请求命中已集成目标的一律明确拒绝**（回滚 API 返回「已合并回滚未实现」），不自动改按 §9.1 执行——§9.1 的语义由编排层的 rollback_to 机制触发，显式请求不做隐式分流。

请求参数：`scope_id` + `checkpoint_id` + `client_op_id` + `expected_epoch`。同一 `client_op_id` 重复请求返回原结果；**同键携带不同目标/检查点返回冲突错误**；`expected_epoch` 不匹配拒绝并返回当前 epoch。

### 9.1 未合并节点回滚：异步动作/通知状态机

**为什么不能同步**：`driver/op` 是同步驱动调用，链路有三级上界——Web/应答通道 `OP_REPLY_TIMEOUT_S=30s`（`core/run_coordinator.py`）→ 协调器 `_OP_DRIVER_WAIT_S=75s` → 驱动层 `OP_HANDLE_TIMEOUT_S=80s`（`plugin/run_driver.py`）；同步回滚会先撞 30s 应答上界，且驱动契约要求同步方法纯决策。

```mermaid
sequenceDiagram
    participant API as POST /driver/op
    participant GD as GraphDriver
    participant RC as RunCoordinator
    participant WS as 核心 workspace/checkpoint
    API->>GD: rollback op（handle_op：只登记）
    GD->>GD: 持久化 pending_rollback（client_op_id、expected_epoch、目标检查点）
    GD-->>API: 返回 operation_id（立即）
    GD->>RC: decide → AbandonScope 动作
    RC->>WS: 闸门内废弃目标作用域及后代工作区、scope_epoch+1（不回退集成线）
    WS-->>RC: ScopeAbandoned(scope_id, new_scope_epoch)
    RC-->>GD: 通知回投
    GD->>GD: 校验 epoch，plan_restore 计算并持久化失效计划（reset 集、gen+1、预算）
    GD->>RC: RestoreCommitted + PrepareScopeWorkspace（基线 = 当前集成头；首层另做 seed 物化；必要时重放 patch）
    WS-->>RC: ScopeWorkspacePrepared
    RC-->>GD: 通知 → oplog 收口、清除 pending_rollback
```

关键性质：

1. **严格局部**：只废弃目标作用域及其后代；失效集外作用域文件与状态零变化；集成线不动。新作用域从**当前**集成头重建——目标运行期间兄弟已集成的修改对新 attempt 可见（声明语义，验收 #25 固化）。
2. **scope epoch 递增**：旧 executor/子代理的迟到回执按 `(scope_id, scope_epoch)` 拒绝。
3. **幂等**：`client_op_id` + `expected_epoch`；崩溃后由 oplog 核对（§11）。
4. **职责分工**：核心做文件/作用域/epoch/对话恢复；Graph 在 `ScopeAbandoned` 后纯决策计算失效与新代。
5. **通用 `plan_restore(target, reason, expected_gen)`**：既有 `plan_rollback` 的前提是 `failed_node` 为 `failed` 且 gen 匹配（服务验收失败自动回滚）；手动回滚、超时后 stopped 节点、子代理回滚都不满足——新函数承担全部回滚计划计算（reset 集、新代、回滚边、预算），既有 `plan_rollback` 成为其调用方之一；`expected_gen` 不匹配返回 None。`plan_restore` 必须保留动态子图特例（§9.1.1）。
6. **暂停期推进（D17）**：节点回滚链（未合并、已合并、批量）不依赖 resume——Run 暂停时协调器在暂停轮跑「维护 decide」：登记态请求照常发出废弃/回退动作，工作区回执照常落账；维护 decide 只消费回滚链回执（`ScopeAbandoned`、`IntegrationLineRetracted`、`WorkspaceActionFailed`），成员事件与不属于回滚链的回执仍滞留到 resume 后处理，也不调度、不复位成员、不评估终局。维护 decide 只在驱动确认暂停语境后运行（PAUSED 控制已送达，或重启恢复时按持久化状态恢复），置档与控制送达之间的窗口里驱动会按运行态调度。Run 保持暂停直到外部 resume，任一步失败时 Run 仍是暂停态、操作置 failed 留因，不会出现「只回滚了一半的 Run 在跑」。图状态在暂停期落账后保持 paused（有失败节点保持 failed）。**链未落账的显式未合并目标不被调度**：链的废弃动作进行中目标若被调度（他者把它重排为 pending），重试路径的欠账清理会抢先废弃同一作用域、链自己的废弃按代次失败；目标须等切片落账（映射已清）后再由常规调度起步。子代理回滚链（§9.3）的绑定步会创建活会话，与暂停态冲突，不在暂停期推进——仍按「请求 → resume → 轮询」消费（§18 第 9 条）。
7. **完成判据分两态**：运行中完成 = 目标新工作区就绪（或编排终态化）；暂停态完成 = 编排落账完成（旧写入已停止、旧作用域已废弃或集成线已回退、失效任务已重置到新代、旧 session 绑定已解除、状态已持久化），新工作区在 resume 后节点起步时自当前集成头建立。回执以 `rebuild` 字段区分：`ready`（新工作区已就绪）、`deferred`（暂停态完成，工作区待 resume 后建立，建立后回写为 `ready`）、`terminalized`（目标被编排终态化，无新工作区）。两态下「succeeded」都表示回滚本身已完成，外部据此刻决定 resume。

### 9.1.1 动态子图（generator）目标的回滚特例

动态子图是架构层已确认的现实（`docs/ARCHITECTURE.md` 崩溃恢复：「子图节点按归档代恢复」；graph 插件 `driver/scheduler.py::plan_rollback`/`apply_rollback` 已实现本特例，`plan_restore` 必须原样保留，否则按 §9.1 公式字面实现会把 generator 一并打回 pending、触发子图重新生成——语义错误）。

**适用条件**：target 是动态子图节点（`state.subgraph_parent(target)` 非空；归属按 `subgraph_node_ids` 显式判定，不靠节点 id 中的 `:` 推断）。

**语义**（与现码对齐）：

1. reset 集 = `descendants(target) ∪ {target}`，另加父 generator——generator 计入 reset 集并与其他节点共用同一新回滚代（`new_gen`），但**立即置回 `passed`：不重新编排、不重新生成子图**。
2. generator 已生成的子图**不废弃**（废弃清单排除 `parent_gen_node`）；reset 集中**其他** generator 节点的旧子图照常废弃（重新生成才能合并新拓扑）。
3. 回滚边记在 generator 上：`(parent_gen_node, old_parent_gen) → (parent_gen_node, new_gen)`，而不是默认的 `(failed_node, failed_gen) → (target, new_gen)`。
4. 主图下游（descendants 内）一起 reset；子图重跑通过后这些下游重新运行。

**作用域树映射**：generator 没有新 attempt——其作用域与已集成成果（含已合并子图节点的集成）保留，仅子图目标节点及其后代的作用域被废弃并从当前集成头重建。这与「未合并回滚不动集成线」一致：generator 的产物既已集成，自然包含在新基线中。

### 9.2 已合并节点回滚（选择性保留：换序重放，D3）

失效集按**基线谱系**计算而非线上位置：已集成写者的 `integration_base_commit` 祖先链含目标的集成提交 → 失效重跑；不含 → 保留，其集成 diff 按原集成序重放到回退后的线上（安全性论证与边界见 §9.2.1）。同一异步状态机，核心动作为 `RestoreScope`（根作用域，回退集成线到目标 `integration_commit`）+ 保留者重放 + 逐失效作用域 `AbandonScope`（**先校验后 reset，拒绝发生在任何改动之前**）：

```text
PREPARED(expected_root_head, expected_root_epoch)
→ [闸门] 暂停所有活动写者
→ 复核当前 root_integration_head / root_epoch 与 PREPARED 一致；不一致 → 停止并报告分叉
→ 复核根检出排空后仍干净（闸门外校验与静止之间到达的写入会被 reset 丢弃，不得静默吞掉）；脏 → 停止，先经集成落账再回退
→ 校验 reset 目标（目标 scope_start 检查点记录的 integration_commit）：
  ① 已在宿主登记；② 属于当前集成线；③ 是当前 root_integration_head 的祖先；
  ④ 树内不含 writer_local 路径变更。任一不满足 → 停止报告分叉，绝不 reset
  （空集成目标免②–④：线上无集成提交可撤）
→ 计算失效集：谱系含目标集成提交的已集成作用域 + 基于失效基线的活动写者
→ reset 到该 integration_commit → 按原集成序重放保留者 diff（构造性干净，§9.2.1）
  → GIT_WRITTEN(actual_root_head) → root_epoch+1（线不动时不推进）
→ 失效集作用域废弃（scope_epoch+1）；保留者作用域不动
  （其分支/worktree/检查点引用自有分支提交，不受线提交重写影响）
→ ScopeRestored 通知 → Graph 失效集任务重跑、保留者不重跑 → 新代重建 → oplog 收口
```

旧 root epoch 的完成回执、集成请求、回滚请求一律拒绝（换序省的是重跑，不是代次纪律）。子代理修改已合并进父作用域后的回滚向上传播：组检查点恢复使父分支回退；若已集成到根，按本节语义继续传播。各路径策略按 §6.2 恢复（checkpointed 随检查点、rebuildable 重跑、shared_* 回收租约、external 脚本核对）。

**空集成作用域**（验收通过但未改动 merge 路径文件、集成线上没有集成提交）不阻塞回退，也不引入多余线动作：作为回退目标时无集成提交可撤——不参与回退点与谱系基准、免线位置与区间校验，直接进失效集废弃重建；目标集全部为空集成时回退点即当前集成头，线与根检出不动，root epoch 不推进（根代次只随线动：线不动时活动写者基线仍属当前代次，其集成照常受理，不因旧代次被拒）。作为保留者时线上无成果可重放，原样保留。保留者重放集为「最晚一条集成提交严格晚于回退点」的作用域——回退点之前的集成原样在线，不重放、不重复落提交；同作用域多次集成、回退点落在两次集成之间时按最晚一条判定（最早一条已不代表线上现状，撤下的是后一条）。空集成判定须以作用域分支对建区基线在集成路径上确无变更核对：分支仍带集成路径变更而线上无集成提交时显式拒绝，不静默按空集成跳过（提交信息前缀解析错位时真实改动不得留在线上）。

### 9.2.1 换序重放的安全性论证与边界

典型场景：并行写者 A、B 从同一基线 H0 各自建区，A 先过验收先集成；回滚已集成的 A 时保留 B——由于集成顺序本来就是任意串行化点（谁先过验收谁先集成），换序重放 B 是安全的。论证分三层：

1. **B 的被验证产物与 A 物理无关**：B 的 worktree 从 H0 检出，从未包含 A 的内容（可见性不变量：作用域只见建区时的树）；B 的 verifier 签收的就是 `H0 + diff(B)` 这个状态。
2. **重放后的线恰好就是 B 被验证的状态**：重建线 = reset 到 H0 → 应用 `diff(H0, B.head)`——diff 套在 B 自己的基线上必然干净（构造性，非运气），且结果树（merge 路径集）逐字节等于 B 的 worktree 终态，即当初验收通过的内容。
3. **收敛性**：A′ 从新头（含 B）重建后若改了与 B 相同的文件，集成时走 merge-tree 三方合并（base = A′ 的基线）——不相交 hunk 的三方合并内容可交换（先 A 后 B 与先 B 后 A 同结果）；不可交换的事件对（delete/modify、add/add 不同内容、类型/模式互换等）在第一遍 B 集成时已被 §8.1 两档冲突检测挡掉——能出现在已集成线里的组合都是可交换组合。

机械澄清：git 里「换序」不是移动提交对象（SHA 由父与内容决定，换父必换 SHA），实际为 reset 到 H0 + 重放 B 的 diff 生成新提交——B 的线提交 SHA 必变，`root_integration_head` 更新；B 自己的分支、worktree、检查点行不受任何影响（它们引用的是 B 自己的分支提交，不是线提交）。

**一般情形（保留者基线早于回退点）**：上面第 2 层只对「B 与 A 同基线、回退点 = 该基线」成立。保留判据放宽为「B 的基线谱系不含 A 的集成提交」后，B 的基线 H_B 可能严格早于回退点 T（= A 的建区基线）。此时重放是把 `diff(H_B, B.head)` 以 H_B 为三方基、套在 T 上，等价于「去掉 A 之后把 B 原来的集成重做一遍」：

- 结果树一般**不等于** B 的 worktree 终态，而是 `T + diff(H_B, B.head)`——B 的产出叠在回退后的线上（线含 B 未见的其他保留者成果），这是预期语义。
- 重放**可能冲突**。B 原集成之所以干净，可能是某个现在被失效的写者的修改掩盖或吸收了碰撞（反例：z 把某行 foo→baz；a 基线含 z，把该行改回 foo；b 基线早于 z，把该行 foo→qux——b 集成时三方基为 foo、线上为 foo，干净合并为 qux；回滚 a 后重放 b，三方基 foo、线上 baz、b 为 qux，冲突）。线历史本身并不保证「去掉任一写者后其余写者仍可重放」。
- 冲突时**零改动拒绝**：新线先在对象库内构造，任一重放步冲突即在任何引用移动之前抛错——线头、根检出、根代次、作用域记录全部不变，操作意图当场放弃，同操作号可重试，之后其他集成照常。
- 调用方的两条出路：把冲突的保留者一并纳入回滚目标（回退点前移到更早的基线，冲突写者随之失效、不再重放；已验证可行），或者放弃本次回滚改为从头运行。错误信息点名冲突的保留者作用域与冲突路径。

边界（换序不适用 / 救不了）：

| 情形 | 说明 |
|---|---|
| 保留判据 | 不是「同 commit」，精确判据是「B 的基线谱系（`integration_base_commit`  ancestry）不含 A 的集成提交」；同基线只是特例，一般情形见上 |
| B 的 DAG 下游 D（已跑） | D 建区晚于 A 集成 → 基线树含 A → 无法证明未消费过 A → 仍要重跑；换序只救基线谱系不含 A 的写者，不沿 DAG 往下传递 |
| root_epoch | 照样 +1：语义基线变了，旧 epoch 的回执/集成/回滚请求照旧拒绝——换序省的是重跑，不是代次纪律 |
| 多个保留者 | 按原集成顺序重放（顺序本身任意，取原序最忠实，冲突检查序列可复现） |
| B 尚未集成 | 不涉及换序——那是未合并回滚（§9.1），线不动，B 之后正常集成即可 |
| 语义纠缠但文本干净 | 不存在：B 的 worktree 里没有 A 的内容，B 不可能引用 A 新增的函数/文件；「文本干净但语义依赖 A」的状态在 B 的验证环境里组装不出来 |

schema 已就绪：谱系判据的数据源 `integration_base_commit` 已冻结在账本（§7），无需预留字段。

### 9.3 子代理级回滚（Graph 与单 session 共用）

> main 暂不落地：子代理级回滚不进 main，本节保留为设计记录。

```mermaid
sequenceDiagram
    participant API as 回滚 API（异步 op）
    participant GD as 编排层
    participant RC as RunCoordinator
    participant WS as 核心 workspace/checkpoint/restore
    API->>GD: rollback op（只登记，返回 operation_id）
    GD->>GD: 持久化 pending_rollback
    GD->>RC: decide → RestoreScope 动作
    RC->>WS: 父作用域闸门：reset 到 dispatch_group_start（撤回该组全部副作用）；
    Note over RC,WS: scope_epoch+1；后代子作用域废弃；<br/>准备对话恢复数据（message 级截断 + seed），不启动新 session
    WS-->>RC: ScopeRestored
    RC-->>GD: 通知回投
    GD->>GD: plan_restore 计算并持久化节点失效、新 gen/epoch、待绑定身份
    GD->>RC: RestoreCommitted + 绑定指令
    RC->>WS: 创建并绑定恢复 session（绑定 run/作用域/新 epoch；cwd = 父作用域工作区）
    WS-->>RC: 绑定完成（首轮信号「请继续你之前的工作。」）
    RC-->>GD: 通知 → oplog 收口 → 允许 resume
```

**定序保证**：新 session 在编排层持久化失效状态（新 gen/epoch、待绑定身份）之前不得创建——否则中途崩溃会出现「新 session/旧节点状态/已恢复文件」三者不一致。核心 saga 先备好恢复数据，编排层确认 `RestoreCommitted` 后才创建并绑定；单 session 复用同一 saga，宿主自任编排确认方。

**失效范围**：恢复到组检查点撤回该点之后全部内容——父 agent 后续写入、组内及之后所有子代理/写文件工具的修改及其集成。已集成到更上层时按 §9.2 传播。

**恢复后的派发语义**：首轮信号提供**从检查点自然续跑**，不承诺确定性重派。需要确定性重跑同一子代理时启用 `replay_dispatch`（宿主在组检查点保存原始 task 调用参数，恢复时重放；默认关闭）。**replay_dispatch 仅允许单 task、无其他副作用的 dispatch group**——多副作用组回滚会撤回整组，只重放目标 task 会缺输入（如「A 生成输入 → B 消费」），请求时校验并明确拒绝；多副作用组用自然续跑。

已知边界：孙代理不打点，最小恢复粒度是直接子代派发前。

### 9.4 批量节点回滚（单请求多目标）

> 2026-11-25 增补（决策见 ADR-0001 补充决策 D10–D13）。一次回滚请求携带多个节点目标，未合并与已合并目标混合支持；受理原子、重叠自动归并、单 operation 整体追踪。子代理级目标不在批量范围：targets 的 `scope_id`/`checkpoint_id` 必须对应节点主写者作用域及其 `scope_start` 检查点，传入子代理作用域或 `before_child` 组检查点即拒绝（子代理回滚走 `rollback_subagent`）。

**请求形态**：`rollback_nodes` op——`targets: [{node_id, scope_id?, expected_epoch, checkpoint_id?}, ...]`、请求级 `expected_root_epoch`（含已合并目标时必填）、`client_op_id`、`reason`。幂等键仍为 `client_op_id`：同键重放返回原操作记录与当前状态；同键携带不同目标集或参数返回冲突错误（参数比较按原始请求，不做归并后比较）。已合并目标的 `checkpoint_id` 约束与单目标链一致：须为本作用域的 `scope_start` 行，缺省取 `{scope}:scope_start:e{epoch}`。

**受理面（全量校验，任一不合格整体拒绝、零改动）**：

1. traceback 未开启 → 拒绝。
2. 幂等重放检查先于一切在册性校验（对齐 §9.1）。
3. 每目标：节点存在；有在册作用域（无有效检查点拒绝）；`scope_id`/`expected_epoch` 与当前映射匹配；任一目标为 passed 时请求必须携带合法 `expected_root_epoch`。
4. 重叠归并（归并结果记操作记录 `merged_from`，可审计）：
   - 未合并目标间：`v ∈ descendants(u) ∪ {u}`（回滚祖先已隐含重置后代）→ v 归并入 u。
   - 跨桶 DAG 包含：已合并目标 `v ∈ descendants(u) ∪ {u}`（u 未合并）同样归并入 u——`run_on_failure` 下游可以在祖先 failed 时通过验收并集成，单目标回滚 u 的 reset 集本就含 v（§9.1），拒绝会造成「拆开多次单目标请求能成功、合成一次批量请求被拒」的语义倒退。归并的语义后果：v 从「已合并回退」（撤集成线）改判为「未合并编排语义」——其集成成果保留在集成线、随 u 的新 attempt 基线重跑（ADR-0001 D12；batch(u, v) ≡ rollback(u)，而非 rollback(u) + rollback_integrated(v)）。
   - 已合并目标间：目标 j 的建区基线谱系含目标 i 的集成提交（单回滚 i 时 j 本就在失效集）→ j 归并入 i 的随动失效。
   - 归并只处理包含关系；reset 集相交但互不包含（兄弟目标共享下游）合法，失效集取并集。
   - 受理面 handle_op 纯决策不做 git 谱系查询（且并发集成会使受理时的预测过期）：跨桶谱系吸收（未合并目标的基线谱系含某已合并目标的集成提交、将被回退连带失效）不在受理时预测，由回退回执的实际失效清单补记（见执行链）。
5. 归并后分类：已合并桶（passed）与未合并桶；显式目标全部被归并时按归并后集合照常执行。

**执行链（单 operation，相位整体推进）**：

```text
pending →（decide 推进，全量复核映射/代次/root epoch，任一目标已变化 → 整操作 failed，零改动）
→ retracting（已合并桶非空；无已合并桶时跳过本相位与谱系失效落账）：
  集成线回退到 T = 线上有集成提交的各已合并目标建区基线在首父链上的最早者
  （空集成目标不参与；目标集全部为空集成时 T 即当前集成头，线与根检出不动）；
  待撤回集 = 谱系归并后的已合并目标作用域；失效集 = {待撤回目标} ∪ 基线谱系含任一
  待撤回集成提交的写者（§9.2 先校验后 reset 与原子推进不变）
→ 回退回执当场落账谱系失效计划（通知消费段、先于本轮调度）：预分配共享 new_gen 记入
  操作记录、停失效节点的活动会话、失效节点回 pending 并清工作区映射；回执实际失效清单中
  被连带失效的显式未合并目标补记 merged_from（其物理废弃已被回退完成、编排失效由
  本计划覆盖）；原计划过期（expected_gen 被他者回滚推进、计算返回 None）时仍按回执
  实际失效清单以新鲜代次落一次最终失效，随后操作置 failed——物理后果必须反映到编排
→ abandoning：对其余显式未合并目标逐个 AbandonScope（同轮发出、回执计数）
→ 每张 ScopeAbandoned 回执到达即落该目标的计划切片（回执增量落账；切片 reset 集 =
  该目标 plan_restore reset 集，扣除已落账节点；共用预分配 new_gen，单调性核验见下）
→ 最后一张切片落账后 RestoreCommitted
→ rebuilding：归并后全部显式目标达到「新工作区就绪 ∨ 编排终态化（skipped/failed）」→ succeeded
```

**暂停期推进与完成判据**：批量链同 §9.1 第 6、7 条——暂停轮维护 decide 推进登记态，回退与废弃回执照常落账（回执即落账不因 Run 暂停而止）；暂停态下全部显式目标账已落即完成（`rebuild = deferred`），resume 后节点起步时自回退后的集成头建区。

**范围与还原语义（D19，与外部接口约定的核对）**：外部控制方给出 `nodes`，OpsBot 的 reset 集是请求集的闭包再加谱系连带——DAG 后代、父 generator、已合并目标的基线谱系连带（D3、D12），并且互相包含的目标自动归并（D12）。范围不由请求集原样决定：worktree 模型下谱系连带只有 OpsBot 能算（判据是作用域建区基线与目标集成提交的 git 祖先关系，主图依赖算不出来），不扩会把消费过被回滚产物的写者留在集成线上。是否还原文件由目标状态决定，请求里的 `checkpoint_id` 只校验、不选模式：已合并目标回退集成线、未合并目标废弃工作区后在当前集成头重建；没有「只重置编排、不动文件」的模式（验收失败回滚的 `rollback_to` 是内部路径，§9）。外部控制方的核对方式是「回执与请求核对」：`reset` 等于请求集即按请求原样执行，不等则按回执的实际范围决定继续还是放弃。

**回执（D18）**：操作记录的对外视图（受理应答与状态查询共用）携带可核对字段，`nodes_rollback` 事件同步携带：

| 字段 | 含义 |
|---|---|
| `reset` | 实际重置到新代的节点（请求集的闭包与谱系连带；批量链为各切片 reset 集的并集），编排终态化的目标也在列 |
| `discarded` | 被丢弃的旧子图节点，按 generator 分组 `{generator: [子节点…]}`（子图节点目标的父 generator 不废弃子图，§9.1.1，不在列） |
| `restored` | 逐原始请求目标的实际还原方式：已合并目标 `{mode: "retract_line", to: 回退点提交}`；未合并目标 `{mode: "rebuild_on_head", to: 新工作区的建区集成基线}`，暂停态完成时 `to` 为空、工作区建立后回写；DAG 归并时并入未合并祖先的已合并后代 `{mode: "kept_on_line", to: null}`（集成成果保留在集成线、节点随祖先重跑；若被谱系连带失效则改记 `retract_line`） |
| `line_retracted_to` / `preserved` | 含已合并目标时：回退点提交、被重放的保留者作用域；不含已合并目标时为空 |
| `new_gen` / `new_root_epoch` | 新回滚代 / 新根代次（根代次只随线动） |
| `rebuild` | 完成形态：`ready` / `deferred`（暂停态完成，工作区待 resume 后建立）/ `terminalized`；未完成为空 |

受理应答里 `reset` / `discarded` / `restored` 为空，落账后填入；同键重放返回原记录的当前内容。

**回执即落账（与单目标链的对齐）**：单目标链的失效计划在回执的通知消费段落账、先于本轮调度，物理变更与编排失效之间没有调度轮次；批量链统一为「每张回执都有对应的编排落账，回执的实际清单是事实源」——回退回执当场落谱系失效计划，每张废弃回执当场落该目标切片。若等全部物理步骤完成才统一落账，回执与计划之间会插入拿着过期 GraphState 的调度轮（失效节点映射指向已删除作用域、活动会话无人停）；且部分物理成功、后续逻辑失败时，「作用域已物理废弃、编排从未失效」的目标会掉进缝里——其状态从未被 reset 成 pending，重试欠账清理（节点重新起步才触发）救不回它。**本原则不因操作终态而止**：同轮发出的废弃动作由协调器逐动作独立执行、互不因兄弟失败中止，其成功回执晚于操作置 failed 到达时仍按本节照常落账（含切片单调性核验）；操作终态只门控是否发起新动作与 rebuilding 判定，不门控回执落账。

**执行期逻辑失败（非崩溃）语义**：回退失败或被拒 → 零改动（§9.2 先校验后 reset），操作置 failed；回退成功后谱系失效计划落账过期 → 按回执实际失效清单以新鲜代次落最终失效，随后操作置 failed；某个废弃动作逻辑失败（如代次已被他者改变）→ 已落账切片不回撤（物理与编排一致）、失败目标保持原状（其作用域未被动过），操作置 failed 留因。任何分支都不留「物理先进、编排滞后」的半个现场——失败塌缩到最大一致前缀由回执增量落账自然成立。

**代次与记账**：预分配共享 new_gen 在谱系失效计划首次落账时分配（= 当时 `max_gen()+1`）并记入操作记录，后续切片复用；无已合并桶时不预分配，首张废弃回执的切片落账时新鲜分配。切片落账前做单调性核验（`reset_rollback` 无条件赋代，单调性由落账前核验保证，不依赖 store 侧守卫）：切片 reset 集内任一节点当前代次 ≥ 预分配代 → 不再使用预分配代——目标自身已被他者回滚推进（已 reset 到新代、映射已清）的切片跳过落账并记入操作记录（其编排失效已被他者计划覆盖、作用域已被本链物理废弃，两侧一致）；其余情形该切片以新鲜代次落账并在操作记录标注。**代次单调（§3.1 不变量 4）优先于「全部目标共用同一代」**。root epoch 随线动 +1（目标集全为空集成、线不动时不推进，活动写者基线仍属当前代次）；各失效作用域 scope epoch 各自 +1；回滚边与预算按各显式目标分别记（`(target, old_gen) → (target, new_gen)`，手动/超时回滚的触发节点即目标自身）。

**动态子图（generator）批量交互**（§9.1.1 特例的推广）：

- 批量失效计划的计算约定为「集合并 + 单代赋值」：先按 §9.1/§9.1.1 规则逐目标算 reset 集（含父 generator 归属）取并集，再统一赋共享 new_gen，不逐目标各自赋代；并发交错下的切片改代是单调性核验的例外（见上）。
- 同一 generator 下多个子图节点目标：父 generator 进 reset 集一次、共享 new_gen、编排后立即置回 passed、其子图不废弃；generator 上的回滚边只记一条 `(G, old_parent_gen) → (G, new_gen)`，各显式子图目标仍各记自身回滚边。
- generator 自身为未合并显式目标时按 §9.1 通则处理（reset 集 = descendants ∪ 自身，无父 generator 特例），逐目标计算并集天然覆盖。
- 显式目标含 generator（passed，已合并桶）+ 其子图节点（未合并，基线谱系必含该 generator 的集成提交）：子图目标按跨桶谱系归并随动失效。

**崩溃恢复**：任意相位崩溃退登记态重发，链内动作号稳定（`rb-retract-<seq>` / `rb-abandon-<seq>-<idx>`），核心侧同操作号幂等缓存作后备，不产生二次回退或重复废弃（§11 三态核对不变）；已落账的失效计划随驱动状态快照持久化，恢复后不重复落账。

**与单目标 op 的关系**：`rollback_node`/`rollback_integrated` 保留原语义与消费面；`rollback_nodes` 为新 op，targets 长度为 1 时与对应单目标链语义等价。rebuilding 收尾的「编排终态化」分支同时是对单目标链存量边（目标被失败传播置 skipped 后操作悬挂在 rebuilding）的对齐修复，单目标链同步受益。

## 10. 派发屏障：`before_subagent_dispatch`

> main 暂不落地：派发屏障与组仲裁不进 main，本章保留为设计记录。

### 10.1 为什么现有拦截器不够

opencode 驱动通过 400ms 轮询 session DB 发现子会话：拦截器触发时子代理可能已执行甚至写文件。claude SDK 的 SubagentStart 是进程内 hook，时序更接近派发点，但两者都未承诺「子代理启动前 + 可注入 cwd」。

### 10.2 屏障内顺序

调用链（屏障内一切 I/O 经宿主执行，hook 不直写核心）：

```text
Driver hook（⑤ 副作用分类：Write/Edit/Bash/task 派发意图，副作用尚未发生）
→ Session host 发起屏障请求（带 dispatch_anchor 草稿与分类结果）
→ [Graph] RunCoordinator 排入动作队列：GraphDriver 先持久化编排状态版本（PersistDriverState）
  [单 session] 会话宿主自任编排确认方，先持久化会话账本版本
→ 宿主执行核心动作：Gate 冻结 → Repository 提交/建区 → Checkpoint 落账
→ 发布组/子检查点 → 返回（task：子代理工作区 cwd；写工具：放行）
→ runtime 才允许创建/启动子代理 / 执行该写工具
```

- **有界等待**：窗口与 `background_drain_timeout_s` 同界；父正阻塞在该调用上（组屏障常态）不可延迟，超时按 §3.2 以 `fault.scope_quiesce_failed` 收口，不让 hook 挂死。
- **不阻塞决策循环**：屏障请求作为独立动作进入协调器队列，与 `decide()` 串行调度，不在 `decide()` 内做屏障 I/O。
- **崩溃恢复**：屏障中途崩溃由 §11 saga 判据补齐或废弃该次派发；子代理绝不在检查点发布前启动。

屏障内顺序：

```text
首个副作用派发（建组）：
② 父作用域进入闸门（会话静止结构性成立，后台进程尽力排空）
③ 固化编排状态版本与 dispatch_anchor（编排状态先于文件 commit）
④ 提交父作用域当前文件态（含未提交修改）——dispatch_group_start.commit（组恢复点，不可变）
⑤ 发布组检查点（成功才继续）
⑥ task：从组恢复点建子代理工作区，返回 cwd → 启动；写工具：放行（修改落父分支，后续闸门提交）
⑦ 子代理启动后回填 child_session_map

同 message 后续副作用派发（入组）：不重建组、不移动组恢复点；提交父文件态得
child_base_commit（可前进，含组内前序成果）；task 从 child_base_commit 建区，
检查点行记录 child_base_commit 与 dispatch_group_id；回填 child_session_map
```

先提交父态再建子区，保证子作用域基线不漏父的未提交修改；编排状态固化在文件 commit 之前，与 §6.3 一致；回滚恢复永远回到组恢复点，`child_base_commit` 仅用于建区与 saga 补账。

子代理自身的工具调用不进父作用域的组仲裁——其写入落在自己的工作区、随组检查点恢复一并废弃，最小恢复粒度是直接子代派发前（与 §9.3 已知边界一致）。

### 10.3 Runtime 能力矩阵与落地路线（D7）

| 能力 | 用途 | 缺失时严格模式行为 |
|---|---|---|
| ① task 派发意图前置拦截 | task 前的组仲裁与子代理前置屏障 | 不提供子代理级回滚（fail-closed） |
| ② 子代理 cwd 注入 | writer 子代理物理隔离 | **拒绝启动 writer 子代理**（无 cwd 注入时隔离本身不成立） |
| ③ 父作用域本地静止 | 闸门成立 | 延迟集成到可达边界；仍不可保证时拒绝 writer 子代理 |
| ④ pre-dispatch 对话锚点 | 恢复父对话 | 不提供严格子代理回滚 |
| ⑤ 副作用工具前置拦截 + message 级组仲裁 | 组检查点先于 message 内全部副作用 | 不提供严格子代理回滚；`one_side_effect_per_message` 同依赖 |

| runtime | ① | ② | ③ | ④ | ⑤ | 结论 |
|---|---|---|---|---|---|---|
| claude SDK | 近似（进程内 hook，时序待核验） | 待核验 | 待核验 | 可形成 | 钩子面已有（PreToolUse），全覆盖与时序待核验 | 核验通过前按「不支持」处理 |
| opencode | 无（DB 轮询） | 无 | 部分 | 部分 | 无 | 当前不支持；严格模式拒绝 writer 子代理 |

⑤ 不是 ① 的隐含条件：即便 ① 具备，⑤ 未核验前不提供 dispatch_group 一致性承诺。**节点级回滚不受影响的准确条件**：该节点 executor 是唯一写者（不派发 writer 子代理，或其派发都被严格模式拒绝）。

**双轨落地**：路线 A 推动上游（opencode pre-spawn hook + per-subagent cwd；claude SDK 核验时序）与路线 B（宿主接管 task 工具，先做可行性 spike，不进第一版主线）并行；第一版 claude SDK 路径先行，opencode 上 writer 子代理 fail-closed。compat 模式（显式选择）沿用现有拦截器打点，检查点标注 `late_barrier`，UI/API 明示「恢复点可能含子代理早期写入」，不作严格回滚依据。

## 11. 崩溃恢复：三阶段 saga

Git 与 SQLite 无法原子提交；所有多步操作纳入统一 oplog。提交前哈希不可预知，故分三阶段：

```text
PREPARED(expected_old_head)          # 意图落盘：精确旧头、两层 epoch、元数据、client_op_id
→ Git commit                          # message 内嵌 client_op_id 与操作元数据
→ GIT_WRITTEN(actual_new_head)        # 提交成功后立即持久化实际新头（先于一切落账）
→ SQLite / checkpoint / Graph 落账 → COMMITTED
```

恢复规则（**绝不自动 reset**）：

| 实测状态 | 恢复动作 |
|---|---|
| HEAD == expected parent head | 操作未生效：可安全重试或放弃 |
| HEAD == GIT_WRITTEN 记录的 actual new head | 只补账，不再重放操作本身（引用推进已是事实；例外：集成线回退的根检出幂等重同步，见各操作要点） |
| 崩溃在 commit 后、GIT_WRITTEN 前 | 核对预期 ref 上的提交：`parent == expected_old_head` 且 message 中 `client_op_id` **唯一匹配** → 补记新头继续落账；不能唯一确认 → 停止报告分叉 |
| 其他任意值（含 HEAD 已前进到后续合法提交） | **停止自动恢复并报告分叉**——回退会删除后续合法成果，禁止 |

各操作的步骤链与恢复要点：建区（有意图无 scope → 清理半成品——工作树与本次创建的分支，旧代次分支保留）；检查点（==new head → 补行；未记 new head → 判据核验；否则检查点不存在）；集成（同三态判据）；集成线回退（须同时精确匹配 root head 与 epoch 且目标通过 §9.2 校验才补账；补账先把根检出幂等重同步到已生效新头——引用推进与检出同步是两步，停在中间态时不重同步会让下一次根侧状态提交把旧线内容当未提交变化落回线上）；会话替换（绑定匹配 → 补齐，否则废弃该 session）。操作 id = `client_op_id`，全链路透传。

**重建触发**：树配置随全新建树落盘到树目录（先于私有仓根引用）。树不在内存时，不携带配置的工作区动作（废弃、回退）、产物读取与作用域查询按盘上配置重建；run 已无运行时（终态）或盘上没有树配置（未开启工作区隔离）时不重建，按各自语义收尾。建树按运行时互斥：建树窗口里并发到场的重建者等待后直接取到已登记的树，只建一次。

**作用域记录核对**（工作区树运行时不在位时的重建）：

1. **读表**：从 `scopes` 表读出该树的全部行（§7）装入作用域记录——状态、两层代次、工作区引用、双基线与属主取自行，根代次取自根行；闸门状态归 `running`。装载校验恰好一个根、父子引用闭合且全部行自根可达——环或根外游离行会让遍历静默漏行甚至挂死，显式失败、不装载。
2. **对操作日志**：挂起操作按上表三态在其所在的引用上核对（建区的新头在新作用域分支、集成在父作用域引用、集成线回退在集成线），分叉即停。核对通过（操作已生效）后把操作的记录变更补到行上，再完成操作收尾：

   | 操作 | 记录变更 |
   |---|---|
   | 建区 | 只做操作收尾，不补行：半成品作用域不进作用域记录，由编排层重发建区 |
   | 集成 | 该作用域转 `integrated` |
   | 组检查点恢复（main 暂不落地） | 目标作用域代次 +1 并保持 `active`，其后代各自废弃换代 |
   | 集成线回退 | 根检出幂等重同步到已生效新头，根代次 +1（线未动则不推进），失效作用域各自废弃换代 |

   意图未生效的操作直接放弃，行不动。补账幂等：行已是后果形态时跳过。
3. **对盘上事实**：`active` 与 `awaiting_integration` 的作用域，工作区目录与分支必须在，不在即作用域损坏，显式失败、不做推断回落；`integrated`、`released`、`discarded`、`conflicted` 的行，工作区在不在盘都不改状态，其中 `released` 与 `discarded` 的行若工作区仍在盘（记录已落表、工作区移除未完成的崩溃窗口），按账移除工作区、分支保留。

单会话宿主接入时有一个窄例外：私有仓目录已在而根 seed 引用未落（`git init` 之前或首次基线导入途中被杀）的半成品树不可能有任何作用域成果，清理后按全新建树。表里没有该树的根行而盘上有树配置，按建树未完成显式失败，报错说明原因；不迁移、不推断。检查点行不在此重建，仍由检查点记录承载：claims 从检查点行的声明列复登记；活动派发组是进程内状态，不恢复，恢复后的首个副作用开新组（main 暂不落地：main 不产生组检查点恢复操作，遗留的挂起恢复操作按所在引用无法定位显式失败）。

## 12. Agent 自行执行 Git 命令的约束

防御三层（协作式定位，非对抗性边界，D8）：

1. **拦截（只防误操作）**：有 pre-tool-use 拦截处禁 git 写命令、放行只读命令。黑名单不是安全边界（脚本/绝对路径/直写 `.git` 均可绕过），只降低误操作概率。
2. **精确核验**：每次检查点/集成前核验——作用域分支当前 `HEAD == 宿主记录的 expected_head`；worktree `.git` 指针与建区记录一致；私有仓 refs 命名空间无未登记 ref。不一致 → 作用域损坏 fault，fail-fast。（`merge-base == 基线` 不能证明分支未移动，不足为据。）
3. **审计**：merge-path diff 即审计证据；被禁命令的执行记审计事件。

检查点提交一律由宿主在私有仓 `scope/*` refs 上执行，不用用户仓、不触发用户 hooks。

## 13. 主代码与插件的边界

1. 回溯是通用执行语义：作用域、检查点、恢复由 `core/` 提供，随 traceback 开关生效。
2. 核心与编排插件解耦：核心只认作用域；Graph 语义经不透明引用与通用动作/通知表达；架构门禁加双向规则。
3. 迁移期插件经 PluginServices/SDK 端口调用核心能力（不 import `core`）；若端口暴露成本过高，插件保留内部实现至退役时一次性切换——不为迁移新增架构债务。
4. **`agent_traceback` 插件在全部开发完成且测试通过后才退役删除**：退役前需先把对话恢复、文件预览、清理逻辑（reaper）迁移并回归通过；`file_provenance` 不在删除范围。（main 暂不落地：插件保留，snapshot 模式与子代理级对话恢复仍由插件提供。）

允许「最坏情况重写」：模块整体搬运 + 公有 API 重建；与统一模型冲突时直接在 `core/restore` 重写。

5. **快照代能力退役（2026-11-27 修订）**：SnapshotEngine 的快照模式、历史检查点兼容读取、快照代检查点重放与 `import-db`（外部 session db 文件重建）不再保留。旧 `checkpoints` 表的唯一在册写入方是 `import-db`（运行会话只写 `scope_checkpoints`），删除后读取与重放面只剩读取已退役插件时代的存量数据，且两仓均无调用方；上述能力连同其 CoreAPI 方法、工作区代检查点预览面与 fork 目录回收链一并删除。单 session 回溯只保留工作区模式（作用域树 + 子代理级回滚，§9.3）。（main 暂不落地：`agent_traceback` 插件保留，snapshot 模式仍由插件提供。）

## 14. 与 RSI 闭环的衔接

RSI 侧需要同步的小改动：适配器映射新增 `fault.workspace_conflict`、`fault.scope_quiesce_failed`（与超时同级停止信号）；回滚 API 为异步，RSI 轮询 operation_id 状态（或订阅事件）至完成；候选 patch 应用目标仍是工作流源码仓，触及工作目录资产时在新基线重放。一轮修复涉及多个失效节点时，可一次 `rollback_nodes` 请求批量回滚（§9.4），仍按单 operation_id 轮询；受理原子性与重叠归并规则见 §9.4。

**修复后的继续序列**：pause → patch → `reload_run_definition` → `rollback_nodes`(op) → 轮询 operation 至 `succeeded`（或 `failed`）→ 核对回执 → resume。回滚在暂停期推进并完成（§9.1 第 6、7 条），Run 全程保持暂停；操作 `failed` 时 Run 仍是暂停态、现场按「最大一致前缀」结束，RSI 据错误决定重试、换目标或从头运行，不得带着半个现场 resume。核对内容（§9.4 回执表）：`reset` 与请求集核对（不等则按实际范围决定）、`discarded` 是 generator 的旧子节点、`restored` 逐目标写明还原方式、`new_gen` 前进。

**换图与回滚是两步**：`reload_run_definition` 同步返回换装结果，`rollback_nodes` 异步。两步之间没有整体原子性，失败语义如下——换图被拒：Run 保持原定义与暂停态，零改动，重载幂等可重试；换图成功、回滚受理被拒（如代次不符、目标无在册作用域）：Run 暂停中新定义已生效、节点未动，换图没有单独的撤销手段，RSI 可修正参数重发回滚，或把源文件改回再重载一次；两步都受理、回滚执行失败：见上。两步都是 Run 暂停期内发生，任何失败都不会让 Run 带着半个现场运行；合并为单 op 的接口形态待与外部控制方约定（含 #17、#18）一并评审后另定。

**运行中事件的检查点引用**：traceback 开启时，`node_history` 的 `running` 事件携带 `checkpoint: {kind: "git", ref}`，`ref` 即该次尝试所用作用域的 `scope_start` 检查点标识（`{scope_id}:scope_start:e{epoch}`，可直接作为回滚请求的 `checkpoint_id`）；同一节点重试时作用域换代、`ref` 不同；暂停后复用会话的续跑不是新尝试，不产生新检查点、`ref` 不变。未开启 traceback 或节点尚未建区的事件不带该字段。

fix-findings 案例在本模型下的行为：

| 案例要素 | 形态 |
|---|---|
| `$WORK_DIR/op/build/` 旧打包产物 | `writer_local + rebuildable`（确定性重建脚本 + 验收；无法保证则改 `checkpointed`） |
| 节点超时 → 回滚 → resume | §9.1 异步状态机（第一版验证路径） |
| CANN/GEIR 探测读外部安装 | `external`：固定脚本重建核对 |
| 上游与 fix-findings 并行写 `CODE_REVIEW.md` | claims 预检（`claims.enforce` 开启时）拒绝；默认只登记，集成时按 §8.1 档位判定：`git_merge` 档三方合并干净即放行、真冲突才报错；`strict` 档路径集命中即拒绝 |

## 15. 配置面

```yaml
traceback:
  enabled: true                  # 总开关：不开则无检查点、回滚 API 明确拒绝
  mode: workspace                # workspace（默认，严格） | snapshot_compatible（仅历史读取/离线导入）
  on_no_dispatch_barrier: fail   # fail（默认）| compat_late_barrier（显式弱化）
  workspace:
    root: ""
    retain_after_merge: false
    history_import: off          # off（默认，D6）| readonly
    conflict_policy: git_merge   # git_merge（默认，D9）：三方合并干净即放行、真冲突报错
                                 # | strict：路径集重叠即 fault.workspace_conflict
    manifest:
      merge: []
      writer_local: ["**/build/**", "**/__pycache__/**", "**/*.log"]
      shared_readonly: []
      shared_exclusive: []
      external: []
      sparse: []
      rebuild_scripts:           # rebuildable 必须给出脚本+验收，缺省按 checkpointed
        "op/build/**": {cmd: "tools/rebuild-op-build.sh", verify: "tools/verify-op-build.sh"}
    gate:
      background_drain_timeout_s: 60
  claims:
    enforce: false
```

D2 与 D5 是固定行为、不设配置项：无法安全建区一律 fail-fast 拒绝（无降级档）；单 session 终态三方同步（基线 = 启动时导入的 seed 快照）——原目录与基线一致时同步完整终态（含 agent 的删除生效）；基线之外的用户新增文件不触碰，终态要写回的基线外路径若原目录已有任何盘上事实（用户独立创建的同名文件/目录/符号链接），或其任一祖先目录位被非目录盘上事实占用（文件/符号链接——占位既撞 mkdir，符号链接还会把写回穿透到链接目标），同样按冲突停止覆盖、不静默替换；原目录有外部变化则停止覆盖、按路径报告冲突并保留托管终态；原目录 `.git` 与保留路径不参与同步。基线内指向目录的符号链接是合法条目，类型判断不跟随链接（否则含目录符号链接的工程恒被误判外部变化）；基线内文件写回后保持原权限位，不随检出的默认位放宽（仅改权限而内容未变的变更不写回，§18 第 15 条）；收尾结论落定后 cwd 还原为接入时配置的原文。

节点级：`writes: [glob...]`。子代理级：`workspace: writer（默认）| reader`。

运行时查询：`GET /api/v1/runs/{id}/scopes`、`GET /api/v1/runs/{id}/checkpoints`；回滚走 `POST /api/v1/runs/{id}/driver/op`（异步返回 operation_id；状态经 `GET .../operations/{id}` 或事件）。HTTP 路由住控制台发行包（本仓侧只到 `api/run_api.py` 的 CoreAPI 方法层，控制台路由 PR 开在控制台仓）。snapshot 兼容模式配置在插件退役前继续由插件配置承载。

## 16. 失败模式与风险

| # | 风险 | 缓解 |
|---|---|---|
| 1 | 多步操作中途崩溃 | §11 oplog：意图先行、精确前后值匹配、启动核对 |
| 2 | 磁盘膨胀（多工作区各带 build） | 对象库共享；writer_local 不进集成线；默认释放；GC reaper |
| 3 | opencode 无屏障与 cwd 注入（上游依赖） | 能力矩阵 fail-closed；claude SDK 先行；路线 A/B 并行 |
| 4 | 闸门层③后台进程不可静止 | 父未阻塞延迟到可达边界；父阻塞有界收口 `fault.scope_quiesce_failed`，不成等待环 |
| 5 | git 版本差异（merge-tree ≥2.38、worktree ≥2.5） | 版本探测；低版本 scratch worktree 试合并；不满足 fail-fast |
| 6 | 嵌套 git 仓/子模块 | manifest 归 `writer_local:copy` 或 `shared_readonly`；无法表达 fail-fast |
| 7 | 工作流脚本 `$WORK_DIR` 绝对路径 | 注入 `WORKSPACE_DIR`；`WORK_DIR` 对写者指向其工作区；迁移指南 |
| 8 | 基线过期（长单元运行期间父集成） | 接受冻结视图；不自动 rebase |
| 9 | 同一 root 被两个 Run 使用 | 目录级 Run 独占锁 |
| 10 | 用户手动改根检出 | 集成前 `git status` 对账，脏检出告警并阻断 |
| 11 | agent 破坏 git refs | §12 精确核验兜底，不一致即作用域损坏 fault |
| 12 | 恢复会话行为漂移 | 透明重放不变量；真实案例验收 |
| 13 | rebuildable 脚本不确定 | §6.2 铁律：无确定性脚本+验收即按 checkpointed |
| 14 | 单 session 原目录运行期不变（D5 行为变更） | live view 端点；文档明示；不可接受则回 D5 重新决策 |
| 15 | 私有仓单基线无历史（D6） | `history_import: readonly` 可选 |
| 16 | 大仓检出耗时 | sparse；作用域复用；对象库预热 |
| 17 | 运行期原目录被外部修改，终态同步覆盖用户数据 | §15 三方同步：有变化停止覆盖、报告冲突路径、保留托管终态 |
| 18 | 协作式隔离被对抗性用法突破 | D8 非安全边界；审计 + 对账发现异常；对抗性需求另立 OS/沙箱强化项 |
| 19 | 构建产物全入 Git 成本超标 | §4 量化 spike 前置；超标路径改 rebuildable 或 reflink/内容寻址仓 |
| 20 | inherit_from 绑定复杂度与误用 | 四要素闭环 + 路径集不相交硬检；第一版只做单上游绑定 |
| 21 | 双基线字段误用 | §6.2 职责分离；§8.1/§9.2 强制 integration_base/integration_commit；验收 #31/#32 兜底 |
| 22 | `git_merge` 档合并结果未经验收（调用方与被调方各改一半，语义冲突运行期才暴露） | 关键路径改 `strict` 档或开 `claims.enforce` 预检；集成审计留痕（merge-path diff）支撑事后归因 |

## 17. 验收标准与测试

### 17.1 关键验收清单

1. **隔离**：双单元并行写不相交路径互不可见；集成后父树含双方产出。
2. **冲突（两档）**：`git_merge` 档同文件不相交 hunk 并行写自动合并放行、真实合并冲突拒绝；`strict` 档 §8.1 全部路径事件对均拒绝；载荷含路径与双方身份。
3. **闸门**：操作期间父作用域静止（结构性断言 + 后台排空注入测试）；不可静止时按父是否阻塞分支处理；绝不在活动脏工作区合并。
4. **集成定序**：验收通过 → `awaiting_integration` → 集成成功才 `passed`；冲突时未通过。
5. **路径策略四组合**（§6.2 表）行为正确；缺脚本的 rebuildable 自动按 checkpointed。
6. **未合并节点回滚（异步）**：op 返回 operation_id；文件/账本/会话三态一致；scope epoch+1、旧回执被拒；失效集外零变化；重复请求幂等。
7. **已合并回滚**：root epoch+1；旧 root epoch 请求被拒；谱系失效集正确（基线谱系不含目标的写者保留不重跑、含目标的失效重跑）；各路径策略按 §6.2 恢复。
8. **子代理回滚**：dispatch_anchor 截断 + 组检查点文件恢复（同点）+ 绑定原 Run/作用域/新 epoch；失效范围 = 组检查点之后全部。
9. **屏障能力矩阵**：无 cwd 注入 runtime 上 writer 子代理被拒绝启动；compat 模式标注 `late_barrier`。
10. **幂等键**：同 `client_op_id` 返回原结果；`expected_epoch` 不匹配拒绝；合法新请求不误吞。
11. **崩溃恢复**：五类操作崩溃注入全部按精确匹配补齐/回退；「HEAD 已变化但不匹配」不误判。
12. **基线完整性**：含未提交/未跟踪/用户 `.git` 的目录建区基线逐字节一致；用户仓未改；根目录无 OpsBot git 元数据；`history_import: readonly` 时原历史可读。
13. **Git 核验**：agent 自行 commit/移动 ref 后精确核验报作用域损坏。
14. **既有行为不回退**：已作废（2026-11-27）——单 session 离线重放、`import-db` 与历史快照兼容读取随快照代能力退役删除，见 §13 第 5 条。
15. **单 session 可见性（D5）**：运行期原目录保持基线；live view 反映当前态；终态同步正确（回滚后终态以最终 epoch 为准）。
16. **分叉不误删**：HEAD 已前进到后续合法提交时停止并报告分叉，绝不 reset。
17. **子代理回滚定序**：新 session 在 Graph 新代状态持久化之前不得启动（崩溃注入验证）。
18. **托管指针保护**：托管 worktree 恢复后 `.git` 仍指向原私有仓与正确 scope；终态同步不触碰原目录 `.git`。
19. **首层种子继承**：首层节点能从 `root_seed_checkpoint` 继承并恢复 `writer_local + checkpointed` 初始产物；集成线不含这些路径。
20. **message 级截断**：不产生孤儿 task 文本；当前 message 未完整持久化时回退到上一完整 message 边界。
21. **终态同步 CAS**：原目录被外部修改时终态同步不覆盖，报告冲突路径并保留托管终态。
22. **executor→verifier 闸门**：后台写进程未静止前 verifier 不得启动；子代理结果先集成后交付。
23. **dispatch_group 一致性**：同 message 中 task A 已集成、回滚 task B 时，A 的修改随组检查点一并撤回，续跑后 A 不重复执行。
24. **组内非 task 副作用**：task 前的写文件工具调用恢复后不重复产生副作用。
25. **未合并回滚基线语义**：兄弟已集成时新 attempt 从含兄弟成果的当前集成头启动（redo on latest integration head）。
26. **首层物化 reset**：物化（scope_base_commit）后回滚 reset，物化产物仍完整存在。
27. **commit 后、新 HEAD 落账前崩溃**：按 parent + client_op_id 判据唯一确认则补记，不唯一则停止报告分叉；不误判、不 reset。
28. **闸门失败不无限等待**：父阻塞在 task result 上时按 `fault.scope_quiesce_failed` 有界收口。
29. **终态三方同步**：agent 删除基线文件后同步生效；基线外用户新增文件不误删；用户独立创建且与终态同路径的内容（文件/目录/符号链接）、以及祖先目录位被用户占用的终态新增路径，按冲突停止覆盖、不静默替换；外部变化时停止并报告冲突路径。
30. **幂等键参数冲突**：同 `client_op_id` 携带不同目标/检查点返回冲突错误，不返回旧结果。
31. **双基线不误报**：writer 修改 writer_local 路径、父树无变化时不误报 `fault.workspace_conflict`；父子各写各自 writer_local 副本同样不误报。
32. **已合并回滚目标合法**：reset 目标必须是当前 root_integration_head 的祖先且不含 writer_local；非法目标拒绝后根 HEAD、根工作树、root epoch、Graph 状态均不变（校验先于一切改动）。
33. **组检查点先于全部副作用**：Write/Bash 先于 task 时组检查点仍在 message 首个副作用之前。
34. **组恢复点不可变**：后续派发 `child_base_commit` 前进，`dispatch_group_start.commit` 不变；恢复统一回组恢复点。
35. **多副作用组禁止只重放目标 task**：此类 `replay_dispatch` 请求拒绝执行并返回明确错误。
36. **inherit_from 分层解析**：YAML 逻辑声明经 Graph 解析为当前有效三元组；上游已回滚/废弃时解析拒绝；三元组随建区请求记账可审计。
37. **动态子图回滚特例**：target 为子图节点时，父 generator 进新回滚代但立即置回 `passed`、不重新编排、其子图不废弃；回滚边记在 generator 上；主图下游随子图重跑通过后重新运行。
38. **验收失败回滚不撤文件**：`rollback_to` 目标必已集成（§9）；回滚按 §9.1 编排语义执行，集成线不变、目标既有集成成果保留为新 attempt 基线，不触发 §9.2 集成线回退。
39. **批量原子受理**：任一目标不合格（存在性/epoch/scope/检查点不符、缺 `expected_root_epoch`、混入子代理级目标）整体拒绝，文件/作用域记录/编排状态零改动。
40. **批量归并**：祖先覆盖后代（含 `run_on_failure` 促成的跨桶 DAG 包含）、谱系覆盖随动；归并结果（含回退回执补记的跨桶谱系吸收）入操作记录可审计；归并后执行与只传最浅目标集等价。
41. **批量混合执行顺序**：先集成线回退（原子推进）后未合并废弃重建；回执即落账——谱系失效计划在回退回执当场落账、每张废弃回执当场落切片，均先于本轮调度（无过期调度轮、无「物理已废弃编排未失效」的缝隙目标）；**迟到成功回执在操作已置 failed 后仍照常落账**（终态只门控新动作发起与 rebuilding 判定）；重建基线 = 回退后的集成头（含保留者重放成果）；被回退连带失效的未合并目标补记 `merged_from`、不重复物理废弃、编排失效不丢失；废弃动作逻辑失败时已落账切片不回撤、失败目标原状、操作置 failed 留因。
42. **批量幂等与代次纪律**：单 operation 同键重放返回原记录、同键异参冲突；默认全部目标共用预分配新回滚代；切片落账单调性核验生效——reset 集内代次不低于预分配代时改用新鲜代次或跳过（目标已被他者推进），不发生代次回退与归档键碰撞；旧 scope/root epoch 请求拒绝。
43. **批量崩溃恢复**：各相位崩溃注入后重发稳定动作号幂等收尾，无二次回退、无重复废弃、失效计划不重复落账。
44. **批量 generator 交互**：同一 generator 下多个子图目标时父 generator 只进一次 reset 集、共享新回滚代、立即置回 passed 且子图不废弃、generator 回滚边只记一条；generator（已合并桶）与其子图节点（未合并）混合时子图目标经谱系归并随动失效。
45. **批量 rebuilding 终态收尾**：目标被编排终态化（skipped/failed）而无新工作区时按终态收尾记入操作记录，操作不悬挂；单目标链同一边界对齐修复。
46. **批量并发交错防护**：批量链进行期间他者回滚推进目标代次时——阶段一（谱系失效）计划过期按回执实际失效清单以新鲜代次收尾落账后操作置 failed；阶段二切片按单调性核验跳过或改代，失效覆盖不丢、不重。
47. **空集成不阻塞回退**：已通过但未改动文件的作用域作为回退目标时不因线上无集成提交被拒（直接进失效集废弃换代、不参与回退点与谱系基准、免线位置校验），作为保留者时不因无集成序被拒（原样保留不重放）；目标集全部为空集成时线与根检出不动、root epoch 不推进；保留者重放集为最晚一条集成提交严格晚于回退点者（同作用域多次集成取最晚判定），回退点之前的集成不重复落提交；线上无集成提交的作用域（目标与保留者两处）须以分支对建区基线在集成路径上无变更核对，分支带变更时显式拒绝。
48. **暂停期推进回滚链**：暂停的 Run 上请求回滚，不 resume 即推进至完成；Run 状态与图状态保持 paused、节点不出生；恢复后目标自当前集成头重建并通过。换图新增的依赖被回滚产物的节点不得在回滚落账前起步；agent 目标的旧会话不得在回滚执行前被续跑。
49. **暂停期回滚失败保持暂停**：回滚链动作在暂停期失败时操作置 failed、Run 仍暂停、现场零改动或按最大一致前缀结束，不出现运行中的半回滚 Run。
50. **回执可核对**：三类节点回滚链的操作视图携带 `reset`（实际重置集）、`discarded`（按 generator 分组的旧子图节点）、`restored`（逐目标还原方式）、`line_retracted_to` / `preserved`、`rebuild`；暂停态完成为 `deferred`，工作区建立后回写 `ready`；运行中事件的 `running` 事件数据带 `checkpoint` 引用且重试后变化。
51. **换序重放冲突零改动**：保留者基线早于回退点的现场重放冲突时按零改动拒绝、错误点名冲突保留者与路径、操作意图当场放弃（同操作号可重试）、之后其他集成照常；把冲突保留者一并纳入目标即可成功。
52. **树换代检查点卫生**：旧代检查点行不跨代残留——synced 会话收尾时记录行随树一并回收，重激活按新基线重建树后 `list_checkpoints` 只含当代行；树目录已不在而记录行仍在时（如目录被外部删除、回收中断），全新建树前把同根旧代检查点行与作用域记录行一并清掉。
54. **残留清理不触碰 Graph run 的工作区树**：与登记会话树同住一个 `scopes/` 目录的 run 树，无论树龄多久，清理一轮后目录与记录行原样；只有登记在册、会话已消失且超 TTL 的会话树被回收。
55. **写回不误判、不放宽**：基线含指向目录的符号链接的工程，原目录无外部变化时终态正常写回；内容变过的基线文件写回后权限位不变（如 0600 仍是 0600）；收尾后 cwd 与接入时配置的写法逐字相同（符号链接路径不被解析成真实路径）。
56. **半成品树自愈**：首次基线导入途中被杀（私有仓目录已在、根 seed 引用未落）的会话树，下次接入时清理重建并正常工作，无需删除会话。

### 17.2 测试层次

| 层 | 内容 | 位置 |
|---|---|---|
| 单元 | worktree CRUD、闸门、两档冲突判定（strict 全事件对、git_merge 可合并性）、按路径集成树、四组合、claims、两层 epoch 幂等、saga 崩溃恢复、dispatch_anchor、组仲裁、message 级截断、replay 限制、终态三方同步 | `packages/kernel/kernel_tests/workspace/`、`packages/kernel/kernel_tests/checkpoints/` |
| 架构门禁 | 无受保护成员字符串访问；core 不 import 插件/Graph；插件不 import core | `tests/architecture/` |
| 集成 | fake_driver 双节点并行/冲突/回滚全链路；异步回滚时序；屏障 fail-closed；闸门降级 | `packages/plugins/graph/tests/`、`packages/kernel/kernel_tests/integration/` |
| e2e | fix-findings 全链路；真实子代理回滚案例（claude SDK） | `tests/e2e/` + 服务器实验 |

## 18. 开放问题

1. opencode 上游屏障与 cwd 注入的排期；路线 B（宿主接管 task 工具）spike 结论决定第一版严格子代理能力覆盖面。
2. 闸门层③通用性：是否需要工作流声明后台写者清单，待真实案例。
3. verifier 是否需要独立作用域（当前与 executor 共用），留待案例。
4. bash 进程节点的集成语义：实现时确认 `StartProcess` 与 `StartSession` 共用工作区注入。
5. 跨 Run/Session 的检查点保留策略：与现有快照 TTL 对齐还是独立配置。run 平面工作区树的磁盘回收与「被外部引用的检查点不被淘汰」都挂在此项。
6. RSI 修复 patch 与基线的自动 rebase：扩展到工作目录资产时需定义重放规则。
7. `file_provenance` 的角色细化：路径集 diff 已提供归属，是否只保留声明核对 + 人审审计。
8. 单 session live view 的形态（只读快照 vs 流式）；D5 终态同步语义的第三方工具接受度。
9. **子代理回滚链的暂停期推进**：§9.1 第 6 条只覆盖节点回滚链。子代理回滚的绑定步创建活会话，与暂停态冲突；要让「回滚完成后 resume」对子代理回滚也成立，需把绑定步拆成「恢复数据备好 → resume 门 → 创建会话」，并把 §9.3 序列图的定序保证改写到门两侧。待设计。
10. **新 Run 从别的 Run 的检查点起跑**（外部约定 #17）：`POST /api/v1/runs` 增 `restore: {run_id, checkpoint}`，回应带 `restored: {checkpoint, excluded}`。worktree 模型下的切入点是主写者作用域的 `scope_base_commit`（含物化路径的完整树）作为还原源、`excluded` 对应清单里的可重建/外部/共享类路径；依赖第 5 条的检查点保留策略与读取接口。待设计。
11. **按阶段累计活跃时间**（外部约定 #18）：阶段成员为 generator 加当前代全部子节点，暂停与排队不计，超限发 `budget_exceeded` 事件（`when: running / passed`）。积木已有节点级时钟（按 `(run, node, gen)` 记账），缺阶段成员聚合、`when` 语义、事件名与数据，以及把预算作为 Run 创建参数。待设计。
12. **换图与回滚合并为单 op**：外部约定要求 `rollback { nodes, checkpoint, program_path }` 一次受理。两步都是驱动内纯状态变更、在同一 op 通道串行执行，受理原子可达；接口形态待与第 10、11 条一并评审。
13. **`strict` 档路径集预检的漏判**：预检比的是写者对建区基线的净 diff；并发写者 z 与 b 改同一行、z 先集成、后到的 a（基线含 z）把该行改回基线内容、b 再集成时路径集不相交而被放行，线上是未经任何人验收的组合。ADR D9「并发单元不得修改同一文件」在 `strict` 档的硬保证在此形态下不成立。修法方向是按集成提交逐个比对路径集而不是比净 diff，属设计变更。
14. **工作区就绪前的节点状态窗口**：节点在 `_start_node` 里先于工作区就绪置 running，`/state` 的节点状态与「是否已有检查点」之间有窗口；运行中事件的 `checkpoint` 引用以建区回执后的派发时点为准，不受影响。
15. **单会话工作区模式的已知限制（2026-12-04 记录，另开 PR）**：①终态写回非原子、重试不幂等——应用途中失败（只读目录、磁盘满、进程被杀）会在原目录留下半更新，下次收尾把工具自己已写回的路径判为外部变化；②重启恢复只认集成线——同步被拒后同进程续跑的第二轮改动、集成提交前崩溃的那一轮，在守护进程重启后的接入中被丢弃；终态滞留（崩溃于收尾前）的会话重启后没有收尾复评；③删除会话与进行中的写回竞态——写回超过运行时排空超时（5s）时删除会话会连根删树，终态丢失且原目录可能半写；④写回窗口内的 resume / play / restart 请求被静默丢弃（旧运行时任务未结束即返回，重试可恢复）；⑤大小写不敏感文件系统上仅改大小写的改名恒判冲突；仅改权限位（内容未变）的变更不写回；⑥与 breather 接力的组合未定义——接替会话以 `cwd=旧会话 cwd` 建配置且不继承 `traceback`。
