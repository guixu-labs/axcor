# 内核可执行规范与基线同步设计

## 状态

- 设计阶段：已确认关键评审决策，等待批准后施工
- 作用范围：`packages/kernel/kernel_tests/`、内核公开约定、`docs/ARCHITECTURE.md`、仓根架构门禁

## 关键决策

1. 推广策略：Run 平面优先迁移存量测试；所有新增或修改的内核测试与行为变更立即适用新标准，不做全仓一次性推广。
2. 需求与回归登记：采用棘轮策略，历史项不强制一次性补齐。
3. HTTP 接口分工：OpenAPI 管结构，manifest 管语义。
4. 行为等价豁免：通过 GitHub PR 标签 `test-sync: behavior-neutral` 执行。
5. 后续扩展：SQLite schema 快照、coverage 与 mutation testing 均不进入本施工目标。
6. 旧测试治理不引入 `test_debt`；过时测试在相关行为变更 PR 中直接维护、迁移、替换或删除。

## 背景

当前内核已有较强的结构门禁：架构文档约定、Import Linter、测试树归属、内核 HTTP 接口约定清单与全量 pytest。但行为变更的同步主要依赖人工记忆，缺少可追踪的映射。

实际测试形态也反映出这个问题：

1. 内核测试约 5 万行，只有少数文件复用本地 helper；大量装配代码直接住在 `test_*.py` 中。
2. Run 平面已有局部共享雏形（`_run_plane_stubs.py` 中的 `StubBus`、`StubPool`、`PoolFactsMixin`），但 `FakeSO`、`FakeDriver`、`Harness` 仍住在 `test_run_coordinator.py`；多个 Run 平面测试只能横向导入测试文件，HTTP 平面还存在同形 stub 拷贝。
3. 生产私有符号导入和 `monkeypatch.setattr` 数量较多。新测试倾向绕过公开接口重新搭桩，旧测试则随实现细节变化而过时。
4. HTTP 接口约定已有单一事实源与文档生成机制，但尚未推广到 OpenAPI 结构面、需求行为、事件语义和测试资产复用。

## 目标

本设计融合两个主题：**Executable Spec** 与 **Snapshot / Approval Testing**。

Executable Spec 把需求与历史缺陷回归登记为机器可读事实源，并让测试通过治理层与需求 ID 显式绑定可执行行为；Snapshot / Approval Testing 把可自动生成的结构面固化为提交基线，文档由基线渲染，漂移由 CI 拦截。

1. 内核行为变更能在 PR 最终状态中强制触发对应的测试、接口或文档更新。
2. 新测试优先复用共享测试台架，不再从零搭建同类环境。
3. 旧测试在相关行为变更 PR 中直接维护、迁移、替换或删除。
4. OpenAPI 继续作为 HTTP 结构化接口事实源；manifest 只治理 OpenAPI 表达不了的接口语义。
5. 机器可生成的文档必须由单一来源生成，并用测试拦截漂移。
6. 行为期望不由当前实现自动生成，避免测试变成自我确认。

## 非目标

1. 不追求全仓一次性补齐需求 ID；从高风险生命周期链路开始。
2. 不自动改写测试断言或验收期望。
3. 不把所有私有函数测试一刀切禁止；实现级测试允许存在，但不作为共享资产。
4. 不把 coverage 或 mutation testing 纳入当前施工；二者仅作为后续可选扩展。
5. 不把 SQLite schema 快照纳入当前施工；它仅作为 OpenAPI 基线稳定后的候选扩展。
6. 不做配置 schema 快照、CLI help 快照、Pydantic model JSON schema 快照、Run/Session 全事件序列快照或 Driver 全量输出快照。
7. 不改变内核公开 API 的兼容策略；本设计只补同步与治理机制。

## 测试分层与标记

治理层回答“测试锁定什么承诺、如何维护”；执行范围回答“通过多长的真实链路运行”。`e2e` 属于执行范围标记，不是治理层：contract、scenario、implementation、regression 都可能通过 E2E 方式运行。测试目录回答文件归属、运行位置和局部组织；pytest 层标记回答维护策略。不得按目录批量推导层，也不做全仓一次性逐用例分类。

| 层 | 职责 | 输入面 | 稳定性要求 |
|---|---|---|---|
| Contract | 固定公开接口与事件约定 | CoreAPI、HTTP 路由、SSE、稳定数据结构 | 必须绑定文档与清单；只允许公开入口 |
| Scenario | 固定 Run/Session/Driver 生命周期行为 | 共享测试台架、CoreAPI | 必须绑定需求 ID；实现细节变化不应导致测试重写 |
| Implementation | 固定局部算法或解析逻辑 | 公有函数优先，必要时私有函数 | 允许随重构删除或迁移，不得被其他测试导入 |
| Regression | 固定历史缺陷与真实故障形态 | fixture、离线 gateway、live 测试 | 默认高价值；须记录缺陷来源、触发条件与期望行为，live 与 offline 分离 |
| Unclassified | 存量测试尚未治理分类；由缺少治理层标记隐式表示 | 无 | 仅限棘轮冻结的存量用例；nodeid 基线只减不增 |

治理层固定为 4 个长期标记：`contract`、`scenario`、`implementation`、`regression`。未声明治理层标记即为隐式 `unclassified` 状态，不注册 pytest marker、不显式书写。治理层规则只适用于内核行为测试；仓库工具测试默认不参与，只有当工具本身暴露稳定 CLI 或公开行为时，才按 `contract` 或 `scenario` 归类。

层标记规则：

1. 新增内核行为测试必须声明一个治理层标记；`tooling/` 中的仓库工具测试不要求。
2. 修改内核行为测试时必须确认或修正治理层标记；修改仓库工具测试时不要求。
3. 存量测试可以保持隐式 `unclassified`，不得按目录批量补标记。
4. 架构门禁生成测试 inventory 并冻结 `unclassified` 的 nodeid 基线，只允许删除，不允许新增。
5. 一个测试只能有一个治理层标记；`slow`、`integration`、`e2e`、`live_llm` 等运行属性标记可以并存。
6. `contract` 与 `scenario` 必须绑定 `kind: requirement` 的 ID；`regression` 必须绑定 `kind: regression` 的 ID；`implementation` 可选绑定。
7. `e2e` 只表示执行范围，不改变治理层，也不能单独替代治理层标记。

现有 `http`、`workspace`、`tooling` 等目录只作为位置参考，不作为分类结果。例如 HTTP 状态映射通常是 `contract`，HTTP 应用启动完成 fake run 更接近 `scenario`，router 挂载检查接近 `implementation`；workspace 的恢复与回退用例通常属于 `scenario`，ledger、oplog、scope tree 直测属于 `implementation`。具体归属必须读取用例语义后逐个确认。

测试文件只保留场景、输入构造与断言。跨用例共享的替身、装配器、断言器必须放入 `kernel_tests/support/` 或对应的局部 `_support.py`。

## 核心设计

### 1. Run 平面共享台架

新增 `packages/kernel/kernel_tests/support/run_plane.py`，把当前 `test_run_coordinator.py` 内的装配面迁出：

1. `FakeSO`
2. `FakeDriver`
3. `FakeFactory`
4. `RunPlaneHarness`
5. 常用成员结局与通知构造器

`unit/run_plane/_run_plane_stubs.py` 一并并入共享台架，迁移完成后删除该局部 stub 文件；`RunPlaneHarness` 与其依赖的 Stub 对象只保留这一处 Run 平面装配源。`http/_runs_api_stubs.py` 服务 HTTP 路由测试装配，不属于 Run 平面台架，后续由 HTTP 测试支撑专项处理。

`RunPlaneHarness` 的职责：

1. 创建临时 `RunStore` 与 `SessionRunAffiliationService`
2. 创建 `StubBus`、`FakeSO`
3. 注入 fake driver factory
4. 创建 `RunCoordinator`
5. 提供 `start_run()`、`await_terminal()`、`events()`、`members()` 等最小操作面

施工时保持原测试语义不变，先做纯迁移。阶段 1 一并迁移 `test_run_reload.py`、`test_run_identity.py` 等既有测试文件互导；`test_run_recovery.py` 的装配代码也迁移到共享台架，测试语义不变。

新增架构门禁：禁止 `test_*.py` 之间互相导入；共享代码只能从 support 文件导入。该规则用棘轮方式落地，先冻结既有违规，只减不增。

### 2. Executable Spec：需求覆盖追踪与变更提示

新增机器可读需求登记文件 `docs/requirements/kernel.yaml`，需求与历史缺陷回归共用该文件，用 `kind` 区分。初始只登记高风险行为：

1. Run 启动、恢复、取消、重试
2. Session 暂停、续跑、终态与停止语义
3. Reviewer 决策与反馈通道
4. Driver 事件、限流与错误映射
5. 内核 HTTP 接口与 SSE 事件

每条记录包含：

```yaml
id: RUN-RECOVERY-001
kind: requirement
title: 进程重启后恢复未终态 run
status: active
spec: docs/ARCHITECTURE.md#run-身份workflow-run-记账层
layer: scenario
```

历史缺陷回归记录在同一文件中：

```yaml
id: BUG-RUN-RECOVERY-001
kind: regression
title: 进程重启后未终态 run 被误判为 completed
status: active
source:
  type: issue
  reference: "https://example.invalid/issues/123"
affected_versions: "<=1.0.0"
trigger:
  - controller 重启时存在未终态 run
expected:
  - 重启后 run 不进入 completed
spec: docs/ARCHITECTURE.md#run-身份workflow-run-记账层
layer: regression
```

场景与接口测试通过 marker 声明归属：

```python
@pytest.mark.requirement("RUN-RECOVERY-001")
async def test_boot_recovers_unfinished_run():
    ...
```

需求登记文件是可提交、可 diff、可被文档与静态门禁引用的事实源。读取与格式校验用 Pydantic 模型实现：YAML 负责存储需求事实，Pydantic 负责字段类型、枚举值和加载错误信息，两者不是替代关系。

需求记录由 PR 手工登记，不从代码自动推断，也不自动生成测试。新增或修改公开行为时，开发者同步添加或更新 requirement 记录、`spec` 指向的文档和绑定该 ID 的测试；同一行为承诺演进时复用稳定 ID，新增独立行为使用新 ID。废弃行为须先迁移或删除对应测试、同步文档，再将记录状态改为 inactive。

新增架构门禁校验：

1. marker 中的需求 ID 必须存在且 `active`
2. active 需求至少绑定一个非 skip 测试
3. 需求引用的文档位置存在；`spec` 必须使用 Markdown 标题生成的完整 GitHub 标题标识，门禁按精确标识匹配，不做前缀匹配
4. 不允许测试引用已删除或 inactive 的需求
5. 登记文件没有孤儿记录
6. `contract` 与 `scenario` 测试必须绑定需求 ID，`regression` 测试必须绑定回归 ID
7. `kind: regression` 的记录必须有来源、触发条件、受影响版本和期望行为

该机制提供的是覆盖追踪与变更提示，不是语义自动同步。它能发现需求缺失、测试引用失效、文档位置失效和活跃需求没有非 skip 测试；不能判断新行为是否符合设计，也不能自动修改测试断言或文档语义。行为期望仍由设计评审、测试编写和人工更新驱动。

第一阶段采用棘轮：历史行为与历史缺陷不强制一次性登记，新增和修改的行为或回归测试必须绑定 ID。

### 3. Snapshot / Approval Testing：OpenAPI 与 manifest 分工

当前 `manifest.yaml` 手工登记路由方法、路径和状态码。路由注册的真实事实源是 FastAPI 应用；这会形成结构面双写，路由增删、路径改写或参数变更时可能出现代码已变而 manifest 未同步。自定义 YAML 也难以表达 query 参数、request body、response schema、必填字段和枚举等结构信息。

OpenAPI 是 HTTP 结构化接口事实源。快照只覆盖 HTTP 结构面，不覆盖运行时行为、事件副作用、错误文案或接口生命周期语义。引入动机是：

1. 结构面从 FastAPI 单一事实源导出，避免路径、方法、参数和 schema 与 manifest 重复维护
2. 提交 `packages/kernel/kernel_tests/contract/openapi.json` 快照后，任何未声明的结构变化都会被 CI 拦截
3. 直接使用 OpenAPI diff、客户端生成、mock server 与文档工具生态，不为 HTTP 结构面发明新的 schema 语言
4. 让 manifest 保持产品约定治理职责，而不是逐步演化成第二套 HTTP schema

OpenAPI 落地要求：

1. FastAPI 生成 OpenAPI schema
2. 快照只覆盖内核正式路由面，排除调试与临时路由
3. 接口测试比较当前生成结果与快照，失败时输出结构化 diff 摘要
4. 路径、方法、请求/响应 schema、参数结构不在 manifest 中重复维护
5. 快照生成器调用生产 `create_app()` 装配路由，不手写第二套路由表
6. 装配后为 `app.state.api` 注入最小 CoreAPI 桩，仅满足路由模型解析，不触发 lifespan
7. 插件 router 与调试路由不进入 OpenAPI 快照；只导出内核正式路由面
8. 导出前过滤 `$ref` 指向的临时对象，递归设置 schema key、路径、方法与响应码为稳定排序
9. JSON 使用固定缩进、UTF-8 与换行格式；排除 server URL、运行时端口等环境相关字段

`manifest.yaml` 只保留 OpenAPI 无法治理的产品约定语义：

1. stable / experimental / internal 分类
2. 必测状态码与错误行为
3. SSE 事件名
4. fault 事件词表
5. 事件 payload 顶层字段
6. 兼容性与废弃策略

OpenAPI 的边界同样明确：它能发现结构漂移，不能证明实现返回了正确结果，也不能表达接口生命周期策略。路由行为仍由接口测试驱动，stable/experimental/internal 仍由 manifest 显式治理。

文档生成流程：

1. OpenAPI 快照提供结构化接口表
2. manifest 提供分类、事件词与行为要求
3. 生成脚本合并渲染 `docs/api-contract.md`
4. 同步测试拦截生成结果与人读文档漂移

Snapshot / Approval Testing 边界：

1. 可进入快照的对象必须可由单一来源确定性生成，例如 OpenAPI 结构、manifest 渲染结果与人读文档。
2. 基线变化必须由开发者显式更新并提交；CI 只报告差异，不自动提交当前实现输出。
3. 快照只锁定结构或形态，不自动认定新输出正确；输出正确性仍由接口测试和人工评审判断。
4. 优先使用结构化基线；避免把完整业务对象或时间、路径、随机值直接写入快照。
5. 生成前对可选字段、路径、schema key、事件名做稳定排序，避免无行为变化的噪声。

### 4. 变更敏感同步门禁

新增 `scripts/check_kernel_test_sync.py`，在本地和 CI 中执行：

```bash
uv run python scripts/check_kernel_test_sync.py --base origin/main
```

门禁维护内核行为敏感路径映射：

| 生产路径 | 必须同步的面 |
|---|---|
| `api/http/routes/`、`api/*_api.py` | OpenAPI 快照、manifest、路由测试 |
| `core/run_coordinator.py`、`core/orchestrator.py`、`core/loop.py` | Run 场景测试或架构文档 |
| `core/reviewer*.py` | Reviewer 场景测试或规格文档 |
| `driver/*.py` | Driver 场景/实现测试与事件约定 |
| `event/`、`store/`、`transcript/` | 接口测试或事件文档 |
| `plugin/` SDK | 插件 SDK 接口测试或架构文档 |

当敏感生产路径变化时，PR 最终差异必须至少包含以下之一：

1. 对应测试路径或需求 ID 绑定测试变化
2. OpenAPI 快照、manifest、接口文档变化
3. 架构或规格文档变化

门禁从简单方案开始：只比较 merge-base 到 PR head 的最终差异，检查敏感路径是否伴随测试、OpenAPI 快照、manifest 或文档变化；暂不建立生产路径到需求 ID 的复杂影响链，也不把“旧测试过时”预设为高频问题。

纯格式化、重构、测试迁移可通过 `test-sync: behavior-neutral` 标签豁免；豁免必须写入 PR 描述并说明原因。CI 报告列出命中映射、缺失同步面和可用豁免，不输出无关文件的完整清单。CI 校验 PR 最终状态即可，不强制每个中间提交完整，也不新增 pre-push 检查。

### 5. 旧测试治理

历史测试先做价值评估，再决定维护、迁移、替换或删除。评估不得只看运行频率或最近是否失败：长期不失败可能是稳定行为测试，持续失败也可能是产品缺陷。

价值评估顺序：

1. 判断行为承诺：`contract` / `scenario` 锁定公开或用户可感知行为；`regression` 证明历史缺陷曾真实发生，默认高价值；`implementation` 只代表当前内部结构，重构后可迁移。
2. 核对来源：需求 ID、文档位置、历史缺陷或公开接口说明。无法追溯来源只表示待人工审阅，不直接判为低价值。
3. 检查耦合面：依赖生产私有符号、多次 `monkeypatch`、跨 `test_*.py` 导入或大量手写 mock，表示漂移风险高。
4. 评估断言有效性：优先验证最终状态或公开结果；只断言“某函数被调用”而没有结果验证的测试价值较低。
5. 权衡维护成本：高成本只有在锁定高价值行为时才合理；低成本低承诺测试可以后置处理。

价值矩阵：

| 维度 | 高 | 中 | 低 |
|---|---|---|---|
| 行为承诺 | contract / scenario / regression | — | implementation |
| 来源追踪 | 需求 ID、文档或缺陷来源明确 | 设计意图可推断 | 无可追溯来源 |
| 耦合面 | 使用公开入口 | 少量内部细节 | 大量私有符号和 patch |
| 断言有效性 | 验证最终状态或公开结果 | 验证关键中间态 | 只验证调用发生 |
| 维护成本 | 与行为价值匹配 | 可接受 | 高且无行为承诺 |

行为变更评审使用上述矩阵判断旧测试处置方式。确认过时或低价值时，应在同一 PR 内删除、迁移或替换；不引入 `test_debt`，避免把人工判断转化为长期维护的登记机制。

`regression` 测试默认视为高价值资产，尤其是用户在生产或真实使用中发现的缺陷。新增 regression 测试须记录缺陷来源（issue、PR 或事故报告）、触发条件、受影响版本和期望行为；删除或替换时必须说明缺陷已失效，或新的测试能以等价或更强断言覆盖同一故障。

### 6. 后续可选扩展：SQLite schema 快照

本节不属于当前施工目标；在 OpenAPI 基线与变更门禁稳定运行后再评估是否启用。

非 HTTP 结构基线仅评估 SQLite schema 快照。存储结构是 Run、Session、事件与工作区记录的持久化基础，列、索引、约束或 `user_version` 变化会直接影响恢复、删除、导出和迁移。测试从空库初始化到目标版本，导出规范化 schema 摘要：

1. `user_version`
2. 表、列、类型、约束
3. 索引
4. 触发器与视图（如有）

快照不含业务数据、时间戳、路径或随机值。生成器必须按表名、列名与索引名稳定排序；CI 比较当前 schema 摘要与提交基线，只报告差异，不自动更新。schema 快照发现结构漂移，不证明迁移后的数据行为正确，迁移语义仍由 storage 场景测试覆盖。

### 7. 后续可选扩展：覆盖与弱断言检测

本节不属于当前施工目标；在主体机制稳定运行后再评估是否启用。

第一阶段只引入按变更范围的 coverage 汇报：

1. CI 生成内核变更文件与相关测试的 coverage 摘要
2. 不设置全仓阈值
3. 只报告行为敏感路径是否有测试执行

第二阶段试点 mutation testing：

1. 仅对 PR 修改的内核模块运行
2. 优先 Run 恢复、Reviewer 判定、Driver 事件解析
3. 杀不掉 mutant 的测试列为弱断言候选
4. 不直接阻断合入，先产出报告与修复建议

## 质量指标

质量指标只做周期性观察，不作为合入门禁。施工前采集一次基线，之后每 4 周统计一次。指标分为“质量影响”和“门禁健康”：质量影响观察漂移拦截与覆盖缺口；门禁健康只确认机制没有失效，不用于证明质量提升。

质量影响指标：

| 指标 | 定义 | 目标 |
|---|---|---|
| 同步门禁有效拦截次数 | 敏感路径 PR 的同步检查初次失败，开发者随后补齐测试、OpenAPI、manifest 或文档并最终合入的次数 | 周期内发生且逐期可比 |
| OpenAPI 快照拦截次数 | contract 测试因当前 OpenAPI 与提交快照不一致而失败的 PR 次数 | 周期内发生且逐期可比 |
| 接口文档同步拦截次数 | OpenAPI / manifest / `docs/api-contract.md` 互锁测试失败的 PR 次数 | 周期内发生且逐期可比 |
| active requirement 无测试数 | 状态为 active 且没有非 skip 测试的 requirement 数 | 逐步下降 |

门禁健康项：

1. 新增测试治理标记覆盖率
2. 新增 `unclassified` 数
3. Run 平面新测试台架复用率
4. `test_*.py` 互导数
5. `contract` / `scenario` requirement 绑定缺失数

这些项在门禁生效后预期为 100% 或 0，只作为健康检查；若偏离预期，说明门禁或豁免流程失效，不作为质量提升证据。

统计与脚本化：

1. 新增脚本 `scripts/report_kernel_test_quality.py`，输出 Markdown 报告，例如 `docs/quality/kernel-test-sync-report.md`。
2. 施工前手动生成一次基线；之后每 4 周生成一次。首期只支持手动运行，后续可增加 GitHub Actions 定时任务；定时任务只产出 artifact，由维护者确认后提交报告。
3. PR / CI 数据采用增量窗口：统计 `merged_at` 落在报告期内的 PR，不回放全部历史 PR；PR 创建时间早于窗口也计入。未合入 PR 暂不计入，避免同一 PR 多次更新导致重复计数。
4. git diff / commit 分析提供基线变化、测试互导和台架引用趋势；比较范围从上一份报告对应的提交或时间边界开始。
5. AST 静态扫描提供治理层 marker、`requirement` marker、测试 nodeid 与 `unclassified` 基线，不依赖运行测试；这类仓库现状指标在每期 HEAD 上完整扫描。
6. GitHub Actions API 提供同步门禁和接口互锁测试的失败、失败原因分类与后续通过记录；失败原因须由脚本输出稳定 machine-readable 前缀。
7. GitHub PR API 提供变更文件与标签；只用明确分类字段或标签，不做语义猜测。
8. 报告只入仓，不加入 CI 阻断条件。

汇报结论按改善、无变化、恶化三分类，并记录数据来源和定义限制；不把测试行数、测试数量增长或门禁自身成功率作为质量目标。

## 施工计划

### 阶段 1：测试台架迁移

1. 新增 `kernel_tests/support/run_plane.py`
2. 迁移 `FakeSO`、`FakeDriver`、`FakeFactory`、`Harness`
3. `test_run_coordinator.py` 与既有横向导入旧 helper 的 Run 平面测试改为导入共享台架
4. 增加禁止测试文件互导的棘轮门禁
5. 运行 Run 平面相关测试与架构测试

### 阶段 2：需求覆盖追踪棘轮

1. 新增 `docs/requirements/kernel.yaml`
2. 注册 pytest `requirement` marker 与 4 个治理层 marker
3. 新增需求 ID 与测试映射门禁
4. 新增隐式 `unclassified` 测试 inventory 与 nodeid 基线
5. 先为 Run 恢复、取消、Session 停止语义绑定 ID
6. 在根 README 维护要求中说明 active requirement 必须随 PR 手动登记
7. 更新本设计文档状态与架构文档中的测试约定

### 阶段 3：OpenAPI 快照与文档生成

1. 新增 OpenAPI 快照与生成测试
2. 从 manifest 移除与 OpenAPI 重复的 schema 类信息，保留分类与行为约定
3. 调整 `docs/api-contract.md` 生成脚本
4. 更新接口测试，保证 OpenAPI、manifest、文档三方互锁

### 阶段 4：变更敏感门禁

1. 新增 `scripts/check_kernel_test_sync.py`
2. 登记行为敏感路径映射
3. 接入本地命令与 CI
4. 增加 behavior-neutral 豁免约定
5. 输出缺失同步面报告

## 影响文件

新增：

1. `packages/kernel/kernel_tests/support/run_plane.py`
2. `docs/requirements/kernel.yaml`
3. `packages/kernel/kernel_tests/contract/openapi.json`
4. `scripts/check_kernel_test_sync.py`
5. `packages/kernel/kernel_tests/storage/schema.json`（仅后续可选扩展，不属于本次施工）
6. `scripts/report_kernel_test_quality.py`

修改：

1. `packages/kernel/kernel_tests/unit/run_plane/test_run_coordinator.py`
2. `packages/kernel/kernel_tests/unit/run_plane/_run_plane_stubs.py`（迁入共享台架后删除）
3. 横向导入旧 helper 的 Run 平面测试
4. `packages/kernel/kernel_tests/contract/manifest.yaml`
5. `packages/kernel/kernel_tests/contract/manifest.py`
6. `packages/kernel/kernel_tests/contract/test_doc_sync.py`
7. `scripts/generate_api_contract_doc.py`
8. `docs/api-contract.md`（生成产物，随生成脚本更新）
9. `docs/ARCHITECTURE.md`
10. `.github/workflows/ci.yml`
11. 根 `pyproject.toml` 的 pytest marker 注册
12. `tests/architecture/test_test_tree_decoupling.py`（追加测试文件互导规则）
13. `docs/quality/kernel-test-sync-report.md`（指标报告，生成产物）
14. 根 `README.md`

## 验收标准

1. `RunPlaneHarness` 成为新增 Run 平面测试的唯一共享装配入口；阶段 1 内 Run 平面既有互导清零，`unit/run_plane/_run_plane_stubs.py` 删除。
2. 不存在 `test_*.py` 之间的新横向导入；Run 平面以外既有互导由棘轮冻结，只减不增。
3. 新增或修改的 `contract` / `scenario` 测试均绑定有效需求 ID。
4. active 需求至少有一个非 skip 测试；测试引用的需求 ID 与需求登记的文档位置均有效。
5. OpenAPI 快照、manifest、`docs/api-contract.md` 三者由生成与互锁测试保持一致。
6. 行为敏感路径变更时，同步检查能给出明确失败或豁免路径。
7. 无治理层标记的存量测试只存在于 nodeid 基线，且只减不增；新增测试不得处于隐式 `unclassified` 状态。
8. 现有测试语义不因台架迁移而改变；仅允许测试装配代码位置和导入路径变化。
9. SQLite schema 快照、coverage 与 mutation testing 不进入本次施工的 CI 阻断条件。
10. 质量报告可区分质量影响指标与门禁健康项，并标注 CI / PR / git / AST 数据来源；报告不作为合入门禁。
11. 根 README 明确 active requirement 由 PR 手工登记，并说明同 ID 复用、新 ID 创建和 inactive 转换条件。

## 风险与对策

| 风险 | 对策 |
|---|---|
| 共享台架变成新的上帝对象 | 只提供 Run 平面最小装配面；领域断言留在测试文件 |
| 需求 ID 变成形式主义 | 初始只覆盖高风险链路；测试映射必须对应真实行为而非文件路径，并明确追踪不替代行为验证 |
| 按目录批量归类造成误分类 | 存量测试保持 `unclassified`，新增和修改时逐用例判断，棘轮只减不增 |
| OpenAPI 快照产生大量噪声 | 快照只包含正式路由面；测试失败时输出结构化 diff 摘要 |
| 变更门禁误伤重构 | 提供 behavior-neutral 豁免，并在报告中给出映射原因 |
| 接口文档生成过度复杂 | 保持单一渲染入口；生成逻辑不超过 OpenAPI 与 manifest 合并 |
| SQLite schema 快照引入额外维护成本 | 作为后续可选扩展，且只导出排序后的 schema 摘要，不包含业务数据 |
| coverage / mutation 扩展引入额外复杂度 | 保持为后续可选项，不进入当前施工目标与 CI 阻断条件 |
