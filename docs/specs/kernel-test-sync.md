# 内核测试与接口约定同步施工设计

## 状态

- 设计阶段：已确认关键评审决策，等待批准后施工
- 作用范围：`packages/kernel/kernel_tests/`、内核公开约定、`docs/ARCHITECTURE.md`、仓根架构门禁

## 关键决策

1. 推广策略：Run 平面优先迁移存量测试；所有新增或修改的内核测试与行为变更立即适用新标准，不做全仓一次性推广。
2. 需求与回归登记：采用棘轮策略，历史项不强制一次性补齐。
3. HTTP 接口分工：OpenAPI 管结构，manifest 管语义。
4. 行为等价豁免：通过 GitHub PR 标签 `test-sync: behavior-neutral` 执行。
5. 弱断言检测：mutation testing 先试点报告，不作为合入门禁。

## 背景

当前内核已有较强的结构门禁：架构文档约定、Import Linter、测试树归属、内核 HTTP 接口约定清单与全量 pytest。但行为变更的同步主要依赖人工记忆，缺少可追踪的映射。

实际测试形态也反映出这个问题：

1. 内核测试约 5 万行，只有少数文件复用本地 helper；大量装配代码直接住在 `test_*.py` 中。
2. Run 平面已有高质量测试台架雏形（`FakeSO`、`FakeDriver`、`Harness`），但位于 `test_run_coordinator.py`，其他测试只能复制或从测试文件横向导入。
3. 生产私有符号导入和 `monkeypatch.setattr` 数量较多。新测试倾向绕过公开接口重新搭桩，旧测试则随实现细节变化而过时。
4. HTTP 接口约定已有单一事实源与文档生成机制，但尚未推广到 OpenAPI 结构面、需求行为、事件语义和测试资产复用。

## 目标

1. 内核行为变更能强制触发对应的测试、接口或文档更新。
2. 新测试优先复用共享测试台架，不再从零搭建同类环境。
3. 旧测试有明确生命周期：继续维护、迁移为接口/场景测试，或登记后删除。
4. OpenAPI 继续作为 HTTP 结构化接口事实源；manifest 只治理 OpenAPI 表达不了的接口语义。
5. 机器可生成的文档必须由单一来源生成，并用测试拦截漂移。
6. 行为期望不由当前实现自动生成，避免测试变成自我确认。

## 非目标

1. 不追求全仓一次性补齐需求 ID；从高风险生命周期链路开始。
2. 不自动改写测试断言或验收期望。
3. 不把所有私有函数测试一刀切禁止；实现级测试允许存在，但不作为共享资产。
4. 不引入全仓强制 mutation testing；后续只按变更范围试点。
5. 不改变内核公开 API 的兼容策略；本设计只补同步与治理机制。

## 测试分层与标记

治理层回答“测试锁定什么承诺、如何维护”；执行范围回答“通过多长的真实链路运行”。`e2e` 属于执行范围标记，不是治理层：contract、scenario、implementation、regression 都可能通过 E2E 方式运行。测试目录回答文件归属、运行位置和局部组织；pytest 层标记回答维护策略。不得按目录批量推导层，也不做全仓一次性逐用例分类。

| 层 | 职责 | 输入面 | 稳定性要求 |
|---|---|---|---|
| Contract | 固定公开接口与事件约定 | CoreAPI、HTTP 路由、SSE、稳定数据结构 | 必须绑定文档与清单；只允许公开入口 |
| Scenario | 固定 Run/Session/Driver 生命周期行为 | 共享测试台架、CoreAPI | 必须绑定需求 ID；实现细节变化不应导致测试重写 |
| Implementation | 固定局部算法或解析逻辑 | 公有函数优先，必要时私有函数 | 允许随重构删除或迁移，不得被其他测试导入 |
| Regression | 固定历史缺陷与真实故障形态 | fixture、离线 gateway、live 测试 | 默认高价值；须记录缺陷来源、触发条件与期望行为，live 与 offline 分离 |
| Unclassified | 存量测试尚未治理分类；由缺少治理层标记隐式表示 | 无 | 仅限棘轮冻结的存量用例；nodeid 基线只减不增 |

治理层固定为 4 个长期标记：`contract`、`scenario`、`implementation`、`regression`。未声明治理层标记即为隐式 `unclassified` 状态，不注册 pytest marker、不显式书写。仓库工具测试不参与内核治理层规则；只有当工具本身暴露稳定 CLI 或公开行为时，才按 `contract` 或 `scenario` 归类。

层标记规则：

1. 新增测试必须声明一个治理层标记。
2. 修改测试时必须确认或修正治理层标记。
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

`RunPlaneHarness` 的职责：

1. 创建临时 `RunStore` 与 `SessionRunAffiliationService`
2. 创建 `StubBus`、`FakeSO`
3. 注入 fake driver factory
4. 创建 `RunCoordinator`
5. 提供 `start_run()`、`await_terminal()`、`events()`、`members()` 等最小操作面

施工时保持原测试语义不变，先做纯迁移。后续再把 `test_run_recovery.py`、`test_run_reload.py`、`test_run_identity.py` 等横向导入迁移到共享台架。

新增架构门禁：禁止 `test_*.py` 之间互相导入；共享代码只能从 support 文件导入。该规则用棘轮方式落地，先冻结既有违规，只减不增。

### 2. 需求覆盖追踪与变更提示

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
spec: docs/ARCHITECTURE.md#run-身份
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
spec: docs/ARCHITECTURE.md#run-身份
layer: regression
```

场景与接口测试通过 marker 声明归属：

```python
@pytest.mark.requirement("RUN-RECOVERY-001")
async def test_boot_recovers_unfinished_run():
    ...
```

需求登记文件是可提交、可 diff、可被文档与静态门禁引用的事实源。读取与格式校验用 Pydantic 模型实现：YAML 负责存储需求事实，Pydantic 负责字段类型、枚举值和加载错误信息，两者不是替代关系。

新增架构门禁校验：

1. marker 中的需求 ID 必须存在且 `active`
2. active 需求至少绑定一个非 skip 测试
3. 需求引用的文档位置存在
4. 不允许测试引用已删除或 inactive 的需求
5. 登记文件没有孤儿记录
6. `contract` 与 `scenario` 测试必须绑定需求 ID，`regression` 测试必须绑定回归 ID
7. `kind: regression` 的记录必须有来源、触发条件、受影响版本和期望行为

该机制提供的是覆盖追踪与变更提示，不是语义自动同步。它能发现需求缺失、测试引用失效、文档位置失效和活跃需求没有非 skip 测试；不能判断新行为是否符合设计，也不能自动修改测试断言或文档语义。行为期望仍由设计评审、测试编写和人工更新驱动。

第一阶段采用棘轮：历史行为与历史缺陷不强制一次性登记，新增和修改的行为或回归测试必须绑定 ID。

### 3. OpenAPI 与 manifest 分工

当前 `manifest.yaml` 手工登记路由方法、路径和状态码。路由注册的真实事实源是 FastAPI 应用；这会形成结构面双写，路由增删、路径改写或参数变更时可能出现代码已变而 manifest 未同步。自定义 YAML 也难以表达 query 参数、request body、response schema、必填字段和枚举等结构信息。

OpenAPI 是 HTTP 结构化接口事实源，引入动机是：

1. 结构面从 FastAPI 单一事实源导出，避免路径、方法、参数和 schema 与 manifest 重复维护
2. 提交 `packages/kernel/kernel_tests/contract/openapi.json` 快照后，任何未声明的结构变化都会被 CI 拦截
3. 直接使用 OpenAPI diff、客户端生成、mock server 与文档工具生态，不为 HTTP 结构面发明新的 schema 语言
4. 让 manifest 保持产品约定治理职责，而不是逐步演化成第二套 HTTP schema

OpenAPI 落地要求：

1. FastAPI 生成 OpenAPI schema
2. 快照只覆盖内核正式路由面，排除调试与临时路由
3. 接口测试比较当前生成结果与快照，失败时输出结构化 diff 摘要
4. 路径、方法、请求/响应 schema、参数结构不在 manifest 中重复维护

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

只有评估后确认过时或低价值，才允许进入债务登记。

`regression` 测试默认视为高价值资产，尤其是用户在生产或真实使用中发现的缺陷。新增 regression 测试须记录缺陷来源（issue、PR 或事故报告）、触发条件、受影响版本和期望行为；删除或替换时必须说明缺陷已失效，或新的测试能以等价或更强断言覆盖同一故障。

新增 `packages/kernel/kernel_tests/test_debt.yaml`，仅用于已确认过时的测试：

```yaml
owner: kernel
items:
  - test: unit/run_plane/test_legacy.py::TestOldBehavior
    reason: behavior moved to Contract layer
    action: migrate
    delete_after: 2026-12-31
```

规则：

1. 只记录测试 ID、原因、动作和删除条件
2. 动作只能是 `migrate`、`delete` 或 `replace`
3. 每条债务必须有目标完成条件
4. 架构门禁要求清单只减不增
5. 不新增长期 `skip` 或 `xfail`；历史既有项单独冻结

### 6. 覆盖与弱断言检测

第一阶段只引入按变更范围的 coverage 汇报：

1. CI 生成内核变更文件与相关测试的 coverage 摘要
2. 不设置全仓阈值
3. 只报告行为敏感路径是否有测试执行

第二阶段试点 mutation testing：

1. 仅对 PR 修改的内核模块运行
2. 优先 Run 恢复、Reviewer 判定、Driver 事件解析
3. 杀不掉 mutant 的测试列为弱断言候选
4. 不直接阻断合入，先产出报告与修复建议

## 施工计划

### 阶段 1：测试台架迁移

1. 新增 `kernel_tests/support/run_plane.py`
2. 迁移 `FakeSO`、`FakeDriver`、`FakeFactory`、`Harness`
3. `test_run_coordinator.py` 改为导入共享台架
4. 增加禁止测试文件互导的棘轮门禁
5. 运行 Run 平面相关测试与架构测试

### 阶段 2：需求覆盖追踪棘轮

1. 新增 `docs/requirements/kernel.yaml`
2. 注册 pytest `requirement` marker 与 4 个治理层 marker
3. 新增需求 ID 与测试映射门禁
4. 新增隐式 `unclassified` 测试 inventory 与 nodeid 基线
5. 先为 Run 恢复、取消、Session 停止语义绑定 ID
6. 更新本设计文档状态与架构文档中的测试约定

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

### 阶段 5：测试债务与弱断言治理

1. 新增 `test_debt.yaml` 与只减不增门禁
2. 迁移或删除第一批确认过时测试
3. 试点按变更范围 coverage 报告
4. 评估 mutation testing 成本后决定是否进入常规 CI

## 影响文件

新增：

1. `packages/kernel/kernel_tests/support/run_plane.py`
2. `docs/requirements/kernel.yaml`
3. `packages/kernel/kernel_tests/contract/openapi.json`
4. `scripts/check_kernel_test_sync.py`
5. `packages/kernel/kernel_tests/test_debt.yaml`
6. `tests/architecture/test_test_tree_decoupling.py` 对应的新规则

修改：

1. `packages/kernel/kernel_tests/unit/run_plane/test_run_coordinator.py`
2. 横向导入旧 helper 的 Run 平面测试
3. `packages/kernel/kernel_tests/contract/manifest.py`
4. `packages/kernel/kernel_tests/contract/test_doc_sync.py`
5. `scripts/generate_api_contract_doc.py`
6. `docs/ARCHITECTURE.md`
7. `.github/workflows/ci.yml`
8. 根 `pyproject.toml` 的 pytest marker 注册

## 验收标准

1. `RunPlaneHarness` 成为 Run 平面测试的唯一共享装配入口。
2. 不存在 `test_*.py` 之间的新横向导入；既有违规只减不增。
3. 新增或修改的 `contract` / `scenario` 测试均绑定有效需求 ID。
4. active 需求至少有一个非 skip 测试；测试引用的需求 ID 与需求登记的文档位置均有效。
5. OpenAPI 快照、manifest、`docs/api-contract.md` 三者由生成与互锁测试保持一致。
6. 行为敏感路径变更时，同步检查能给出明确失败或豁免路径。
7. 无治理层标记的存量测试只存在于 nodeid 基线，且只减不增；新增测试不得处于隐式 `unclassified` 状态。
8. 过时测试进入 `test_debt.yaml` 后有迁移/删除/替换计划，清单只减不增。
9. 现有测试语义不因台架迁移而改变；仅允许测试装配代码位置和导入路径变化。

## 风险与对策

| 风险 | 对策 |
|---|---|
| 共享台架变成新的上帝对象 | 只提供 Run 平面最小装配面；领域断言留在测试文件 |
| 需求 ID 变成形式主义 | 初始只覆盖高风险链路；测试映射必须对应真实行为而非文件路径，并明确追踪不替代行为验证 |
| 按目录批量归类造成误分类 | 存量测试保持 `unclassified`，新增和修改时逐用例判断，棘轮只减不增 |
| OpenAPI 快照产生大量噪声 | 快照只包含正式路由面；测试失败时输出结构化 diff 摘要 |
| 变更门禁误伤重构 | 提供 behavior-neutral 豁免，并在报告中给出映射原因 |
| 接口文档生成过度复杂 | 保持单一渲染入口；生成逻辑不超过 OpenAPI 与 manifest 合并 |
| mutation testing 成本过高 | 只试点变更模块，先报告不阻断 |
