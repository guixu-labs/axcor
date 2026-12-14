---
type: spec
title: "工作区隔离与节点回滚技术规格（git worktree 写者作用域树）"
status: Implemented
owner: "chenyangwang"
created: 2026-11-23
updated: 2026-12-14
related_adrs:
  - docs/adr/0001-worktree-scope-tree-unified-rollback.md
---

# 工作区隔离与节点回滚技术规格（git worktree 写者作用域树）

> 本文描述内核的工作区隔离与 Graph 节点级回滚：作用域树与写入闸门、私有仓与路径策略、检查点与数据模型、集成与冲突检测、回滚链与崩溃恢复、对外接口，以及与外部修复闭环的衔接。内容与 main 的实现一致；方案选型与被否决方案不在此重复。修改须先走设计评审。

## 1. 范围与术语

### 1.1 范围

- 适用对象是 Graph Run（`graph-yaml@1` 驱动）。开启后，每个可能写文件的节点拥有独立 worktree，节点验收通过并集成成功才算通过。文件隔离、检查点、集成与回滚由内核提供；节点、验收、代次与 DAG 语义留在 graph 插件。
- 回滚只到节点级：未合并节点回滚、已合并节点回滚（集成线回退加换序重放）、批量节点回滚，以及不动文件的当前定义重载。
- 内层 git 托管（`traceback.workspace.inner_git: checkpointed`，§3.2）把工作区自己的 git 仓纳入同一套协议：节点在工作区里看到并操作自己的 `.git`，检查点、集成、回滚与运行结束发布同时覆盖文件状态与内层 git 状态。默认关闭。
- 以下能力不在本仓：子代理级回滚与派发屏障；watchdog 的节点累计超时规则（节点超时由外部适配器从 Run 事件流自算，§12.1）；独立对话的工作区模式——独立对话的快照与对话恢复继续由 `agent_traceback` 插件提供，插件保留。
- 节点内的子代理不单独隔离：其写入落在节点作用域工作区，随节点一同废弃或集成。

### 1.2 术语

| 术语 | 含义 |
|---|---|
| 作用域（scope） | 写者执行树上的节点：集成根或节点主写者；核心对编排层概念的唯一抽象 |
| 集成根 / 节点主写者作用域 | Graph Run 的集成线根 / 节点 executor 与 verifier 共用的工作区（bash 节点同样建区） |
| 集成线（integration line） | 集成根的分支；每个集成提交对应一个验收通过的写者 diff。线整体的正确性不由集成保证：并行写者各自只在建区时的视图里通过验收，`git_merge` 档下同一文件还可能是两方片段的自动合并结果，由下游验收节点或 `strict` 档补（§8.1、§15） |
| scope epoch / root epoch | 作用域自身代次（废弃递增）/ 集成线代次（集成线回退时递增）；两者独立 |
| 回滚代（gen） | graph 插件为节点维护的回滚代次；一次回滚令目标进入新代 |
| 写入闸门（write gate） | 单作用域内的局部写入静止协议（§2.2） |
| 检查点（checkpoint） | 可回滚恢复点：作用域文件态引用加编排状态引用 |
| 外层 git / 内层 git | 外层是 traceback 为隔离与回滚建立的私有仓及其集成线、作用域分支；内层是工作区自己的 `.git`，节点直接操作的那个仓 |
| 内层快照 / 内层线 | 内层 git 在某一时刻的 HEAD、全部引用与暂存区在外层私有仓里落成的一个提交；内层线是当前集成线头对应的内层快照，随集成推进、随回退回退（§8.4） |

### 1.3 硬性约束

- 回滚请求幂等：客户端操作号加预期代次校验；重复请求返回原结果，旧请求拒绝。
- 未开启 traceback 或无有效检查点时明确拒绝文件回滚。
- 无法建立安全隔离时显式失败（fail-fast），不自动降级。
- 内层 git 托管可关闭：`inner_git: off`（默认）时节点是外层 worktree、内层 git 只作为保留路径下的基线归档存在；两档共用同一套作用域、闸门、集成线与回滚协议，关闭时既有行为逐项不变。
- git 子进程只出现在 `core/workspace/repository.py` 与 `core/workspace/integration.py`，由 `tests/architecture/` 的门禁强制；内层 git 的数据形态与引用命名住 `core/workspace/inner_git.py`，不起 git 子进程。核心不 import 具体插件，插件经 SDK 端口使用核心能力。git 子进程的公共封装（环境、公共参数、启动与收尾）只有 `repository.py` 里的一份（§3），`integration.py` 引用它。
- 工作区核心（`core/workspace/`）与检查点记录（`core/checkpoints.py`）只由 RunCoordinator 使用，内核其余模块不得 import；由 `tests/architecture/` 的门禁强制。
- 不用 `getattr` 等字符串形态访问受保护成员。

## 2. 模型：写者作用域树

### 2.1 作用域树

```mermaid
flowchart TD
    GR["集成根作用域<br/>集成线 ｜ 根检出 = $WORK_DIR"]
    NA["节点 A 主写者作用域（executor 与 verifier 共用）"]
    NB["节点 B 主写者作用域"]
    GR --> NA
    GR --> NB
    classDef root fill:#e8f5e9,stroke:#2e7d32,color:#173a19;
    classDef main fill:#e3f2fd,stroke:#1565c0,color:#10395f;
    class GR root;
    class NA,NB main;
```

统一规则：

1. 每个可能写文件的节点默认拥有独立工作区；executor 与 verifier 共用同一节点工作区。
2. 节点验收通过 → `awaiting_integration` → 集成成功才 `passed` 并解锁下游（§5）。
3. 依赖可见性 = 集成历史：作用域基线 = 建区时的父集成头；并行兄弟互看不见未合并修改。

**不变量**：

1. 单写者分支加闸门：协调器操作时该作用域必须闸门静止。
2. 串行集成加定序：验收通过 ≠ 集成完成。
3. epoch 单调（两层）：旧 epoch 的回执、集成请求、回滚请求一律拒绝。
4. 检查点先于发布：文件态与编排状态引用都持久化成功后才可用。

**隔离强度**：协作式保证——在遵守 cwd / 相对路径约定的执行者之间提供隔离与可归因，不是对抗任意进程逃逸的安全沙箱；`file_provenance` 可审计跨边界写。

### 2.2 写入闸门

协调器不能对正在被写的工作区做路径扫描与 merge（扫描会过期、merge 与工具写入交错），检查点 commit 也不能拍到后台进程的半写文件。闸门状态机（每个作用域独立）：

```mermaid
stateDiagram-v2
    RUNNING --> QUIESCING: 进入闸门（拒绝新写入安排）
    QUIESCING --> QUIESCED: 后台写进程排空
    QUIESCED --> RUNNING: 操作完成解冻
    QUIESCED --> GATE_FAILED: 排空超时或失败
    GATE_FAILED --> RUNNING: 操作不执行，报 fault.scope_quiesce_failed
```

静止的两个来源（保证程度递减）：

| 层 | 机制 | 保证 |
|---|---|---|
| ① 执行边界 | 建区、终态提交、集成、废弃、回退都发生在节点执行会话的边界上，操作时没有执行会话在该作用域上运行；集成根只有协调器写入 | 结构性 |
| ② 后台进程排空 | 节点此前启动的后台写进程到达可暂停点：经协调器注入的排空钩子等待，窗口有界（默认 60 秒）；未注入钩子时视为没有后台写进程 | 尽力而为 |

**闸门内操作序列**（集成示例）：冻结写者与父作用域 → 提交未提交修改、确认 clean → 校验 epoch / 基线 → 路径集检测（§8.1）→ 构造集成树 → 发布 → 解冻。

**层②失败**：排空超时或失败时操作不执行，发 `fault.scope_quiesce_failed`，动作失败回执按该节点的执行失败路径处理；不允许在可能仍有写入的工作区上提交或合并。这是单作用域的局部静止，不依赖停掉整个 Run。

### 3.1 默认档（worktree）

普通 worktree 需在根目录放 `.git` 指针，与保留用户 `.git` 冲突；Git 也不能把 `.git` 当普通内容导入。规则：

| 项 | 规则 |
|---|---|
| 私有仓 | `<root>/.workflow-controller/scopes/<run_id>/repo.git`：独立对象库与 refs；`core.hooksPath` 置空；禁用换行归一并置空 text / filter 属性，保证基线逐字节一致 |
| 根检出 | 不用 worktree：以 `GIT_DIR=<repo.git> GIT_WORK_TREE=<根目录>` 分离环境操作，根目录不出现任何内核 git 元数据。分离环境共用私有仓的索引，索引状态与根检出绑定——根检出操作（状态复核、检出重置）必须落在同一路径，落到别处会覆盖索引现场 |
| 节点作用域工作区 | 标准 `git worktree add`（`.git` 指针在托管目录树内）；`inner_git: checkpointed` 时改为普通目录，里面只放工作区自己的 `.git`（§3.2） |
| 基线提交 | 全量导入工作树实际状态：脏文件、未跟踪文件、用户内部 git 状态（`.git` 复制到保留路径 `.workflow-controller-inner-git/`，独立一趟、不受 ignore 约束）；排除私有仓与工作区目录自身。主趟导入后索引里出现 gitlink（嵌套 git 仓 / 子模块；导入带 `--force`，被 ignore 的嵌套仓同样命中）即拒绝建树并移除本次创建的私有仓，同 Run 可重试——gitlink 在作用域工作区里只是空目录，其内容无法表达。`inner_git: checkpointed` 时文件基线不再带保留路径镜像，内层状态改由内层基线导入单独落成内层快照（§3.2） |
| 用户仓 | 运行期间不被修改（分支、HEAD、index、stash、hooks）；`inner_git: checkpointed` 时只有 Run 成功结束的发布步写回（§8.5） |
| 核心表 schema | 经 RunStore 统一迁移管理，不各建表 |

默认档下托管作用域 worktree 与根检出保留托管 `.git` 指针，原项目 git 状态只作为保留路径下的基线内容存在（把保留路径直接改名回 `.git` 会摧毁托管指针，不可用）；要让节点用上原项目的 git，开启内层 git 托管（§3.2），它去掉的正是这枚托管指针。

**git 子进程封装**只有一份，住 `repository.py`，`integration.py` 引用它；门禁的出口清单仍是这两个模块。

| 入口 | 用途 |
|---|---|
| `start_git(args, git_dir=, work_tree=, index_file=, cwd=)` | 按分离环境启动 git 子进程：剥掉分离变量残留后按需注入，带统一提交身份与公共开关（禁自动整理与签名），三条标准流接管道；git 缺失显式抛错 |
| `run_git(args, …, input_bytes=)` | `start_git` 并等待结束：成功返回 stdout 原始字节，非零退出抛 `WorkspaceRepositoryError`（带退出码与 stderr 尾部） |

以终态提交为例的调用链：`RunCoordinator._execute_workspace_terminal` → `WorkspaceManager.commit_scope_terminal` → 闸门内 `IntegrationCoordinator.commit_pending_state(target, exclude_pathspecs, message)` → `_run_target_git` → `_run_git` → `repository.run_git` → `start_git`。调用方给出参数列表，以及分离环境三元组（`git_dir` / `work_tree` / `index_file`）或工作区目录，取回 stdout 字节；环境拼装、公共参数与子进程启停归 `repository.py`，状态判定、路径构造与合并判定归 `integration.py`。错误约定不变：私有仓出口失败抛 `WorkspaceRepositoryError`（带退出码），集成出口把同一失败转成 `IntegrationCoordinatorError`；需要读退出码的判定（`merge-base --is-ancestor`、`rev-parse --verify`、`merge-tree`）直接用 `start_git`。

```text
$WORK_DIR/
├── .git/                            # 用户自己的仓：只读保留路径导入，不改
├── design/ op/ dev-package/ ...     # 根检出
└── .workflow-controller/
    └── scopes/<run_id>/
        ├── repo.git/                # 私有仓
        ├── tree-config.json         # 树配置：崩溃后重建树的依据
        └── workspaces/<转义作用域键>/  # 节点作用域工作区
```

不用 /tmp：容量、重启清理与误删风险；生命周期与 Run 绑定。

Git 分支名中的作用域键保留字母、数字、`_`、`-`，其余字符按 UTF-8 字节编码为 `%XX`。工作区目录使用同一字节映射，但将转义标记写作 `~XX`，避免 CLI 把目录名当作 URL 转义。作用域记录、检查点行与编排引用保存原始键。

开启隔离且节点已建区时，节点的执行会话 cwd 指向其作用域工作区，环境注入 `WORKSPACE_DIR`，`WORK_DIR` 同样指向该工作区；未开启时 cwd 与 `WORK_DIR` 都是 Run 的 `$WORK_DIR`。内核启动时清掉进程环境里继承来的 git 定位变量（`GIT_DIR`、`GIT_WORK_TREE`、`GIT_INDEX_FILE`、`GIT_OBJECT_DIRECTORY`、`GIT_ALTERNATE_OBJECT_DIRECTORIES`、`GIT_NAMESPACE`、`GIT_COMMON_DIR` 及同类的 prefix / graft / shallow / quarantine 路径变量）：内核常从 git hook 里被拉起，这些变量会让节点进程里的 git 定位到别的仓库。`GIT_AUTHOR_*`、`GIT_COMMITTER_*` 等身份变量与 `GIT_CONFIG*` 配置注入变量原样保留；内核自己发起的 git 子进程同样剥掉这组变量。

### 3.2 内层 git 托管（`inner_git: checkpointed`）

开启后节点工作区不再是外层私有仓的 worktree，而是一个普通目录，里面只有工作区自己的 `.git`；外层私有仓经分离环境管理同一目录的文件：`GIT_DIR=<repo.git>`、`GIT_WORK_TREE=<节点工作区>`、`GIT_INDEX_FILE=<indexes/<工作区目录名>.index>`。外层不会把内层 `.git` 纳入文件快照，内层也看不到外层——外层的一切都住在其上层 `.workflow-controller/scopes/<run_id>/`，位于内层工作树根之外。内层仓不写 `.gitignore` 去忽略 `.workflow-controller`（那会污染用户仓文件，还会掩盖项目内合法的同名路径）；需要忽略的是根目录用户仓：托管目录里的 `.workflow-controller/.gitignore` 写 `*`，用户在根目录 `git add -A` 不会把私有仓带进自己的提交。

```text
<WORK_DIR>/.workflow-controller/scopes/<run_id>/
├── repo.git/                                   # 外层私有仓：文件线 + 内层快照的对象与引用
│   ├── refs/heads/integration/line             # 外层文件集成线（不变）
│   ├── refs/heads/scope/<键>                    # 外层作用域分支（不变）
│   ├── refs/inner-git/baseline                 # 基线内层快照
│   ├── refs/inner-git/line/head                # 内层线：当前集成线头对应的内层快照
│   ├── refs/inner-git/published                # 本 Run 最近一次发布到用户仓的快照
│   └── refs/inner-git/scopes/<转义作用域键>/<代次>/{base,head}
│                                               # 建区时据以恢复的快照、该代次最新的内层快照
├── indexes/<工作区目录名>.index                 # 外层作用域独立索引
└── workspaces/<转义作用域键>/
    ├── .git/                                   # 工作区自己的仓（没有则不建）
    └── ...                                     # 工作区文件
```

内层快照是外层私有仓里的一个提交，树里只有保留路径下两项：

```text
.workflow-controller-inner-git/
├── manifest.json        # HEAD（符号目标或分离的提交）、全部引用及 peeled 对象
└── index                # 原始 index 二进制：精确保留暂存状态
```

对象不在这棵树里：基线有仓时建树把用户仓的可达对象打包进外层；节点的新提交写在自己的 `objects/` 下，检查点时以 `git pack-objects --local` 只把节点局部对象增量打包进外层。节点内层仓经 `objects/info/alternates` 只读共享外层对象库。快照提交的父集合取 HEAD 与各引用解析到的提交；外层私有仓禁用自动 gc、不设回收器，被撤销的提交始终可找回。工作区没有 git 仓时快照的 manifest 全空、没有 `index`。

建区时内层仓的来源是 `refs/inner-git/line/head`。恢复顺序：`git init`、写 alternates、自用户根 `.git` 复制 `config`、`hooks/`、`info/`、置 `gc.auto=0` 与 `maintenance.auto=false`（节点提交不拉起后台 gc，它与快照捕获、工作区删除并发）、恢复全部引用与 HEAD、写回暂存区、刷新 stat 缓存。线上快照是「没有仓」时不建仓：工作流自己 `git init` 的那一步与不开隔离时一致。用户的 config 与 hooks 不进快照；节点的 reflog、stash、进行中的 merge / rebase 状态不跨检查点。

开启时的前置校验在 `WorkspaceTreeRuntime.initialize()` 入口、任何落盘之前完成，任一不满足显式拒绝建树：

| 检查 | 失败行为 |
|---|---|
| git 版本满足现有要求；`inner_git` 词面合法 | 显式拒绝 |
| 根 `.git` 是目录或不存在 | 通过 |
| 根 `.git` 是文件（linked worktree / 子模块） | 显式拒绝，点名本期不支持 |
| 根 `.git` 是目录但不是有效的非裸仓，或设了 `core.worktree` | 显式拒绝 |
| 根 `.git` 是浅克隆（有 `shallow`）：借出的对象在边界处不完整 | 显式拒绝 |
| 用户仓已跟踪 `.workflow-controller/**` | 显式拒绝，避免托管目录与用户跟踪路径混淆 |
| 基线主趟出现 gitlink（#179/#86） | 保持现有 fail-fast |

基线导入或内层基线导入任一步失败在根作用域记录落表之前，清理本次创建的私有仓与树目录，同 Run 可重试。

## 4. 路径策略：集成策略 × 回滚策略

两个正交维度，在 workflow YAML `traceback.workspace.manifest` 声明（未声明取默认）：

| 集成策略 | 含义 | 默认 |
|---|---|---|
| `merge` | 进基线、参与冲突检测、集成时 diff 应用到父树 | 默认全部（除下列三类） |
| `writer_local` | 不进集成线；每工作区自建 | `**/build/**`、`**/__pycache__/**`、`**/*.log` |
| `shared_readonly` | 共享只读；只读强制未实现，目前是审计约定 | 空；显式声明 |
| `shared_exclusive` | 共享独占；租约授予与回收未实现 | 空；显式声明 |

| 回滚策略 | 含义 | 要求 |
|---|---|---|
| `checkpointed` | 随检查点 commit 流动，恢复即精确恢复 | `merge` 类默认即此 |
| `rebuildable` | 确定性脚本重建（脚本重建与验收未实现，目前只有留空与排除效果，§15） | 必须有脚本加验收；缺则退回 `checkpointed` |
| `external` | 不在恢复范围 | 固定脚本重建核对 |

**存储与恢复算法核心规则：每个作用域的检查点 commit 捕获全部 `checkpointed` 路径；集成时只把 `merge` 路径的 diff 应用到父树。**

| 组合 | 进检查点 commit | 进父集成线 | 建区时继承 | 回滚恢复 |
|---|---|---|---|---|
| `merge` + `checkpointed`（默认） | ✓ | ✓（diff 应用） | 随基线检出 | reset + checkout 作用域分支 |
| `writer_local` + `checkpointed` | ✓（`git add -f` 绕过 ignore） | ✗ | 从父作用域当前 commit 物化；首层从 `root_seed_checkpoint` 物化 | reset + checkout（含这些路径） |
| `writer_local` + `rebuildable` | ✗ | ✗ | 留空（不执行重建脚本） | 留空（不重跑重建脚本） |
| `shared_*` / `external` | ✗ | ✗ | 不处理 | 外部重建协议 |

集成用按路径构造集成树：`git diff integration_base_commit..head -- <merge 路径集>` 生成补丁，在父闸门内应用到父树并提交；路径集相交时按 §8.1 档位处理（`git_merge` 档对相交路径取 merge-tree 三方合并结果入集成树，`strict` 档已在冲突检测拒绝、到不了本步）；`writer_local + checkpointed` 路径永远留在作用域分支与检查点里，不进集成 diff。

**作用域的两个基线字段**（职责严格分离）：

- `scope_base_commit`：作用域分支起点（首层 = integration parent + 物化 writer_local）——只用于文件恢复（`scope_start`）与子作用域建区继承。
- `integration_base_commit`：建区时父集成头——用于集成 diff、路径集冲突检测（§8.1）与已合并回滚的根 reset 目标（§9.2）。

误用后果：若用 `scope_base_commit` 做冲突基准，其包含的物化产物会被 diff 算成父侧删除，写者一修改 `op/build/x` 即误报 `fault.workspace_conflict`。

**根的两个引用**：`root_seed_checkpoint`（原目录完整初始状态，含全部 checkpointed 路径，不可变）与 `root_integration_head`（merge 路径集成状态）。首层写者建区：检出自 `root_integration_head` → `writer_local + checkpointed` 路径从 seed 物化 → 物化结果先提交为 `scope_base_commit` → 发布 `scope_start` → 才允许 executor 启动（物化后工作树必然不同于集成头，不能拿集成头当检查点）。本地缓存跨作用域共享必须显式选择：重建（`rebuildable`，脚本重建未实现，§15）或提升为根种子；不得默认从集成头获得。指定上游复制（`inherit_from`）的类型已定义但建区尚未开放：携带绑定的建区请求被明确拒绝。

铁律：凡标记 `rebuildable` 而无法给出确定性脚本与验收的路径，一律按 `checkpointed` 处理。GB 级构建产物纳入检查点提交时，每轮打点的磁盘增量随轮数线性增长，原设计是声明为 `writer_local + rebuildable` 交由脚本重建；脚本重建未实现期间（§15）这样声明只会让产物在每个作用域里留空，应改按 `checkpointed` 纳入或移出工作目录。

## 5. 生命周期与集成定序

```mermaid
stateDiagram-v2
    [*] --> Preparing: PrepareScopeWorkspace（父闸门确认静止）
    Preparing --> Active: worktree 建立成功（失败即 fail-fast）
    Active --> AwaitingIntegration: 验收通过
    AwaitingIntegration --> Integrated: 闸门 + 冲突预检通过（§8.1 档位）+ 串行集成成功
    AwaitingIntegration --> Conflicted: strict 档路径集重叠 / git_merge 档合并冲突 / 闸门失败
    Integrated --> Discarded: 验收失败回滚（§9：不动集成线，作用域废弃换代重建）
    Released --> Discarded: 同上（工作树已移除，仅记录换代，重建时重新检出）
    Integrated --> Released: 立即释放（默认）或保留窗口后释放
    Active --> Discarded: 未合并回滚 / 重试（scope epoch+1，新工作区自当前集成头重建）
    Released --> [*]: worktree 移除
    Discarded --> Preparing: 新 attempt 从新基线重建
```

要点：

1. 验收通过与集成分离：verifier 通过只进入 `awaiting_integration`；集成成功才 `passed`；冲突时节点未通过。
2. executor → verifier 交接必须过闸门：executor 完成 → 闸门静止并提交 terminal 执行态 commit → verifier 启动 → 验收通过 → `awaiting_integration`，否则 verifier 可能验收仍在变化的文件。两者共用节点作用域工作区；验收失败重试一律废弃旧作用域、自当前集成头重建（redo on latest integration head）——重试丢掉上一次尝试的工作区内容，agent 只带着验收失败原因的文本从头重来；「在同一现场上接着改」不是本版能力。
3. 集成线不保证整体正确：线上每个集成提交对应一个验收通过的写者 diff，但并行写者的成果合在一起从未被任何一方验收（§1.2）。需要硬保证的场景开 `strict` 档或 `claims.enforce`。
4. 所有工作区 / 集成 / 回滚操作由 RunCoordinator 串行执行，先过闸门。
5. `AbandonScope` 对已 `released`（工作树已移除）的作用域只做记录废弃加 scope epoch+1，重建走 `Preparing` 重新检出——验收失败回滚的目标必已集成、默认已释放（§9），这条迁移是常态路径而非边角。
6. 节点重试（验收失败重试、回滚重排、暂停后重跑）起步时，先废弃节点档案里残留的旧作用域（预期代次取档案值），废弃回执清掉映射后再建新区。
7. 集成成功默认释放节点工作区（`retain_after_merge: true` 时保留）；释放失败只告警，不回滚集成结果。内层 git 托管下释放即移除普通目录，内层历史已随终态快照留在外层。

## 6. 检查点

| 检查点 | 打点时机 | 内容 |
|---|---|---|
| `scope_start` | 节点作用域建立时（父闸门确认静止后） | 基线 commit（首层 = `scope_base_commit`）+ 已持久化的编排状态版本引用 |
| `terminal` | executor 完成、verifier 启动前（闸门内） | 终态 commit + 编排状态版本引用 |
| `integration` | 内层 git 托管下每次集成、集成线回退的引用发布之后 | 外层线头 + 该时刻的内层线快照（§8.4） |

**持久化顺序（反了文件与编排状态会错位）**：① 编排层状态版本先持久化（graph：PersistDriverState）→ ② 核心（闸门内）提交文件态 commit → ③ 检查点行记录①② → ④ 发布（此时才可用于回滚）。内层 git 托管下第②步之后、第③步之前先捕获内层快照，顺序为：编排快照 → 外层文件提交 → 内层快照 → 检查点行 → 回执。外层提交成功而内层快照失败时没有检查点行，重试对外层已干净的工作树取当前头、内层快照重做。

检查点标识为 `{scope_id}:{trigger}:e{epoch}`，同一标识重放按幂等覆盖（崩溃补账安全）。编排状态引用取驱动状态快照历史的行号，形如 `driver-snapshot:<序号>`；核心只存不解析。`before_child` 触发与 `late_barrier` 质量枚举在表结构中保留，main 不产生（属子代理级回滚与派发屏障，§1.1）。

内层 git 托管开启时，检查点行在文件提交之外以 `inner_git_commit` 列登记内层快照提交，托管下该列必填：`scope_start` 指向建区时内层仓据以恢复的快照，`terminal` 指向终态时刻从节点内层仓捕获的快照；`integration` 行以根作用域名义落账，标识为 `<根作用域标识>:integration:<外层线头>`，同一外层线头上的后续集成按幂等覆盖，`status` 为 `retracted` 的行对应集成线回退产生的新线头。根作用域在建树时额外落一条 `scope_start` 行，绑定文件基线、初始集成头与基线内层快照。关闭托管时这些行与列值都不产生，保持现状。内层状态的操作事实源是私有仓里的引用（§3.2），表行供查询面使用。

## 7. 数据模型

核心新建 `scope_checkpoints` 表（schema 经 RunStore 统一迁移管理，`inner_git_commit` 列为 schema v7 新增，旧库经统一迁移补列），与 `agent_traceback` 插件的旧 `checkpoints` 表同库并存：旧表由插件按旧列集读写，核心新表不与之混用（新列多为 NOT NULL 无默认值，并入旧表会让插件的旧形态写入失败）；存量库里的旧表原样留存，统一迁移不触碰。

```sql
CREATE TABLE IF NOT EXISTS scope_checkpoints (
    checkpoint_id    TEXT PRIMARY KEY,
    scope_id         TEXT NOT NULL,       -- 核心唯一理解的归属
    scope_kind       TEXT NOT NULL,       -- root | main_writer | subagent
    parent_scope_id  TEXT,
    scope_epoch      INTEGER NOT NULL,
    root_epoch       INTEGER NOT NULL,
    trigger          TEXT NOT NULL,       -- scope_start | before_child | terminal | integration
    barrier_quality  TEXT NOT NULL,       -- precise | late_barrier
    workspace_branch TEXT,
    workspace_commit TEXT,
    integration_commit TEXT,              -- 建点时父作用域头
                                          --   （首层 scope_start = integration_base_commit；
                                          --     已合并回滚的根 reset 目标）
    inner_git_commit TEXT,                -- 内层 git 快照提交（§3.2、§8.4）；
                                           --   inner_git: checkpointed 下必填，off 档与旧数据为 NULL
    dispatch_anchor  TEXT,                -- JSON：派发定位六元组（表结构预留，main 不写入）
    child_session_map TEXT,               -- JSON：scope_id -> native_child_session_id（同上）
    claims           TEXT,                -- JSON: 声明写路径 glob（§8.3）
    orchestration_state_ref TEXT,         -- 不透明编排状态引用，核心仅存不解析
    created_at TEXT NOT NULL,
    file_count INTEGER DEFAULT 0, byte_size INTEGER DEFAULT 0,
    status TEXT DEFAULT 'ok'
);
```

`scopes` 表（作用域记录，schema 经 RunStore 统一迁移管理，与 `scope_checkpoints` 同库）：

```sql
CREATE TABLE IF NOT EXISTS scopes (
    root_scope_id TEXT NOT NULL,          -- 所属树的根作用域标识
    scope_id      TEXT NOT NULL,
    parent_scope_id TEXT,
    scope_kind    TEXT NOT NULL,          -- root | main_writer | subagent
    workspace_ref TEXT,                   -- 工作区路径|分支 ref；根检出无分支段
    scope_base_commit TEXT,               -- 文件恢复 / 子作用域建区继承
    integration_base_commit TEXT,         -- 集成 diff / 路径集冲突检测 / 根 reset 目标
    scope_epoch   INTEGER NOT NULL,       -- 作用域代次（废弃递增）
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

- **主键取（根作用域标识, 作用域标识）**：Graph 平面的作用域键不含 run 标识，同一库内多个 run 的同名节点靠树根区分；一棵树的全部行以根作用域标识归属。
- **`seq` 保证遍历序**：`created_at` 的时间精度不足以定序；行首次落表时分配建区序号，同键换代重建不改变序号。重建后的遍历序（根最先、子作用域按建区序）与重建前一致。
- **`abandon_op_id` 识别废弃的重放**：废弃不经操作日志，发起废弃的操作号随目标行落表。同一操作号、同一预期代次的废弃请求再次到达而目标已废弃在下一代，即崩溃前已换代、回执未达的重放，按原结果回执、不再换代；操作号不同（他者先行废弃）照旧按代次不符拒绝。
- **记录行是作用域状态的事实源**：状态、两层代次、工作区引用、双基线与属主一律以行为准，不从检查点行或盘上事实推断。根行随建树落表，先于树运行时对外可用；新建树前清掉同根的残留行（作用域记录与检查点行一并：检查点代次随新树从头起算，旧代行跨代残留会污染查询面——上一代的 `terminal` 行 `workspace_commit` 指向已回收的私有仓）。作用域行在其首次转为 `active` 时写入，`preparing` 不落表（废弃后同键重建的行保持 `discarded` 直到重新 `active`）。闸门状态是进程内瞬态，闸门迁移不落表；重建时一律归 `running`（崩溃的进程没有持有中的闸门）。
- **落表时机**：记录行的每次变化都随动作落表，动作成功返回前受影响的行已在表里；一次动作涉及多行（废弃的目标与后代）时同一事务。写序两类：只改状态的操作（废弃、释放、转待集成）先落表，其中带工作区移除的（废弃、释放）落表之后才移除工作区；含 git 写的多步操作（建区、集成、集成线回退）按 §11 经操作日志记账，记录变更在 git 写落定之后、操作收尾之前落表。生产接线必须装配存储；表未建（库未经统一迁移）时作用域记录显式失败。
- **恢复读表并核对**：重建读出该树的全部行，再与操作日志、盘上事实核对（§11）。检查点行仍是检查点标识、恢复点与 claims 的来源。

`scope_epoch` 标识「这个作用域的第几代实例」，旧回执按 `(scope_id, scope_epoch)` 拒绝；`root_epoch` 只在集成线回退时递增，拒绝基于失效基线的集成与回滚请求。回滚请求的 `expected_epoch` 按操作对象取对应层。

## 8. 集成与冲突检测

### 8.1 两档判定（闸门内执行）

冲突判定由配置项 `traceback.workspace.conflict_policy` 选档（§13），按集成根生效：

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

同一公式覆盖的冲突来源：Graph 并行节点撞（parent_paths = 建区时 `root_integration_head` 之后的集成线变化）；根检出上的外部写入（闸门内先落为根侧提交，同样进入 parent_paths）。

`strict` 档必须覆盖的路径事件（路径出现于双侧变更集即命中，全部拒绝）：modify/modify（即使 hunk 不重叠、Git 可自动合并）、add/add（即使内容相同）、delete/modify、delete/delete 后重建、rename（按旧删+新增计）、目录/文件替换、symlink 与普通文件互换、类型/模式变化。

`git_merge` 档下同一事件集由 merge-tree 判定：modify/modify 不相交 hunk 放行、相交即冲突；add/add 内容相同放行、不同即冲突；delete/modify、delete/delete 后重建、rename 交叉、目录/文件替换、symlink 与普通文件互换、类型/模式变化等 Git 判冲突的事件照常拒绝。

`git merge-tree` 的角色随档位变化：`git_merge` 档它是「同文件是否冲突」的判定器与合并内容生成器；`strict` 档它只在路径集预检通过后作可合并性检查，不承担「是否同文件」判定。符号链接目标内容的修改不经过任何 writer 的 git diff，共享路径无法由冲突检测覆盖。

fault payload：冲突路径、双方身份、双侧 commit、共同基线（`git_merge` 档冲突路径以 merge-tree 报告为准）。集成被拒后按节点的验收失败路径处理（重试 / 继续 / 回滚 / 终止，取节点配置）。

### 8.2 共享路径

- `shared_readonly`、`shared_exclusive` 两类路径不进检查点、不进集成线；只读强制与租约授予 / 回收未实现，目前只是审计约定。
- 内容哈希仅作审计证据（`file_provenance`），不承担多写者识别。

### 8.3 软预检：claims

```yaml
nodes:
  - id: kernel-bringup
    writes: ["op/op_kernel/**", "op/build/autogen/**"]
```

节点建区时登记 claims。`claims.enforce` 与 `conflict_policy` 正交，组合语义固定：

| | `git_merge`（默认） | `strict` |
|---|---|---|
| `claims.enforce: false`（默认） | 只登记；集成时 merge-tree 判定 | 只登记；集成时路径集判定 |
| `claims.enforce: true` | 建区时 claims 相交即拒绝后到的节点建区（事件 `workspace.claim_rejected`，显式开启的硬预检）；集成时仍 merge-tree 判定 | 建区时拒绝 + 集成时路径集判定（最严组合） |

声明与实际不符不阻塞——§8.1 判定是最终防线，`file_provenance` 事后核对记审计事件。不声明 `writes` 的节点只受 §8.1 判定约束。出生声明随 `scope_start` 检查点行的 claims 列落账；集成、冲突、废弃与回收时释放登记。

### 8.4 内层 git 集成（`inner_git: checkpointed`）

内层 git 托管下集成分计划与发布两步，内层冲突在外层引用移动之前判定：

```text
阶段 1：计划（只读判定 + 对象构造，不动引用）
  外层计划 = IntegrationCoordinator.plan_writer_integration(...)
    → 文件 diff / merge-tree / 冲突判定，得集成树；文件冲突 → 拒绝（conflict_kind=files），零改动
    → 写者无 merge 路径变更时外层线不动（空集成）
  内层线 = 单写者规则（见下表）；并行写者都改了内层 git → 拒绝（conflict_kind=inner_git），零改动

阶段 2：发布
  oplog.begin（metadata 记内层线的旧快照与新快照）
  → 单事务 update-ref：外层 integration/line 与内层 line/head 同批移动，崩溃不留单边
  → record_new_head → 根检出同步（外层线不动时跳过）→ integration 检查点行
  → 作用域转 integrated / claims 释放 → oplog.commit
```

**单写者规则**。记 B 为写者建区时的内层状态（`scopes/<键>/<代次>/base`），W 为写者终态的内层状态（`scopes/<键>/<代次>/head`），L 为当前内层线的状态（`line/head`）；「状态」指 HEAD 与 `refs/heads/*`、`refs/tags/*` 的指向：

| 条件 | 结果 |
|---|---|
| W 等于 B | 写者没改内层 git，内层线不动 |
| W 不等于 B，B 等于 L | 内层线指向写者的终态快照 |
| W 不等于 B，B 不等于 L | 并行写者都改了内层 git，拒绝集成，两条线零改动 |

内层线不构造任何提交：下游节点拿到的是写者留下的仓——HEAD、分支、标签、暂存区原样，未提交的改动仍是未提交的改动，与不开隔离时下游所见一致。写者没改内层 git 而改了文件时，它的文件照常并入外层线，下游以内层线的暂存区看到这些改动，状态是未提交。

`conflict_policy` 只影响文件判定；内层冲突不随 `git_merge` 放宽。拒绝通知与 `fault.workspace_conflict` 事件携带 `conflict_kind`（`files` / `inner_git`），内层冲突没有冲突路径；节点按验收失败路径处理，重试的新 attempt 自当前线重建后适用第二行规则。

### 8.5 运行结束发布

运行期间用户仓零修改，用户仓只在发布这一刻被写。自动发布只在 Run 以 `completed` 收尾时尝试一次，入口收敛在 `RunCoordinator.finish_run`（驱动的 `FinishRun` 与终态序列的 `completed` 落账都经它）。

发布条件：用户仓当前的内层状态（HEAD、全部引用与暂存区条目）等于基线内层快照、本 Run 上次发布的快照（`refs/inner-git/published`）或目标快照三者之一。三者都是合法起点：发布之后回滚节点重跑的 Run 再次发布时，用户仓停在上次发布的状态上。暂存区按 `ls-files --stage` 的模式、对象、阶段与路径比较，忽略刷新 stat 缓存造成的字节变化。运行期间用户在根目录提交、切分支、增删改任意引用或改变暂存区即视为漂移。线上快照是「没有仓」时发布跳过（`status=skipped`），不在用户目录初始化仓库。

发布步骤与建区恢复是同一套：根目录没有 `.git` 就 `git init` → 以基线快照的 HEAD 与各引用为排除基准，把目标快照的 HEAD 与各引用可达的对象经 `index-pack` 导入用户仓（只传新对象）→ 按目标快照恢复引用与 HEAD（目标中已删除的引用同步删除）→ 写回暂存区并刷新 stat 缓存 → `refs/inner-git/published` 指向目标快照 → 发 `workspace.inner_git_publish` 事件。发布不进操作日志：重复发布时用户仓状态已是目标，各步无副作用。

| 情况 | 行为 |
|---|---|
| 用户仓状态不是三个合法起点之一 | 不写用户仓；发布状态 `pending`，发事件，Run 照常完成 |
| 对象导入或引用更新失败 | 发布状态 `failed`，Run 落 `failed`（错误串以 `inner_git_publish_failed:` 起头）并保留托管结果与错误 |
| Run `failed` / `stopped` | 不发布；内层线留在私有仓的引用上 |

## 9. 节点回滚

| 回滚类型 | 核心动作 | 编排层附加动作 |
|---|---|---|
| 未合并节点回滚 | 废弃目标作用域及后代 + 在当前 `root_integration_head` 重建（redo on latest integration head），目标 scope epoch+1 | graph：目标节点回 pending、gen+1（reset 集 = `descendants(target) ∪ {target}`；验收失败回滚另含 `failed_node`；target 为动态子图节点时另含父 generator，特例见 §9.1.1）；失效集外作用域零变化 |
| 已合并节点回滚 | 集成线回退到目标检查点的 `integration_commit`（不得用 `scope_base_commit`）+ 保留者按原集成序换序重放 + root epoch+1 | graph：基线谱系含目标集成提交的作用域失效重跑、不含的保留不重跑（§9.2、§9.2.1） |
| 批量节点回滚 | 集成线回退（含已合并目标时）+ 逐目标 `AbandonScope` + 重建，单 operation 整体推进 | graph：受理原子校验与重叠归并、统一失效计划、全部目标共用单一新回滚代（§9.3） |

**验收失败回滚的目标必已集成**：`rollback_to` 被校验为失败节点的严格祖先，而 §5 下祖先 `passed` 等价于集成成功。因此验收失败回滚一律按上表「未合并」行的编排语义执行——废弃目标作用域及后代、在当前集成头重建，目标既有集成成果保留在集成线、不做文件撤回（与改造前共享目录行为一致，§9.1.1 对 generator 的处理即此通则的特例化）；集成线回退只服务显式的已合并回滚请求，不由验收失败回滚触发。

请求参数：`node_id` + `client_op_id` + `expected_epoch`，可选 `scope_id`、`checkpoint_id`、`reason`；已合并目标另需 `expected_root_epoch`。同一 `client_op_id` 重复请求返回原结果；同键携带不同目标 / 检查点返回冲突错误；`expected_epoch` 不匹配拒绝并返回当前 epoch。

### 9.1 未合并节点回滚：异步动作 / 通知状态机

**为什么不能同步**：`driver/op` 是同步驱动调用，链路有三级上界——应答通道 `OP_REPLY_TIMEOUT_S=30s`（`core/run_coordinator.py`）→ 协调器 `_OP_DRIVER_WAIT_S=75s` → 驱动层 `OP_HANDLE_TIMEOUT_S=80s`（`plugin/run_driver.py`）；同步回滚会先撞 30s 应答上界，且驱动接口约定同步方法纯决策。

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
    GD->>RC: RestoreCommitted + PrepareScopeWorkspace（基线 = 当前集成头；首层另做 seed 物化）
    WS-->>RC: ScopeWorkspacePrepared
    RC-->>GD: 通知 → 操作日志收尾、清除 pending_rollback
```

关键性质：

1. **严格局部**：只废弃目标作用域及其后代；失效集外作用域文件与状态零变化；集成线不动。新作用域从**当前**集成头重建——目标运行期间兄弟已集成的修改对新 attempt 可见（声明语义，§17 第 13 项固化）。
2. **scope epoch 递增**：旧 executor 的迟到回执按 `(scope_id, scope_epoch)` 拒绝。
3. **幂等**：`client_op_id` + `expected_epoch`；崩溃后由操作日志核对（§11）。
4. **职责分工**：核心做文件 / 作用域 / epoch；graph 在 `ScopeAbandoned` 后纯决策计算失效与新代。
5. **通用 `plan_restore(target, reason, expected_gen)`**：既有 `plan_rollback` 的前提是 `failed_node` 为 `failed` 且 gen 匹配（服务验收失败自动回滚）；手动回滚、超时后 stopped 节点都不满足——`plan_restore` 承担全部回滚计划计算（reset 集、新代、回滚边、预算），既有 `plan_rollback` 成为其调用方之一；`expected_gen` 不匹配返回 None。`plan_restore` 必须保留动态子图特例（§9.1.1）。
6. **暂停期推进**：节点回滚链（未合并、已合并、批量）不依赖 resume——Run 暂停时协调器在暂停轮跑「维护 decide」：登记态请求照常发出废弃 / 回退动作，工作区回执照常落账；维护 decide 只消费回滚链回执（`ScopeAbandoned`、`IntegrationLineRetracted`、`WorkspaceActionFailed`），成员事件与不属于回滚链的回执仍滞留到 resume 后处理，也不调度、不复位成员、不评估终局。维护 decide 只在驱动确认暂停语境后运行（PAUSED 控制已送达，或重启恢复时按持久化状态恢复），置档与控制送达之间的窗口里驱动会按运行态调度。Run 保持暂停直到外部 resume，任一步失败时 Run 仍是暂停态、操作置 failed 留因，不会出现「只回滚了一半的 Run 在跑」。图状态在暂停期落账后保持 paused（有失败节点保持 failed）。**链未落账的显式未合并目标不被调度**：链的废弃动作进行中目标若被调度（他者把它重排为 pending），重试路径的欠账清理会抢先废弃同一作用域、链自己的废弃按代次失败；目标须等切片落账（映射已清）后再由常规调度起步。
7. **完成判据分两态**：运行中完成 = 目标新工作区就绪（或编排终态化）；暂停态完成 = 编排落账完成（旧写入已停止、旧作用域已废弃或集成线已回退、失效任务已重置到新代、旧 session 绑定已解除、状态已持久化），新工作区在 resume 后节点起步时自当前集成头建立。回执以 `rebuild` 字段区分：`ready`（新工作区已就绪）、`deferred`（暂停态完成，工作区待 resume 后建立，建立后回写为 `ready`）、`terminalized`（目标被编排终态化，无新工作区）。两态下「succeeded」都表示回滚本身已完成，外部据此刻决定 resume。
8. **内层 git 一并回到建区时刻**（内层 git 托管）：移除工作区前，该代次还没有内层快照且工作区里有仓时先捕获一次。`refs/inner-git/scopes/<转义作用域键>/<代次>/head` 永不删除，就是回滚备份引用，被撤销的提交可据此找回；`workspace.inner_git_rollback` 事件给出引用。新工作区的内层仓自当前内层线恢复：`git log` 不含被撤销的提交。
9. **运行态受理即推进**：Run 运行中经应答通道登记回滚，操作改变了驱动状态即算本轮活动，协调器当轮跑 decide——与暂停轮以同一事实触发维护 decide 对齐，链的登记态推进不等无关事件。
10. **重置节点活动时结束在跑进程**：运行态回滚（未合并、已合并、批量、验收失败）落账重置节点活动时，对 reset 集中仍在跑 bash 进程的节点发 `KillProcesses`；同一轮动作按序派发，旧进程退出先于新一轮建区与启动进程。暂停期不发该动作，免挂起到 resume 后误杀新一轮进程。

### 9.1.1 动态子图（generator）目标的回滚特例

动态子图是 graph 驱动的既有能力：子图节点按归档代恢复；`plan_rollback` / `apply_rollback` 已实现本特例，`plan_restore` 原样保留——否则按 §9.1 公式字面实现会把 generator 一并打回 pending、触发子图重新生成，语义错误。

**适用条件**：target 是动态子图节点（`state.subgraph_parent(target)` 非空；归属按 `subgraph_node_ids` 显式判定，不靠节点 id 中的 `:` 推断）。

**语义**（与现码对齐）：

1. reset 集 = `descendants(target) ∪ {target}`，另加父 generator——generator 计入 reset 集并与其他节点共用同一新回滚代（`new_gen`），但**立即置回 `passed`：不重新编排、不重新生成子图**。
2. generator 已生成的子图**不废弃**（废弃清单排除 `parent_gen_node`）；reset 集中**其他** generator 节点的旧子图照常废弃（重新生成才能合并新拓扑）。
3. 回滚边记在 generator 上：`(parent_gen_node, old_parent_gen) → (parent_gen_node, new_gen)`，而不是默认的 `(failed_node, failed_gen) → (target, new_gen)`。
4. 主图下游（descendants 内）一起 reset；子图重跑通过后这些下游重新运行。

**作用域树映射**：generator 没有新 attempt——其作用域与已集成成果（含已合并子图节点的集成）保留，仅子图目标节点及其后代的作用域被废弃并从当前集成头重建。这与「未合并回滚不动集成线」一致：generator 的产物既已集成，自然包含在新基线中。

### 9.2 已合并节点回滚（选择性保留：换序重放）

失效集按**基线谱系**计算而非线上位置：已集成写者的 `integration_base_commit` 祖先链含目标的集成提交 → 失效重跑；不含 → 保留，其集成 diff 按原集成序重放到回退后的线上（安全性论证与边界见 §9.2.1）。同一异步状态机，核心动作为 `RetractIntegrationLine`（回退集成线到目标 `integration_commit`）+ 保留者重放 + 逐失效作用域 `AbandonScope`（**先校验后 reset，拒绝发生在任何改动之前**）：

```text
PREPARED(expected_root_head, expected_root_epoch)
→ [闸门] 冻结根检出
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
→ IntegrationLineRetracted 通知 → graph 失效集任务重跑、保留者不重跑 → 新代重建 → 操作日志收尾
  （graph 按在册映射对回失效节点；建区回执未到的节点按作用域键对回，其迟到建区回执作废）
```

旧 root epoch 的回滚请求与失效基线集成请求一律拒绝（换序省的是重跑，不是代次纪律）；基线谱系未失效的活动写者在集成时若 `integration_base_commit` 仍是当前父头的祖先则照常放行（不改其 `root_epoch` 字段），验收通过后以原基线做三方合并集成。各路径策略按 §4 恢复（checkpointed 随检查点、rebuildable 留空且不重跑脚本、shared_* 与 external 不在恢复范围）。

**内层 git 托管下回退是双线的**：回退点的内层快照取自回退点所属目标的建区快照（即其 `scope_start` 检查点行的 `inner_git_commit`），保留者按原集成序逐个套用 §8.4 的单写者规则——写者没改内层 git 则跳过，改了且建区状态等于当前线则接管；任一保留者改了内层 git 而建区状态不等于当前线时拒绝整个回退（零改动，点名保留者）。外层新线与内层线算定后记新头，把两条线的引用放进同一个 `update-ref` 事务，随后根检出同步、`integration` 检查点行（`status=retracted`）、失效作用域废弃（移除工作区前按 §9.1 第 8 条补捕获）。外层线不动时内层线也不动。

**空集成作用域**（验收通过但未改动 merge 路径文件、集成线上没有集成提交）不阻塞回退，也不引入多余线动作：作为回退目标时无集成提交可撤——不参与回退点与谱系基准、免线位置与区间校验，直接进失效集废弃重建；目标集全部为空集成时回退点即当前集成头，线与根检出不动，root epoch 不推进（根代次只随线动：线不动时活动写者基线仍属当前代次，其集成照常受理，不因旧代次被拒）。作为保留者时线上无成果可重放，原样保留。保留者重放集为「最晚一条集成提交严格晚于回退点」的作用域——回退点之前的集成原样在线，不重放、不重复落提交；同作用域多次集成、回退点落在两次集成之间时按最晚一条判定（最早一条已不代表线上现状，撤下的是后一条）。空集成判定须以作用域分支对建区基线在集成路径上确无变更核对：分支仍带集成路径变更而线上无集成提交时显式拒绝，不静默按空集成跳过（提交信息前缀解析错位时真实改动不得留在线上）。

### 9.2.1 换序重放的安全性论证与边界

典型场景：并行写者 A、B 从同一基线 H0 各自建区，A 先过验收先集成；回滚已集成的 A 时保留 B——由于集成顺序本来就是任意串行化点（谁先过验收谁先集成），换序重放 B 是安全的。论证分三层：

1. **B 的被验证产物与 A 物理无关**：B 的 worktree 从 H0 检出，从未包含 A 的内容（可见性不变量：作用域只见建区时的树）；B 的 verifier 签收的就是 `H0 + diff(B)` 这个状态。
2. **重放后的线恰好就是 B 被验证的状态**：重建线 = reset 到 H0 → 应用 `diff(H0, B.head)`——diff 套在 B 自己的基线上必然干净（构造性，非运气），且结果树（merge 路径集）逐字节等于 B 的 worktree 终态，即当初验收通过的内容。
3. **收敛性**：A′ 从新头（含 B）重建后若改了与 B 相同的文件，集成时走 merge-tree 三方合并（base = A′ 的基线）——不相交 hunk 的三方合并内容可交换（先 A 后 B 与先 B 后 A 同结果）；不可交换的事件对（delete/modify、add/add 不同内容、类型 / 模式互换等）在第一遍 B 集成时已被 §8.1 两档冲突检测挡掉——能出现在已集成线里的组合都是可交换组合。

机械澄清：git 里「换序」不是移动提交对象（SHA 由父与内容决定，换父必换 SHA），实际为 reset 到 H0 + 重放 B 的 diff 生成新提交——B 的线提交 SHA 必变，`root_integration_head` 更新；B 自己的分支、worktree、检查点行不受任何影响（它们引用的是 B 自己的分支提交，不是线提交）。

**一般情形（保留者基线早于回退点）**：上面第 2 层只对「B 与 A 同基线、回退点 = 该基线」成立。保留判据放宽为「B 的基线谱系不含 A 的集成提交」后，B 的基线 H_B 可能严格早于回退点 T（= A 的建区基线）。此时重放是把 `diff(H_B, B.head)` 以 H_B 为三方基、套在 T 上，等价于「去掉 A 之后把 B 原来的集成重做一遍」：

- 结果树一般**不等于** B 的 worktree 终态，而是 `T + diff(H_B, B.head)`——B 的产出叠在回退后的线上（线含 B 未见的其他保留者成果），这是预期语义。
- 重放**可能冲突**。B 原集成之所以干净，可能是某个现在被失效的写者的修改掩盖或吸收了碰撞（反例：z 把某行 foo→baz；a 基线含 z，把该行改回 foo；b 基线早于 z，把该行 foo→qux——b 集成时三方基为 foo、线上为 foo，干净合并为 qux；回滚 a 后重放 b，三方基 foo、线上 baz、b 为 qux，冲突）。线历史本身并不保证「去掉任一写者后其余写者仍可重放」。
- 冲突时**零改动拒绝**：新线先在对象库内构造，任一重放步冲突即在任何引用移动之前抛错——线头、根检出、根代次、作用域记录全部不变，操作意图当场放弃，同操作号可重试，之后其他集成照常。
- 调用方的两条出路：把冲突的保留者一并纳入回滚目标（回退点前移到更早的基线，冲突写者随之失效、不再重放），或者放弃本次回滚改为从头运行。错误信息点名冲突的保留者作用域与冲突路径。

边界（换序不适用 / 救不了）：

| 情形 | 说明 |
|---|---|
| 保留判据 | 不是「同 commit」，精确判据是「B 的基线谱系（`integration_base_commit` 祖先链）不含 A 的集成提交」；同基线只是特例，一般情形见上 |
| B 的 DAG 下游 D（已跑） | D 建区晚于 A 集成 → 基线树含 A → 无法证明未消费过 A → 仍要重跑；换序只救基线谱系不含 A 的写者，不沿 DAG 往下传递 |
| root_epoch | 照样 +1：语义基线变了，旧 epoch 的回执 / 集成 / 回滚请求照旧拒绝——换序省的是重跑，不是代次纪律 |
| 多个保留者 | 按原集成顺序重放（顺序本身任意，取原序最忠实，冲突检查序列可复现） |
| B 尚未集成 | 不涉及换序——那是未合并回滚（§9.1），线不动，B 之后正常集成即可 |
| B 尚未集成而 A 已集成 | 不重跑、不换序：B 的作用域与记录行不变，集成时其基线仍是回退后集成头的祖先，照常以原基线三方合并集成 |
| 语义纠缠但文本干净 | 不存在：B 的 worktree 里没有 A 的内容，B 不可能引用 A 新增的函数 / 文件；「文本干净但语义依赖 A」的状态在 B 的验证环境里组装不出来 |

谱系判据的数据源 `integration_base_commit` 已随作用域记录落表（§7），无需预留字段。

### 9.3 批量节点回滚（单请求多目标）

一次回滚请求携带多个节点目标，未合并与已合并目标混合支持；受理原子、重叠自动归并、单 operation 整体追踪。目标必须对应节点主写者作用域及其 `scope_start` 检查点。

**请求形态**：`rollback_nodes` op——`targets: [{node_id, scope_id?, expected_epoch, checkpoint_id?}, ...]`、请求级 `expected_root_epoch`（含已合并目标时必填）、`client_op_id`、`reason`。幂等键仍为 `client_op_id`：同键重放返回原操作记录与当前状态；同键携带不同目标集或参数返回冲突错误（参数比较按原始请求，不做归并后比较）。已合并目标的 `checkpoint_id` 约束与单目标链一致：须为本作用域的 `scope_start` 行，缺省取 `{scope}:scope_start:e{epoch}`。

**受理面（全量校验，任一不合格整体拒绝、零改动）**：

1. traceback 未开启 → 拒绝。
2. 幂等重放检查先于一切在册性校验（对齐 §9.1）。
3. 每目标：节点存在；有在册作用域（无有效检查点拒绝）；`scope_id` / `expected_epoch` 与当前映射匹配；任一目标为 passed 时请求必须携带合法 `expected_root_epoch`。
4. 重叠归并（归并结果记操作记录 `merged_from`，可审计）：
    - 未合并目标间：`v ∈ descendants(u) ∪ {u}`（回滚祖先已隐含重置后代）→ v 归并入 u。
    - 跨桶 DAG 包含：已合并目标 `v ∈ descendants(u) ∪ {u}`（u 未合并）同样归并入 u——`run_on_failure` 下游可以在祖先 failed 时通过验收并集成，单目标回滚 u 的 reset 集本就含 v（§9.1），拒绝会造成「拆开多次单目标请求能成功、合成一次批量请求被拒」的语义倒退。归并的语义后果：v 从「已合并回退」（撤集成线）改判为「未合并编排语义」——其集成成果保留在集成线、随 u 的新 attempt 基线重跑（batch(u, v) ≡ rollback(u)，而非 rollback(u) + 已合并回滚(v)）。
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

**范围与还原语义**：外部控制方给出 `nodes`，本仓的 reset 集是请求集的闭包再加谱系连带——DAG 后代、父 generator、已合并目标的基线谱系连带，并且互相包含的目标自动归并。范围不由请求集原样决定：worktree 模型下谱系连带只有本仓能算（判据是作用域建区基线与目标集成提交的 git 祖先关系，主图依赖算不出来），不扩会把消费过被回滚产物的写者留在集成线上。是否还原文件由目标状态决定，请求里的 `checkpoint_id` 只校验、不选模式：已合并目标回退集成线、未合并目标废弃工作区后在当前集成头重建；没有「只重置编排、不动文件」的模式（验收失败回滚的 `rollback_to` 是内部路径，§9）。外部控制方的核对方式是「回执与请求核对」：`reset` 等于请求集即按请求原样执行，不等则按回执的实际范围决定继续还是放弃。

**回执**：操作记录的对外视图（受理应答与状态查询共用）携带可核对字段，`nodes_rollback` 事件同步携带：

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

**代次与记账**：预分配共享 new_gen 在谱系失效计划首次落账时分配（= 当时 `max_gen()+1`）并记入操作记录，后续切片复用；无已合并桶时不预分配，首张废弃回执的切片落账时新鲜分配。切片落账前做单调性核验（`reset_rollback` 无条件赋代，单调性由落账前核验保证，不依赖 store 侧守卫）：切片 reset 集内任一节点当前代次 ≥ 预分配代 → 不再使用预分配代——目标自身已被他者回滚推进（已 reset 到新代、映射已清）的切片跳过落账并记入操作记录（其编排失效已被他者计划覆盖、作用域已被本链物理废弃，两侧一致）；其余情形该切片以新鲜代次落账并在操作记录标注。**代次单调（§2.1 不变量 3）优先于「全部目标共用同一代」**。root epoch 随线动 +1（目标集全为空集成、线不动时不推进，活动写者基线仍属当前代次）；各失效作用域 scope epoch 各自 +1；回滚边与预算按各显式目标分别记（`(target, old_gen) → (target, new_gen)`，手动 / 超时回滚的触发节点即目标自身）。

**动态子图（generator）批量交互**（§9.1.1 特例的推广）：

- 批量失效计划的计算约定为「集合并 + 单代赋值」：先按 §9.1 / §9.1.1 规则逐目标算 reset 集（含父 generator 归属）取并集，再统一赋共享 new_gen，不逐目标各自赋代；并发交错下的切片改代是单调性核验的例外（见上）。
- 同一 generator 下多个子图节点目标：父 generator 进 reset 集一次、共享 new_gen、编排后立即置回 passed、其子图不废弃；generator 上的回滚边只记一条 `(G, old_parent_gen) → (G, new_gen)`，各显式子图目标仍各记自身回滚边。
- generator 自身为未合并显式目标时按 §9.1 通则处理（reset 集 = descendants ∪ 自身，无父 generator 特例），逐目标计算并集天然覆盖。
- 显式目标含 generator（passed，已合并桶）+ 其子图节点（未合并，基线谱系必含该 generator 的集成提交）：子图目标按跨桶谱系归并随动失效。

**崩溃恢复**：任意相位崩溃退登记态重发，链内动作号稳定（`rb-retract-<seq>` / `rb-abandon-<seq>-<idx>`），核心侧同操作号幂等缓存作后备，不产生二次回退或重复废弃（§11 三态核对不变）；已落账的失效计划随驱动状态快照持久化，恢复后不重复落账。

**与单目标 op 的关系**：`rollback_node` 保留原语义与消费面（目标状态决定走未合并链还是已合并链）；`rollback_nodes` 的 targets 长度为 1 时与对应单目标链语义等价。rebuilding 收尾的「编排终态化」分支同时覆盖单目标链的存量边界（目标被失败传播置 skipped 后操作悬挂在 rebuilding），单目标链同步受益。

## 10. 当前定义重载

`reload_definition` 让修复后的工作流定义进入**现有** Run：由插件工厂重读当前 YAML、角色与 Skill 并翻译，驱动只换定义侧装配——节点状态、回滚代、作用域映射与产物原样保留，不新建 Run。

- **受理条件**：仅暂停态（运行中换装会与进行中的执行交错出半个现场）。
- **允许的变化**：新增节点（初始为 pending）；修改既有节点的定义。
- **拒绝的变化**：新定义删除或改名既有主图节点——既有状态无处安放，不静默丢弃；新定义改动了工作区配置而本 Run 已发过工作区动作（见下条）。
- **子图**：运行期合并的子图节点不在新程序 DAG 里，按工厂预案原样合回。
- **工作区配置**：尚未发过工作区动作时（工作区树未建立）随新定义重算，树按首个建区动作携带的新配置建立。已发过工作区动作（建区、废弃、回退、终态提交、集成任一）后配置随树固定——私有仓、集成线与作用域记录都按建树时的清单解释；新定义改动了 `traceback` 总开关、`conflict_policy`、`inner_git`、`retain_after_merge`、`claims.enforce` 或 `manifest` 任一项即拒绝重载，不让变更静默不生效（调用方会以为清单已修而实际没有）。要换配置须新建 Run。
- 应答携带 `reloaded`、`workflow`、`added_nodes`、`node_count`，并发 `definition_reloaded` 事件。

**与回滚是两步**：`reload_run_definition` 同步返回换装结果，回滚异步。两步之间没有整体原子性，失败语义如下——换装被拒：Run 保持原定义与暂停态，零改动，重载可重试；换装成功、回滚受理被拒（如代次不符、目标无在册作用域）：Run 暂停中新定义已生效、节点未动，换装没有单独的撤销手段，调用方可修正参数重发回滚，或把源文件改回再重载一次；两步都受理、回滚执行失败：见 §12.1。两步都在 Run 暂停期内发生，任何失败都不会让 Run 带着半个现场运行；合并为单 op 的接口形态待与外部控制方约定后另定。

## 11. 崩溃恢复：三阶段 saga

Git 与 SQLite 无法原子提交；所有多步操作纳入统一操作日志（`core/workspace/oplog.py`）。提交前哈希不可预知，故分三阶段：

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
| 崩溃在 commit 后、GIT_WRITTEN 前 | 核对预期 ref 上的提交：`parent == expected_old_head` 且 message 中 `client_op_id` 唯一匹配 → 补记新头继续落账；不能唯一确认 → 停止报告分叉 |
| 其他任意值（含 HEAD 已前进到后续合法提交） | **停止自动恢复并报告分叉**——回退会删除后续合法成果，禁止 |

各操作的步骤链与恢复要点：建区（有意图无作用域记录 → 清理半成品——工作树与本次创建的分支，旧代次分支保留）；检查点（等于 new head → 补行；未记 new head → 判据核验；否则检查点不存在）；集成（同三态判据）；集成线回退（须同时精确匹配 root head 与 epoch 且目标通过 §9.2 校验才补账；补账先把根检出幂等重同步到已生效新头——引用推进与检出同步是两步，停在中间态时不重同步会让下一次根侧状态提交把旧线内容当未提交变化落回线上）。操作号 = `client_op_id`，全链路透传。

内层 git 托管下集成与集成线回退移动两条线的引用，放进同一个 `update-ref` 事务；操作日志不另记内层头，只在 metadata 里记内层线的旧快照与新快照：

| 操作 | 顺序 | 崩溃恢复 |
|---|---|---|
| 集成 | 引用事务 → 记新头 → 根检出同步、`integration` 检查点行 → 落账 | 事务未落：两条线都在旧头，意图放弃、同号可重试；事务已落、新头未记：外层头变化时按上表的提交判据核验补记新头；外层空集成但内层线前进时，按 metadata 的内层旧、新快照确认事务已落，补记未变化的外层头；之后只补账（根检出同步与 `integration` 行按操作日志里的快照落定）。两条线必须与「事务未落」或「事务已落」的一种组合精确一致，否则报告分叉 |
| 集成线回退 | 记新头 → 引用事务 → 根检出同步、`integration` 检查点行、根代次、失效作用域废弃 → 落账 | 新头已记而事务未落：补账用同一个发布函数把两条线移到已记新头——已是目标值的引用跳过，各引用仍取旧值才移动，出现第三方值即停止并报告分叉；其余同现有的补账路径 |

发布不进操作日志：它的各步在用户仓状态已是目标时无副作用（规则见 §8.5）。

**重建触发**：树配置随全新建树落盘到树目录（先于私有仓根引用）。树不在内存时，不携带配置的工作区动作（废弃、回退）、产物读取与作用域查询按盘上配置重建；run 已无运行时（终态）或盘上没有树配置（未开启工作区隔离）时不重建，按各自语义结束。建树按运行时互斥：建树窗口里并发到场的重建者等待后直接取到已登记的树，只建一次。

**构造与检查时机**：树运行时的构造函数只装配对象，不起子进程、不读盘；两处检查落在首次用到的时候。

| 阶段 | git 版本探测 | 操作账加载 |
|---|---|---|
| 启动（全新建树） | `WorkspaceTreeRuntime.initialize()` 入口先 `await integration.require_git_version()`，早于树配置与私有仓落盘 | 首个读写操作账的工作区动作触发，在工作线程读盘 |
| 恢复（私有仓已存在） | 同上，早于深度恢复 | 深度恢复「对操作日志」一步的 `pending_operations()` 触发，同样在工作线程 |
| 执行 | 协调器的每个 git 入口先查已探测标记，未探测才探测 | 加载完成后的访问只读内存 |

- 版本探测每个协调器实例至多成功一次（未探测 → 已满足）；git 缺失、版本过低或输出无法解析时每次都抛 `IntegrationCoordinatorError`、不置位，环境修复后重试即重新探测。探测中被取消不置位，此时尚无任何落盘。
- 操作账的读写入口共七个，都先确保已加载：`begin`、`record_new_head`、`commit`、`abandon`、`resolve`（读行并写行）、`get`、`pending_operations`（只读）。加载按实例单飞一次（未加载 → 已加载）；加载中被取消不置位，下次访问重新加载。记账落盘（`_persist`）仍是事件循环上的同步整账重写（§15）。

内层 git 托管的检查时机：全新建树的前置校验见 §3.2；恢复时核对基线内层快照与内层线快照在册；建区前核对内层线快照在册；集成前核对外层文件计划与单写者规则；回退前核对回退点与各保留者的建区、终态快照在册并套用单写者规则；发布前核对用户仓状态是合法起点。

**作用域记录核对**（工作区树运行时不在位时的重建）：

1. **读表**：从 `scopes` 表读出该树的全部行（§7）装入作用域记录——状态、两层代次、工作区引用、双基线与属主取自行，根代次取自根行；闸门状态归 `running`。装载校验恰好一个根、父子引用闭合且全部行自根可达——环或根外游离行会让遍历静默漏行甚至挂死，显式失败、不装载。
2. **对操作日志**：挂起操作按上表三态在其所在的引用上核对（建区的新头在新作用域分支、集成在父作用域引用、集成线回退在集成线），分叉即停。核对通过（操作已生效）后把操作的记录变更补到行上，再完成操作收尾：

   | 操作 | 记录变更 |
   |---|---|
   | 建区 | 只做操作收尾，不补行：半成品作用域不进作用域记录，由编排层重发建区 |
   | 集成 | 该作用域转 `integrated`；内层 git 托管下另补根检出同步与 `integration` 检查点行 |
   | 集成线回退 | 根检出幂等重同步到已生效新头，根代次 +1（线未动则不推进），失效作用域各自废弃换代；内层 git 托管下先用同一个发布函数把两条线移到已记新头，并补 `integration` 检查点行 |

   意图未生效的操作直接放弃，行不动。补账幂等：行已是后果形态时跳过。
3. **对盘上事实**：`active` 与 `awaiting_integration` 的作用域，工作区目录与分支必须在，不在即作用域损坏，显式失败、不做推断回落；内层 git 托管下还要求作用域索引在盘。`integrated`、`released`、`discarded`、`conflicted` 的行，工作区在不在盘都不改状态，其中 `released` 与 `discarded` 的行若工作区仍在盘（记录已落表、工作区移除未完成的崩溃窗口），按记录移除工作区、分支保留；内层 git 托管下移除前同样先补捕获该代次的内层快照。

表里没有该树的根行而盘上有树配置，按建树未完成显式失败，报错说明原因；不迁移、不推断。检查点行不在此重建，仍由检查点记录承载：claims 从检查点行的声明列重新登记。内层 git 托管的树另核对基线内层快照与内层线快照都在，缺失即报告分叉、拒绝恢复。

## 12. 与外部修复闭环的衔接

修复方（RSI）经适配器通过 HTTP 控制 Run：任务超时后暂停 Run、导出证据、诊断并修复、把修复后的定义与回滚交给 Run，再从断点继续；整张 Graph 完成后按配置用修复后的源码从头开始下一轮。

### 12.1 闭环序列

1. **发现超时**：节点累计超时由适配器从 Run 事件流自算——以 `node_history` 的 running 起步 / 终态冻结、`graph_paused` 暂停不计时、更大 gen 重新计时；`run_events` 持久，重启后保留；阈值读工作流 yaml。子代理超时沿用既有的 progress / stop 回调检查（`fault.subagent_timeout`）。适配器把两者同级映射为修复方的超时信号；Run 身份取事件行的 `run_id`，节点身份取 `node_history` 的节点字段。
2. **事件完整性**是自算的前提：`node_history` 覆盖全部相位且 bash 节点派进程即发 running、携带 gen / attempt / session / timestamp；`graph_paused` 与图终态事件在场。
3. **运行中事件的检查点引用**：`node_history` 的 `running` 事件携带 `checkpoint: {kind: "git", ref, commit}`，`ref` 即该次尝试所用作用域的 `scope_start` 检查点标识，可直接作为回滚请求的 `checkpoint_id`；同一节点重试时作用域换代、`ref` 不同；暂停后复用会话的续跑不是新尝试，不产生新检查点、`ref` 不变。未开启 traceback 或节点尚未建区的事件不带该字段。
4. **暂停与导出**：适配器请求暂停并确认处理中的执行停止，再导出本轮运行目录作为证据。
5. **应用修复**：修复方把通过验证的 patch 应用到工作流分支；适配器调用 `reload_run_definition`（§10）让当前定义进入现有 Run，随后请求 `rollback_node` 或 `rollback_nodes`（异步，返回 operation_id）。
6. **轮询至完成，不先 resume**：先 resume 再等回滚会让 Run 带着旧现场运行，失败时留下只回滚了一半的 Run。轮询 operation 至 `succeeded` 或 `failed`：`succeeded` 后核对回执——`reset` 与请求集核对（不等则按回执的实际范围决定继续还是放弃）、`discarded` 是 generator 的旧子节点、`restored` 逐目标写明还原方式、`new_gen` 前进；任一条不符放弃续跑，改为从头运行。`failed` 时 Run 仍是暂停态，按错误决定重试、换目标或从头运行。回滚在暂停期推进并完成（§9.1 第 6、7 条），Run 全程保持暂停；现场按「最大一致前缀」结束，不得带着半个现场 resume。
7. **断点继续与下一轮**：回滚完成后 resume：目标及被重置的节点在新代次运行，通过本代验收后下游按依赖继续；再次超时回到第 1 步。整图完成后按配置用修复后的源码、新 Run 从头开始下一轮。

回滚完成 = 旧写入已停止、文件恢复成功、应重做的任务已重置、旧 session 与验收绑定已解除、新代次状态已保存；任一步失败保持停止并记录原因。回滚不判定修复效果，效果由随后真实执行和验收确认。

**故障词表**：`fault.workspace_conflict` 与 `fault.scope_quiesce_failed` 是 run 平面故障事件，适配器把它们与超时信号同级映射为停止信号；诊断证据里的 merge-path diff 即「谁改了什么」。

### 12.2 本仓提供的能力

1. **子代理超时检查**：沿用既有 progress / stop 回调检查。
2. **节点累计超时**：不在本仓，由适配器从 Run 事件流自算。
3. **事件完整性**：见 §12.1 第 2 条。
4. **节点起步前检查点**：开启 traceback 后每个节点执行前自动打 `scope_start`；未开启或无有效检查点时拒绝文件回滚。
5. **Graph 回滚**：节点级；失效范围 = 回滚目标及其 DAG 后代（验收失败回滚另含失败节点），已通过的其余并行分支按基线谱系决定保留；新会话属原 Graph 新代次；重复请求幂等，旧代事件不影响新代。
6. **在原 Run 中加载修复并继续**：见 §10；恢复失败时保持暂停，不带半个现场继续。

### 12.3 案例在本模型下的行为

以「节点内重复构建与回归耗时过长」的修复任务为例：

| 案例要素 | 形态 |
|---|---|
| `$WORK_DIR/op/build/` 旧打包产物 | `writer_local + rebuildable`（确定性重建脚本 + 验收；无法保证则改 `checkpointed`；脚本重建未实现，§15） |
| 节点超时 → 回滚 → resume | §9.1 异步状态机 |
| 探测读外部安装（工具链、硬件） | `external`：固定脚本重建核对 |
| 上游与本任务并行写同一文档 | claims 预检（`claims.enforce` 开启时）拒绝；默认只登记，集成时按 §8.1 档位判定 |

## 13. 配置

workflow YAML 顶层：

```yaml
traceback:
  enabled: true                  # 总开关：不开则无检查点、回滚请求明确拒绝
  mode: workspace                # 仅支持 workspace；其他值等同未开启
  workspace:
    inner_git: off               # off（默认）：节点是外层 worktree，内层 git 只留基线归档
                                 # | checkpointed：节点用工作区自己的 .git，检查点/集成/回滚/发布带内层 git 状态（§3.2）
    retain_after_merge: false    # 集成后默认释放节点工作区；true 保留
    conflict_policy: git_merge   # git_merge（默认）：三方合并干净即放行、真冲突报错
                                 # | strict：路径集重叠即 fault.workspace_conflict
    manifest:
      merge: []
      writer_local: ["**/build/**", "**/__pycache__/**", "**/*.log"]
      shared_readonly: []
      shared_exclusive: []
      external: []
      rebuild_scripts:           # rebuildable 必须给出脚本 + 验收，缺省按 checkpointed；脚本暂不执行（§15）
        "op/build/**": {cmd: "tools/rebuild-op-build.sh", verify: "tools/verify-op-build.sh"}
  claims:
    enforce: false
```

节点级：`writes: [glob...]`（§8.3）。

`inner_git` 与 `conflict_policy`、`retain_after_merge`、`claims.enforce`、`manifest` 一样属于建树时固定的配置（§10）；非法词面在树运行时构造时 fail-fast，不静默取默认；旧 `tree-config.json` 缺该键时按 `off` 读回。不使用 `history_import: readonly` 这个旧名：它只是未实现的死配置（#80），且只表达「看历史」，不覆盖提交、检查点、回滚与发布。

无法安全建区一律 fail-fast 拒绝，不设降级档。

## 14. 对外接口

### 14.1 动作 / 通知协议

graph 驱动与内核之间经 SDK（`plugin/workspace.py`）的动作与通知交互；RunCoordinator 是唯一执行者（唯一 I/O 手），驱动纯决策。

| 动作（编排层 → 核心，经宿主执行） | 语义 | 通知（核心 → 编排层） |
|---|---|---|
| `PrepareScopeWorkspace(config, scope_key, client_op_id, parent_scope_id?)` | 闸门确认父静止 → 从父当前头建子工作区（含物化）；节点声明的 `writes` 随建区登记，claims 强制档在此预检 | `ScopeWorkspacePrepared(scope_id, scope_epoch, base_commit)` |
| `CommitScopeTerminal(scope_id, client_op_id)` | 闸门内提交节点终态文件态，落 `terminal` 检查点 | `ScopeTerminalCommitted(...)` |
| `IntegrateScope(scope_id, client_op_id, receipt?)` | 父闸门内串行集成；预检不过发 `fault.workspace_conflict`，集成不发生 | `ScopeIntegrated(...)` / `ScopeIntegrationRejected(...)` |
| `AbandonScope(scope_id, expected_scope_epoch, client_op_id)` | 废弃作用域及后代工作区，scope epoch+1，代次不符拒绝（§9.1 未合并回滚的废弃步；§9.2 失效传播；节点重试前的欠账清理） | `ScopeAbandoned(scope_id, new_scope_epoch)` |
| `RetractIntegrationLine(targets, expected_root_epoch, client_op_id)` | 已合并回滚的集成线回退（§9.2）：每项目标为作用域与其 `scope_start` 检查点；先校验后 reset、保留者换序重放 | `IntegrationLineRetracted(...)` |
| `RestoreCommitted(scope_id)` | 编排层确认失效计划已持久化——此前核心不得重建工作区（§9.1 定序保证） | 无独立通知；紧随的 `PrepareScopeWorkspace` 回执即确认 |
| （检查点由核心在生命周期点自动打） | `scope_start` / `terminal` | 随建区与终态提交的通知一并到达 |

动作用法：未合并回滚（§9.1）= `AbandonScope` →（编排层持久化失效计划）`RestoreCommitted` → `PrepareScopeWorkspace`；已合并回滚（§9.2）= `RetractIntegrationLine` + 逐失效作用域 `AbandonScope`；批量回滚（§9.3）= `RetractIntegrationLine` + 逐目标 `AbandonScope`，单 operation 整体推进。任何动作失败都以 `WorkspaceActionFailed(action, client_op_id, error)` 回投，不静默降级。

内层 git 托管扩展现有通知、不新增动作：`ScopeIntegrationRejected` 增加 `conflict_kind`（默认 `files`，旧调用方无感），取值 `inner_git` 时冲突路径为空，编排层不解析，只透传给事件。

### 14.2 驱动 op 与 CoreAPI

| 入口 | 内容 |
|---|---|
| driver op `rollback_node` | 单目标回滚：`node_id`、`client_op_id`、`expected_epoch`，可选 `scope_id`、`checkpoint_id`、`expected_root_epoch`、`reason`；只登记，立即返回操作记录 |
| driver op `rollback_nodes` | 批量回滚（§9.3） |
| driver op `get_operation` | 按 operation_id 查询操作记录 |
| `RunApi.list_run_scopes(run_id)` | 作用域查询；树不在内存时按盘上配置重建；未开启隔离或 run 已无运行时为空列表 |
| `RunApi.list_run_checkpoints(run_id, scope_id=None)` | 检查点查询（`scope_checkpoints` 行，可按作用域过滤） |
| `RunApi.get_run_operation(run_id, operation_id)` | 操作状态查询 |
| `RunApi.request_run_rollback(...)` / `request_run_rollback_nodes(...)` | 转发对应 driver op；显式给出的 `checkpoint_id` 先对 run 的检查点记录核验存在 |
| `RunApi.reload_run_definition(run_id, program_path=None)` | 重读当前定义并换装（§10）；`program_path` 缺省重读 run 的原始程序位置 |

操作记录的对外字段：`operation_id`、`client_op_id`、`kind`（`rollback_node` / `rollback_integrated` / `rollback_nodes`）、`phase`（`pending` / `retracting` / `abandoning` / `rebuilding` / `succeeded` / `failed`）、`error`、`new_gen`、`new_root_epoch`、`reason`、回执字段（§9.3）；批量记录另带 `targets`（归并后目标集）与 `merged_from`。

### 14.3 HTTP

内核已提供 `POST /api/v1/runs/{id}/driver/op`（请求体 `{"op", "args"}`；run 不存在 404，驱动侧异常 503）与 `GET /api/v1/runs/{id}/events`（游标翻页）。作用域 / 检查点 / 操作查询、回滚受理与定义重载的专用路由由控制台发行包在 CoreAPI 之上装配。

### 14.4 run 平面事件

以下事件写入 run 键事件表（`run_events`），经 `GET /api/v1/runs/{id}/events` 读取，不进 session 事件总线：

| 事件 | 时机 | 数据要点 |
|---|---|---|
| `node_history` | 节点每次相位变化（running / passed / failed / stopped） | `node_id`、`attempt`、`status`、`gen`、会话与验收字段；running 时带 `checkpoint` 引用（§12.1） |
| `node_rollback` / `nodes_rollback` | 回滚链落账 | 实际重置集、被丢弃的子图、逐目标还原方式、新代与新根代次 |
| `definition_reloaded` | 定义重载成功 | 工作流名、新增节点 |
| `graph_paused` / `graph_resumed` / `graph_failed` 等 `graph_*` 与 `node_state` | 图与节点状态变化 | 供适配器自算超时与观察进度 |
| `fault.workspace_conflict` | 集成冲突 | `scope_id`、`parent_scope_id`、`conflict_paths`、`conflict_kind`、`base_commit`、`writer_head`、`parent_head` |
| `fault.scope_quiesce_failed` | 闸门未能静止 | `action`、`error` |
| `workspace.claim_rejected` | claims 强制档拒绝建区 | `scope_key`、`claims`、`conflicts` |
| `workspace.inner_git_publish` | Run 以 `completed` 收尾的发布之后 | `run_id`、`status`（`published` / `pending` / `failed` / `skipped`）、`reason` |
| `workspace.inner_git_rollback` | 作用域因回滚被废弃且留有内层快照 | `scope_id`、`scope_epoch`、`backup_ref`（该代次内层快照的引用名） |

## 15. 边界与已知限制

| # | 边界 | 说明与应对 |
|---|---|---|
| 1 | `git_merge` 档合并结果未经验收 | 调用方与被调方各改一半时，语义冲突运行期才暴露；关键路径改 `strict` 档或开 `claims.enforce`；集成审计留痕（merge-path diff）支撑事后归因 |
| 2 | `strict` 档的路径集预检有漏判 | 预检比的是写者对建区基线的净 diff：并发写者 z 与 b 改同一行、z 先集成、后到的 a（基线含 z）把该行改回基线内容、b 再集成时路径集不相交而被放行，线上是未经任何人验收的组合。修法方向是按集成提交逐个比对路径集，属设计变更 |
| 3 | 工作区就绪前的节点状态窗口 | 节点先于工作区就绪置 running，`/state` 的节点状态与「是否已有检查点」之间有窗口；运行中事件的 `checkpoint` 引用以建区回执后的派发时点为准，不受影响 |
| 4 | 磁盘 | 多工作区各带一份 writer_local 副本；对象库共享、writer_local 不进集成线、集成后默认释放；大体积构建产物暂无省盘手段（`rebuildable` 重建未实现，见第 19 条） |
| 5 | 回收策略未定 | 工作区树与检查点行随 run 数据保留，跨 Run 的保留期限与「被外部引用的检查点不被淘汰」尚无策略 |
| 6 | 节点内 `$WORK_DIR` 绝对路径引用 | 需迁移：注入 `WORKSPACE_DIR`，`WORK_DIR` 对写者指向其工作区（§3） |
| 7 | 基线过期 | 长节点运行期间父集成前进：接受冻结视图，不自动 rebase |
| 8 | 用户手动改根检出 | 下一次集成在闸门内把根检出的未提交修改落为根侧提交并参与冲突检测；回退受理时根检出须干净，否则拒绝 |
| 9 | 同一目录并发开两个开启隔离的 Run | 不支持：没有目录级互斥，两棵树会争夺同一根检出 |
| 10 | git 版本 | 三方合并写法要求 `git merge-tree` ≥ 2.38、worktree ≥ 2.5；版本探测不满足即 fail-fast，探测时机见 §11 |
| 11 | 嵌套 git 仓 / 子模块 | 基线里不提供专门支持：主趟导入出现 gitlink 即拒绝建树（§3）。运行期在工作区里新出现的嵌套仓按 gitlink 落账，不做专门处理（§8.1） |
| 12 | 节点 agent 自行执行 git 命令 | 未实现拦截与核验（协作式定位，§2.1）；作用域分支或 `.git` 指针被移动后，后续操作按失败处理，不做自动修复 |
| 13 | verifier 与 executor 共用作用域 | verifier 没有独立作用域；需要独立验收现场时留待案例 |
| 14 | 隔离不是安全边界 | 协作式保证（§2.1）；对抗性需求另立 OS 级 / 沙箱强化项 |
| 15 | `inherit_from` 未开放 | 类型已定义，携带绑定的建区请求被拒绝（§4） |
| 16 | 换图与回滚两步 | 没有整体原子性，失败语义见 §10 |
| 17 | 工作区配置不随重载变更 | 已发过工作区动作的 Run 上，改动了总开关、manifest、冲突档位或 claims 档位的重载被拒绝（§10）；要换配置须新建 Run |
| 18 | 操作日志整账重写 | 每次状态迁移把全部操作 JSON 同步重写一遍且不清理（§11）：单个 run 可接受，长 run 线性变慢 |
| 19 | `rebuildable` 重建未实现 | 声明只产生留空与排除效果：建区不从 seed 物化、不进检查点提交与集成线；重建脚本与验收从不调用，回滚后同样留空。需要产物在位的路径暂按 `checkpointed` 纳入或移出工作目录 |
| 20 | 内层 git 托管默认关闭 | `inner_git: off` 保持 worktree 形态：节点看不到原项目历史，`git commit` 落在外层作用域分支。要节点用上原项目 git 须显式开启 `checkpointed`（§3.2） |
| 21 | 根 `.git` 是文件 | linked worktree / 子模块形态在内层 git 托管下显式拒绝建树（§3.2）；`off` 档不镜像内层状态，行为同前 |
| 22 | shallow、LFS、partial clone、`extensions.worktreeConfig`、`core.splitIndex` | shallow 显式拒绝建树（§3.2）；其余形态不做专门处理也不拒绝：LFS 对象与 promisor 缺失对象不随基线打包，节点用到时按自己的 config 取回 |
| 23 | 非根作用域下建区 | 内层 git 托管本期只支持集成根下的节点作用域，父作用域不是根的建区请求显式拒绝（子代理级作用域不在落地范围，ADR-0001 D20） |
| 24 | reflog、stash、进行中的 merge / rebase | 不跨检查点：内层快照只含 HEAD、引用与暂存区。`refs/stash`、remotes、notes 等引用随快照保存，并在写者接管内层线时带到下游，但它们的变化本身不触发接管 |
| 25 | 运行期在节点内新建嵌套仓 / 子模块 / linked worktree | 两档一致，沿用第 11 条：按 gitlink 落账，不做专门处理。节点把工作区根目录改成 linked worktree / 子模块形态时终态捕获失败 |
| 26 | 节点 `commit --amend` / `reset` 丢失的中间提交 | 只保证检查点时刻的状态；检查点之间未被打快照且无引用的提交不承诺找回 |
| 27 | 同一节点内并发 git 命令 | 不串行化；`index.lock` 等锁冲突按 git 原生报错落为该命令失败，不自动清锁 |
| 28 | 只暂存未提交的改动 | 暂存状态随接管内层线的写者传给下游；没改 HEAD 与分支、标签的写者不触发接管，它新暂存的内容在下游显示为未暂存修改（文件仍在） |
| 29 | 节点进程环境 | 节点显式 `git --git-dir=<外层 repo.git>` 或 `git -C <WORK_DIR>` 操作外层 / 根仓属协作式隔离之外的越界，按现有失败路径或 `file_provenance` 审计处理 |
| 30 | 大对象库基线导入 | 内层基线导入按可达对象打包，耗时与历史规模成正比，松散对象很多的仓明显慢于已打包的仓（ADR-0001 的量化记录） |
| 31 | 并行写者都改了内层 git | 后到者的集成按 `inner_git` 冲突拒绝（§8.4），不自动合并两条历史；节点重试自当前线重建后可通过 |
| 32 | 已提交进不进集成线路径的内层改动 | writer_local 等路径上的内层提交不随集成线传播，下游以建区时物化的文件为准，`git status` 把它显示为已修改 |
| 33 | 发布之后回滚 | 已合并回退只回退根目录文件与私有仓里的内层线，用户仓要到 Run 再次以 `completed` 收尾发布时才更新 |

## 16. 测试层次

| 层 | 内容 | 位置 |
|---|---|---|
| 单元 | 作用域记录、闸门、两档冲突判定（strict 全事件对、git_merge 可合并性）、按路径集成树、四组合路径策略、claims、两层 epoch 幂等、操作日志崩溃恢复、集成线回退、树运行时 | `packages/kernel/kernel_tests/workspace/`、`packages/kernel/kernel_tests/checkpoints/` |
| 单元：内层 git | 快照 manifest、前置校验、快照仓储（`test_inner_git.py`）；节点用原项目 git、单写者接管、并行写者拒绝、两类回滚、发布（`test_inner_git_orchestration.py`）；引用事务前后的崩溃恢复（`test_inner_git_recovery.py`）；托管档的树运行时装配（`test_tree_runtime.py`） | `packages/kernel/kernel_tests/workspace/` |
| 执行桥 | 真实 git 的建区 / 终态 / 集成 / 废弃 / 回退、检查点落账、树不在内存时重建、故障事件（`test_workspace_bridge.py`）；带内层快照的检查点行、冲突类型透传、回滚备份事件、运行结束发布（`test_inner_git_bridge.py`） | `packages/kernel/kernel_tests/unit/run_plane/` |
| 引擎与 run 平面 | 未合并 / 已合并 / 批量回滚链、暂停期推进、换序重放冲突、定义重载、崩溃恢复、修复闭环协议端到端；工作流自建仓、分支 / 标签 / 合并、发布到用户仓与两类回滚的内层一致性（`test_inner_git_run_plane.py`） | `packages/plugins/graph/tests/`（`driver/`、`test_rollback_run_plane.py`、`test_reload_run_plane.py`、`test_rsi_repair_loop_e2e.py`） |
| 回滚语义场景 | 在统一示例世界上按情形讲回滚语义：未合并 / 已合并 / 混合批量、目标归并、验收失败回滚与运行态回滚；世界 YAML、时间轴导演与导读见目录内 README | `packages/plugins/graph/tests/traceback_scenarios/` |
| 架构门禁 | 受保护成员访问、git 子进程出口、core 不 import 插件、工作区与检查点核心只经 RunCoordinator | `tests/architecture/` |
| 冒烟 | claude_sdk 节点级冒烟（真实模型 3 例 + 离线 3 例） | `packages/kernel/kernel_tests/regression/traceback_live/` |

## 17. 验收要点

1. **隔离**：双节点并行写不相交路径互不可见；集成后根检出含双方产出。
2. **冲突（两档）**：`git_merge` 档同文件不相交 hunk 并行写自动合并放行、真实合并冲突拒绝；`strict` 档 §8.1 全部路径事件对均拒绝；payload 含路径与双方身份。
3. **闸门**：操作期间作用域静止（结构性断言 + 后台排空注入测试）；绝不在活动脏工作区合并。
4. **集成定序**：验收通过 → `awaiting_integration` → 集成成功才 `passed`；冲突时未通过。
5. **路径策略四组合**（§4 表）的进线、物化、留空与排除各按其维度生效；`rebuildable` 建区留空、不进检查点提交与集成线，重建脚本不执行（§15）；缺脚本的 rebuildable 自动按 checkpointed。
6. **未合并节点回滚（异步）**：op 返回 operation_id；文件 / 作用域记录 / 会话三态一致；scope epoch+1、旧回执被拒；失效集外零变化；重复请求幂等。
7. **已合并回滚**：root epoch+1；旧 root epoch 请求被拒；谱系失效集正确（基线谱系不含目标的写者保留不重跑、含目标的失效重跑）；各路径策略按 §4 恢复。
8. **幂等键**：同 `client_op_id` 返回原结果；`expected_epoch` 不匹配拒绝；合法新请求不误吞；同 `client_op_id` 携带不同目标 / 检查点返回冲突错误。
9. **崩溃恢复**：各操作崩溃注入按精确匹配补齐 / 放弃；HEAD 已前进到后续合法提交时停止并报告分叉，绝不 reset；commit 后、新 HEAD 落账前崩溃按 parent + client_op_id 判据唯一确认则补记。
10. **基线完整性**：含未提交 / 未跟踪 / 用户 `.git` 的目录建区基线逐字节一致；用户仓未改；根目录无内核 git 元数据。
11. **托管指针保护**：托管 worktree 恢复后 `.git` 仍指向原私有仓与正确 scope。
12. **首层种子继承**：首层节点能从 `root_seed_checkpoint` 继承并恢复 `writer_local + checkpointed` 初始产物；集成线不含这些路径；物化后回滚 reset，物化产物仍完整存在。
13. **未合并回滚基线语义**：兄弟已集成时新 attempt 从含兄弟成果的当前集成头启动（redo on latest integration head）。
14. **双基线不误报**：writer 修改 writer_local 路径、父树无变化时不误报 `fault.workspace_conflict`。
15. **已合并回滚目标合法**：reset 目标必须是当前 root_integration_head 的祖先且不含 writer_local；非法目标拒绝后根 HEAD、根工作树、root epoch、Graph 状态均不变（校验先于一切改动）。
16. **动态子图回滚特例**：target 为子图节点时，父 generator 进新回滚代但立即置回 `passed`、不重新编排、其子图不废弃；回滚边记在 generator 上；主图下游随子图重跑通过后重新运行。
17. **验收失败回滚不撤文件**：按 §9.1 编排语义执行，集成线不变、目标既有集成成果保留为新 attempt 基线，不触发集成线回退。
18. **批量原子受理**：任一目标不合格整体拒绝，文件 / 作用域记录 / 编排状态零改动。
19. **批量归并**：祖先覆盖后代（含 `run_on_failure` 促成的跨桶 DAG 包含）、谱系覆盖随动；归并结果入操作记录可审计；归并后执行与只传最浅目标集等价。
20. **批量混合执行顺序**：先集成线回退（原子推进）后未合并废弃重建；回执即落账，先于本轮调度；迟到成功回执在操作已置 failed 后仍照常落账；重建基线 = 回退后的集成头；废弃动作逻辑失败时已落账切片不回撤、失败目标原状、操作置 failed 留因。
21. **批量幂等与代次纪律**：同键重放返回原记录、同键异参冲突；默认全部目标共用预分配新回滚代；切片落账单调性核验生效，不发生代次回退与归档键碰撞。
22. **批量崩溃恢复**：各相位崩溃注入后重发稳定动作号幂等收尾，无二次回退、无重复废弃、失效计划不重复落账。
23. **批量 generator 交互**：同一 generator 下多个子图目标时父 generator 只进一次 reset 集、共享新回滚代、子图不废弃；generator（已合并桶）与其子图节点（未合并）混合时子图目标经谱系归并随动失效。
24. **批量 rebuilding 终态收尾**：目标被编排终态化（skipped / failed）而无新工作区时按终态收尾记入操作记录，操作不悬挂。
25. **批量并发交错防护**：他者回滚推进目标代次时，谱系失效计划过期按回执实际失效清单以新鲜代次收尾落账后操作置 failed；切片按单调性核验跳过或改代，失效覆盖不丢、不重。
26. **空集成不阻塞回退**：已通过但未改动文件的作用域作为回退目标时不因线上无集成提交被拒，作为保留者时不因无集成序被拒；目标集全部为空集成时线与根检出不动、root epoch 不推进；分支带集成路径变更而线上无集成提交时显式拒绝。
27. **暂停期推进回滚链**：暂停的 Run 上请求回滚，不 resume 即推进至完成；Run 状态与图状态保持 paused、节点不出生；恢复后目标自当前集成头重建并通过。
28. **暂停期回滚失败保持暂停**：操作置 failed、Run 仍暂停，不出现运行中的半回滚 Run。
29. **回执可核对**：三类节点回滚链的操作视图携带 §9.3 回执字段；暂停态完成为 `deferred`，工作区建立后回写 `ready`。
30. **换序重放冲突零改动**：保留者基线早于回退点的现场重放冲突时按零改动拒绝、错误点名冲突保留者与路径、操作意图当场放弃（同操作号可重试）；把冲突保留者一并纳入目标即可成功。
31. **树换代检查点卫生**：树目录已不在而同根记录行仍在时，全新建树把旧代检查点行与作用域记录行一并清掉；同库别的树的行不受影响。
32. **修复闭环协议**：以暂停调用为序列起点——暂停 → 导出 → 重载（模拟修复）→ 异步回滚 → 轮询至完成后 resume → 下游继续 → 整图完成；回执可核对，旧代次检查点请求被拒。
33. **重载不改工作区配置**：已发过工作区动作的 Run 上，改动了总开关或 manifest 的重载被拒绝，Run 保持原定义与暂停态；尚未发过工作区动作时新配置随首个建区动作生效。
34. **嵌套仓拒绝建树**：根目录含嵌套 git 仓 / 子模块时基线导入显式失败并点名 gitlink 路径，不留私有仓；移除嵌套仓的 `.git` 后可直接重试建树。
35. **内层 git 关闭时行为不变**：`inner_git: off` 全量既有用例通过，节点仍为外层 worktree、内层 git 只留基线归档。
36. **节点可用原项目 git**：`checkpointed` 下节点工作区 `git log` 见原项目历史，`git show` / `git blame` 任一原项目提交可用，`git status` 与用户仓基线一致——未跟踪的仍未跟踪、忽略的仍忽略。
37. **工作流自建仓**：基线没有 `.git` 时节点工作区里也没有 `.git`，节点自己 `git init -b main` 与提交照常成功，`rev-parse --show-toplevel` 是节点工作区；下游节点见建仓节点的分支与提交，未提交的文件仍是未提交。
38. **单写者接管**：节点 `git commit` 保留原作者、信息、时间；下游节点的 HEAD、分支、标签与写者留下的仓一致，历史里没有内核造的提交。
39. **并行写者拒绝**：两个并行节点都改了内层 git 时后到者的集成以 `conflict_kind=inner_git` 拒绝，外层线头与内层线零变化；只改文件不改内层 git 的并行节点照常集成。
40. **未合并回滚的内层一致性**：目标工作区 `git log` 不含被撤销的提交，被撤销的提交在该代次的内层快照引用下可找回，`workspace.inner_git_rollback` 事件给出引用。
41. **已合并回滚的双线回退**：外层线头与内层线同时回退；改了内层 git 的保留者按原集成序接管内层线，原提交对象 ID 不变；保留者依赖被回滚节点的提交时整个回退被拒。
42. **运行结束发布**：`completed` 的 Run 把内层线发布到用户仓，根目录的 HEAD、全部引用与暂存区条目和最后一个节点留下的仓一致，目标中删除的引用同步删除；运行期间用户在根目录提交、切分支、增删改引用或改变暂存区时发布 `pending`、不覆盖；发布后回滚重跑的 Run 再次发布照常成功；`stopped` / `failed` 不发布。
43. **托管目录不进用户提交**：`.workflow-controller/.gitignore` 使根目录 `git add -A` 不带入托管目录；用户仓已跟踪该路径时建树被拒。
44. **两条线的引用同批移动**：集成在引用事务之后崩溃（新头已记或未记）重启后补账收尾（作用域转已集成、根检出同步、`integration` 检查点行）；外层空集成、仅内层线前进时也按内层快照补账；集成线回退在引用事务之前崩溃时补账把两条线移到已记新头；引用出现第三方值即停止并报告分叉。
45. **运行态受理即推进**：运行中（未暂停）登记回滚后不等无关事件，链立即推进到完成（§9.1 第 9 条）。
46. **回滚停止被替换进程**：运行态回滚重置节点活动时结束仍在跑的 bash 进程，旧进程退出早于新一轮建区；暂停期不发该动作（§9.1 第 10 条）。
47. **未失效活动写者照常集成**：回退已合并目标后，基线仍是当前集成头祖先的活动写者不重跑、集成照常受理；基线失效者仍按旧根代次拒绝（§9.2）。
48. **建区窗口的节点进 reset 集**：建区回执晚于回退回执到达的节点按作用域键对回节点并进 reset 集；其迟到的建区回执作废（§9.2）。
