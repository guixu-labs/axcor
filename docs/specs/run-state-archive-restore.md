---
type: spec
title: "运行状态归档与精确恢复技术规格（state.tar.gz 与暂停态导入）"
status: Draft
owner: "chenyangwang"
created: 2026-12-30
related_adrs:
  - docs/adr/0004-run-state-archive-restore.md
---

# 运行状态归档与精确恢复技术规格（state.tar.gz 与暂停态导入）

> 本文定义 axcor 侧"带状态导出"与"精确恢复"的内容、步骤与路径改写规则，并记录 B0 spike（§8）与 X1 跨机实验（§11）的结论。B1～B4 已落地（产品落点见 §4，端点与命令见 §10）；修改须先走设计评审。跨仓背景（context-bay 不打开归档、运行包布局）见 context-bay 仓 `specs/architecture.md` §8，本文引用形如"设计稿 §8.3"。

## 1. 目标

一个暂停的 run 可以导出成**一个** `state.tar.gz`，在另一台没有夹具、没有原工作目录的机器上恢复为**暂停态的新 run**，之后用既有原语续跑、回滚、再续跑，产物与原地操作一致。

不做：迁移与重建（版本不匹配直接拒绝）、`live` 一致性、会话 id 重铸、恢复计划与 diff。

## 2. `state.tar.gz` 的内容

| 路径 | 内容 | B0 实测 |
|---|---|---|
| `manifest.json` | `format_version`、`versions{kernel, graph, workspace}`、`run_id`、`parent_run_id`、`consistency`、`entry`、`files[]`、`warnings[]`（Schema：`core/schemas/run-state-manifest.v1.schema.json`；`entry` 有 `definition/` 时相对它，否则相对 `program/`） | B2：`RunStateExporter`（`core/run_state_export.py`）产出 |
| `ledger.json` | 8 张表的行：`runs`、`run_sessions`、`sessions`（`config_json` 剥 `env_overrides`、`hooks`）、`run_driver_state`（blob + projection）、`run_events`、`handoff_relations`、`scopes`、`scope_checkpoints` | 纯 bash 工作流：`runs` 1 行、`run_events` 24 行、`scopes` 5 行、`scope_checkpoints` 7 行，其余 0 行 |
| `program/` | run 根冻结副本（入口 yaml 所在目录 + `.workflow-controller-entry`） | 2 个文件 |
| `definition/` | `$SKILLS` 根 = `program_ref.parents[2]`；存在性标记 = `program_ref.parents[1]/skills.json` | 4 个目录（入口 skill + 3 个兄弟） |
| `agents/` | YAML `agents_dir` 相对 `blob.agents_dir_base` 解析 | 2 个文件 |
| `user_prompt.md` | `blob.user_prompt_path` | 1 个文件 |
| `workspace/repo.bundle` | 私有仓 `git bundle create --all`：`refs/heads/integration/line`、`refs/checkpoints/root-seed`、`refs/heads/scope/*`、`refs/archive/<作用域>/wip` | 7 个引用 |
| `workspace/oplog.json`、`workspace/tree-config.json` | 操作记录与树配置原样 | `oplog.json` 不含路径 |

## 3. 导出三条规则

- **确定性**：路径排序、uid/gid/mtime 归零、gzip mtime 0；清单不含墙上时钟。运行包 zip 逐文件流式写入（`ZipFile.open(…, "w")` + `shutil.copyfileobj`）：`state.tar.gz` 可达几百 MB，不整读进内存，与恢复侧的流式摘要 / 解包对称。
- **一致性**：`quiescent`，只在暂停或终态导出；运行中要求带状态返回 409（路由在 POST 时同步拒绝，不入队）。暂停只是入场条件，不是全程保证：导出期间读记录切片、给活动作用域打 WIP 提交、`git bundle create --all` 分属不同时点，POST 时暂停的 run 若中途被 `resume`，续跑流程会移除作用域工作区（导出失败于 `git write-tree … No such file or directory`），即使不失败也会导出跨时点的混合状态。因此带状态导出**全程**持 run 级锁（`RunCoordinator`，`threading.Lock`：导出在路由后台线程的独立事件循环里跑、resume/stop 在主 loop，`asyncio.Lock` 绑定创建它的 loop，跨 loop 等锁会永久挂起）。持锁期间会改动工作区或记录的控制动作同步拒绝而非等待：`resume` / `stop` / `restart` / `DELETE` 返回 409，`driver/op` 返回 503，detail 为 `带状态导出进行中，稍后再试：<run_id>`（`RunStateExportingError`，导出结束后重试即可）；`GET /state` 的投影请求同样被拒，但路由有盘上降级，照常应答。不带 `with_state` 的导出不持锁（时点快照本就不承诺一致）。选拒绝而非等待：stop 这类控制动作不该排在一个可能持续数十秒的导出后面无声挂起，确定的 409 让调用方自己决定何时重试；导出侧则阻塞等锁——它本来就要等处理中的控制动作做完才能取到干净切片。**已知边界**：run 级锁只串行化「导出 ↔ 控制入口」，不覆盖处理中的异步回滚链——回滚族驱动 op 立即返回 `operation_id`，真正的 git 工作在后续 decide 轮推进（暂停期照常）——也不覆盖 `reload_run_definition` 在 op 之外的冻结 / 入口提升写；操作方须等 `GET /operations/{id}` 为 `succeeded` 再带状态导出。另一处：控制动作撞上处理中的纯读驱动 op（`__projection__` 等，窗口为 op 往返）也会收到同一条「带状态导出进行中」文案，重试即可。
- **WIP 进包**：活动 / 待集成的非根作用域用临时索引 `add -A --force` → `write-tree` → `commit-tree -p HEAD`，落 `refs/archive/<作用域>/wip`；不动作用域分支与工作区索引。WIP 提交的作者 / 提交时间固定（epoch 0），同一状态重复归档得到同一提交号——否则两次导出的 `repo.bundle` 会因提交号不同而字节不同。根检出的未提交状态不在任何分支上，由恢复步 4 的集成线提交承接。

`warnings[]` 的词表（B2）：`agents_dir_unresolved`（YAML `agents_dir` 与控制器 `agents_path` 都解析不到）、`definition_too_large`（`$SKILLS` 根整树超过 64 MiB，不带）、`inner_git_config_may_contain_credentials`（基线种子里的 `.workflow-controller-inner-git/config` 或盘上保留路径含令牌形态；只检查、不改写、不拒绝）。没有私有仓的 run（未开启工作区隔离，`traceback.enabled`）**不可带状态导出**：`with_state` 在 POST 时同步 409（原因 `no_workspace`，与 `running` 同一路径），不进归档——工作目录内容不在归档里，无法精确恢复。控制器全局 `skills_path` 不进归档：此前选带的 `global_skills/` 恢复时只是被复制到 run 根，没有运行时代码读它（续跑的 `$SKILLS` 解析走 `definition/`），只增加归档体积与测试面，故删除。树拷贝（`program/`、`definition/`、`agents/`）不带 `.git` 与 `__pycache__`；软链策略（B2 实测行为）：目录软链丢弃（`os.walk(followlinks=False)` 不跟进）、文件软链取其内容、悬空软链丢弃——归档里因此只有普通文件，恢复侧据此拒绝一切非普通文件条目（§10）。

`git bundle create --all` 会把 `HEAD` 与 `worktrees/<名>/HEAD` 一并写进包；恢复时用显式引用规格 `refs/*:refs/*` 取回，不用 `git clone`（clone 只取 `refs/heads/*`，会丢 `refs/checkpoints/root-seed` 与 `refs/archive/*`）。

## 4. 恢复五步

| 步 | 做什么 | 产品落点（B3，`core/run_restore.py` 的 `RunRestoreService`；入口 `RunCoordinator.restore_run`） |
|---|---|---|
| 1 校验 | `manifest.json` 过 Schema、逐文件 sha256、tar 条目安全、`format_version` 门（§6；graph 段对本机工厂声明的快照版本）、驱动快照 `yaml_path` 须为绝对路径；`repo.bundle` 在一次性空仓里**真取一遍**（`fetch` → index-pack；`git bundle verify` 只核包头，pack 翻一字节照样"okay"），不留仓。摘要与解包都是流式：归档 sha256 用 `hashlib.file_digest`，成员按 1 MiB 块落盘并顺手算 sha256，文件内容不进内存；进内存的只有 `manifest.json`、`tree-config.json` 这类小文件，以及 `ledger.json`——它是 8 张表的全部行（`run_events` 随运行时长增长、无上限），须整体读入构造 `LedgerSlice` 再单事务导入，不在流式化范围。归档含被忽略文件、bundle、检查点，真实项目远大于夹具 | `_validate_files`（在线程里跑：逐文件 sha256 与 Schema 校验是 CPU 段；字节数与 sha256 取自解包时的统计）/ `_unpack_archive`（边落盘边算，返回 `{相对路径: (字节数, sha256)}`，不返回内容）/ `_assert_snapshot_version`；`WorkspaceRepository.verify_bundle`；任一不符 `RestoreIncompatibleError`，零写入 |
| 2 定工作目录 | `work_dir` 不存在或为空 → 全新检出；没给 → 记录里的原路径；目录内容相对集成线有未提交改动 → 409（显式 `reset` 才放行：覆盖与集成线不符的内容并删除未跟踪且未被忽略的文件，步 4。未跟踪以集成线为准：用户仓自己跟踪但不在集成线上的文件同样删除，用户 `.git` 不动，已提交的可从用户仓历史恢复；被忽略以检出后的 `.gitignore`（即集成线上的）为准。集成线上有而目录里缺的文件不算改动，被忽略且不在集成线上的文件也不算——与回滚受理前的 `git status --porcelain` 同语义；git 装不进索引的目录现状（如无提交的嵌套仓）视为不符）；同目录已有活动 run → 409；永不碰用户 `.git` | `_assert_workdir_free`；私有仓重建后 `root_matches_line(missing_ok=True)` 以集成线起装的临时索引比对（`read-tree` 集成线后 `add -A`，不带 `--force`，`add` 失败视为不符），拒绝时连树目录一起清掉 |
| 3 铸新身份 | `uuid4().hex[:12]`；`labels` 并入 `parent_state_id`（归档 sha256）、`restore_paths`（原值，诊断用）、`parent_run_id`、`origin: restored`；成员会话 id 已在本库 → 409 | `_assert_sessions_free`（动盘之前）；`_import` 经 `import_ledger_slice(labels=…)` 落账 |
| 4 重定位并物化 | 私有仓 `init --bare` → 配置同 `repository._init_bare_repo`（`core.hooksPath` 空、`core.autocrlf false`、`info/attributes`、`HEAD` 指集成线）→ `bundle verify` → `fetch <bundle> refs/*:refs/*`；本步的私有仓操作失败（`WorkspaceRepositoryError`、git 子进程失败）一律按"归档不可用"拒绝（`RestoreIncompatibleError`）并回滚；`tree-config.json`（`root_dir` 改写）、`oplog.json` 落树目录；`read-tree -u --reset` 出根检出（只覆盖集成线上的文件，未跟踪的原样留下）；`reset` 时紧接 `clean_untracked`——`git clean -fd -e .workflow-controller`，让目录等于归档状态：未跟踪以私有仓索引为准，被 `.gitignore` 忽略的（`node_modules`、`.venv`、构建产物）不带 `-x` 保留，嵌套 git 仓不带 `-ff` 保留（git 只打一行 `Skipping repository`），用户 `.git` 是 git 的特殊路径不会被删，`-e` 保护住在根目录之内的私有仓目录；末尾的 `root_matches_line` 检查照常保留，clean 后仍与集成线不符就告警 `root_checkout_not_clean`（与回滚受理前的 `git status --porcelain` 同语义：不在集成线上的被忽略文件不算，留下的嵌套 git 仓算——无提交的也一样，须移走后回滚才受理）；`program/`、`definition/`、`agents/` 到 run 根；`user_prompt.md` 到 `<work_dir>/.workflow/<新 run_id>/`；`status.json` 按 §7 处理；与新 `user_prompt.md` 一并提交到集成线；活动作用域 `git worktree add <路径> <分支>` 后 `read-tree -u --reset <wip>` + `reset`（WIP 留作未提交改动） | `_plan`（§5.1 八处的旧 → 新映射）；`_materialize_files`；仓操作 `WorkspaceRepository.init_from_bundle` / `checkout_root` / `clean_untracked` / `commit_root_files` / `rebuild_worktrees`（git 子进程只在这里） |
| 5 写记录并恢复运行时 | `BEGIN IMMEDIATE` 单事务写 8 张表并改键（§5；驱动快照先经工厂的 `rebase_snapshot` 钩子改写，非终态落 `paused`）；`recover_run` 重建驱动、登记成员列表、停在暂停态 | `RunStore.import_ledger_slice`（B1）；`RunCoordinator.recover_run` → `_RecoveryService.recover_run`（与 boot 恢复同一实现，"boot 恢复单路径"不破）；重建失败（本机没有该格式的驱动工厂等，`RuntimeError`）由恢复服务包成 `RestoreIncompatibleError`（端点 422）并回滚本次写入 |

journal 条目先于任何落盘（步 4 的私有仓重建起）：此后任何一步失败（含脏目录 409）都回滚本次写入（记录行、run 根、树目录、提示目录），工作目录本身不删；重试按 `<runs_root>/.restore-journal.jsonl`（每行 `{archive_sha256, new_run_id, run_root, work_dir, at}`）清理 run 已不在记录库的死尝试，成功的尝试留作审计。

单实例内恢复全局互斥（`RunCoordinator.restore_run` 以 `asyncio.Lock` 包住五步全程：恢复只在主 loop 的请求协程里跑，不像带状态导出在后台线程的独立事件循环里跑，不需要 `threading.Lock`）。并发的恢复请求串行执行，同一归档的第二个请求在第一个完成后才做占用检查，稳定落到既有的 409——同一目录是「工作目录已被活动 run 占用」，另一目录是「成员会话已存在于本库」——而不是两个请求同时通过检查、交错检出根目录与重写 `status.json` 后以底层冲突失败；journal 的「run 已不在记录库即死尝试」清理也不会再把处理中的恢复当死尝试清掉。跨进程共享 runs 根不在范围。

## 5. 改写表（以 B0 实测为准）

### 5.1 路径字段：八处

| # | 位置 | 改写为 | 说明 |
|---|---|---|---|
| 1 | `runs.work_dir`、`runs.program_ref` | 新 `work_dir`；`program_ref` 按 §6 的拼接公式：有 `definition/` 时 `<run 根>/definition/` + `manifest.entry`，否则 `<run 根>/program/` + `manifest.entry` | 由 `import_ledger_slice` 按 `path_map`（旧前缀 → 新前缀，最长前缀优先、须落在路径段边界）改写 |
| 2 | `run_driver_state.blob` 的 `yaml_path`、`work_dir`、`agents_dir_base`、`user_prompt_path` | `<run 根>/program/<entry>`、新 `work_dir`、`Path(新 program_ref).parent`、`<新 work_dir>/.workflow/<新 run_id>/user_prompt.md` | **修正**：`agents_dir_base` 是相对 `agents_dir` 的解析基准（`plugin.py:267`、`translator.py:276-286`），必须随 `program_ref` 的目录走；设计稿写的 `<run 根>/agents` 会让 `../../../agents` 解析失败。实测改对后 `driver.agents_dir == <run 根>/agents`。B1 只把 blob 原样写回，这几处由 B3 的 `rebase_snapshot` 钩子改 |
| 3 | `blob.state.nodes[*].workspace_path`（`retired_instances[*]` 同理） | `<新 work_dir>/.workflow-controller/scopes/<新 run_id>/workspaces/<作用域名>` | **新增**：节点作用域工作区的绝对路径（`state.py:61`），续跑时作 `RestartSession` 的 cwd（`resume_ops.py:172`）。设计稿七处里没有；同上由 B3 的钩子改 |
| 4 | `sessions.config_json.cwd` | 新 `work_dir` 或节点作用域路径 | 按 `path_map` 改写；同一列里的旁证 `run_id` 换成新 run_id。B0 无成员会话，B5 的假会话夹具覆盖 |
| 5 | `scopes.workspace_ref`、`scopes.root_scope_id` / 根行 `scope_id` / 子行 `parent_scope_id` | 路径段按 `work_dir` / 树目录前缀改写，分支段不动；标识换 `<新 run_id>-root` | 根行的值就是 `work_dir`；子行是 `<树目录>/workspaces/<作用域>\|scope/<作用域>`。活动作用域的目录必须在盘上（`recovery.py:151-166`） |
| 6 | `tree-config.json.root_dir` | `str(Path(blob.work_dir))` | 必须与驱动携带的配置**字符串相等**（`tree_runtime.py:213`），否则树重建拒绝 |
| 7 | `.workflow/status.json` 的 `workflow`、`work_dir`、`user_prompt` | 见 §7 | 工作区文件，不在记录切片里 |
| 8 | `.workflow/<run_id>/user_prompt.md` | 拷到 `<新 work_dir>/.workflow/<新 run_id>/user_prompt.md`，旧的删除 | 目录名嵌 run_id；随第 7 处一并提交到集成线（落账），否则根检出不干净 |

驱动快照的 `variables.WORK_DIR` / `USER_PROMPT` 不是独立的一处：**修正**——快照的 `variables` 只是入参（`engine.py:445`），这两个键在重载定义时由 `work_dir` / `user_prompt_path` 现算（`plugin.py:317-321`），存在才改写。

### 5.2 带 run 标识的非路径字段

`runs.run_id`、`run_sessions.run_id`、`run_driver_state.run_id`、`run_events.run_id`（`id` 让新库重新编号；`handoff_relations.id` 同理）；`runs.labels` 的并入顺序：原 labels → 调用方经 `import_ledger_slice(..., labels=…)` 传入的键（B3 的 `parent_state_id`、`restore_paths`）→ `parent_run_id`（原 run_id）与 `origin: "restored"`（后两者不可被覆盖）；`scopes.root_scope_id`（全部行）、`scopes.scope_id`（根行）、`scopes.parent_scope_id`（子行）→ `<新 run_id>-root`；`scope_checkpoints.root_scope_id`（B1 新增的树根列，全部行）、`scope_checkpoints.checkpoint_id` / `scope_id` / `parent_scope_id` 中出现根作用域标识的部分（只有根行含它）。`new_run_id` 须为 12 位十六进制（与铸号同形）。

漏掉根行的 `scopes.scope_id` 时树重建报"作用域的父引用不在集合内"——B0 原型第一次导入就是这样失败的。

`checkpoint_id` 的**值不变**（`<节点>-w<序号>:<触发>:e<代次>`，根行为 `<run_id>-root:<触发>:e<代次>` 时只换其中的 run 标识）：`node_history` 事件与 `driver/op` 回滚请求里的引用照旧可用。同一实例重复导入不再撞主键——B1 把 `scope_checkpoints` 的主键改成 `(root_scope_id, checkpoint_id)`（`user_version` 7），`CheckpointStore` 按树绑定，一切查询以树根限定。

### 5.3 不改写的内容

`oplog.json`（只有作用域标识、分支名、提交号）；集成线提交信息里的 `integrate <作用域>`（作用域标识是 `<节点 id>-w<序号>`，不含 run 标识，`engine.py:1427`）；`run_events`（历史数据）；`scope_checkpoints.orchestration_state_ref`（`driver-snapshot:<seq>` 指向 A 的快照历史，恢复后不可解析；内核只写不读，回滚不依赖它）。

## 6. 版本门

`format_version = kernel-{SCHEMA_VERSION}/graph-{blob.schema_version}/ws-{WORKSPACE_FORMAT_VERSION}`，恢复只认相等；不匹配 422、零写入。恢复侧的期望值取本 controller 的 `SCHEMA_VERSION` / `WORKSPACE_FORMAT_VERSION` 与**归档快照**的 `schema_version`，清单 `versions` 须与三段逐一相符；graph 段再对本机驱动工厂比对一次——工厂声明了 SDK `RunDriverSnapshotVersion.snapshot_schema_version`（graph 工厂与 `engine.py` 的 `SNAPSHOT_SCHEMA_VERSION` 同源）时归档快照的 `schema_version` 必须相等，没有声明的工厂（非 graph 驱动，`graph-0`）只核 kernel / ws 与归档自身一致。B1 起 `SCHEMA_VERSION = 7`（示例 `kernel-7/graph-1/ws-1`）。`WORKSPACE_FORMAT_VERSION` 定义在 `core/run_state_export.py`（B3 从这里 import）。`workflow.json` 的三个可选块由 `RunExportService` 填写：`data.definition.program.digest` = `sha256:` + sha256(按路径排序的 `<relpath>\0<sha256>\n` 拼接，`program/` 下) 、`.entry` 相对 `program/`；`data.lineage.parent_run_id` 取 `runs.labels`；`data.state{sha256, bytes, format_version}` 是整个 `state.tar.gz` 的事实；原生 run（非恢复产物）的 `workflow.json` 省略 `lineage` 块，即"无父"。

`entry` 的两个拼接公式（恢复侧 `program_ref` 据此定，`yaml_path` 恒指 `<run 根>/program/` 下的冻结副本）：

| 归档形态 | `manifest.entry` 相对 | 恢复后的 `program_ref` | `data.definition.program.entry` |
|---|---|---|---|
| 有 `definition/`（`$SKILLS` 根整树） | `definition/` | `<run_root>/definition/` + `manifest.entry` | 相对 `program/`，仅供回退 |
| 无 `definition/` | `program/` | `<run_root>/program/` + `manifest.entry` | 与 `manifest.entry` 相同 |

前者保证 `realpath(yaml).parents[2]` 落在 `<run_root>/definition/`，`$SKILLS` 解析到包内 skills；`agents_dir_base` 随之为 `Path(program_ref).parent`。

## 7. `status.json` 的处理

graph 重建驱动时会发布 `.workflow/status.json`，三键任一存在且不等即抛"已属于其他工作流或运行"（`plugin.py:70-85`、`:408`）。恢复服务必须在 `recover` 之前处理它：

- **重写三键为新值**（采用）：值与 graph 将要发布的完全一致（`workflow` = 新 `program_ref`、`work_dir` = 快照里的新 `work_dir`、`user_prompt` = 新提示路径），只改文件里已有的键，`_reconcile_existing_status` 直接复用；随集成线提交后根检出干净，回滚不受影响。
- **删除后由 graph 重新发布**（不采用）：`recover` 后文件是根检出里的未跟踪文件，`root_status_clean`（`integration.py:296-307`）为假，此窗口内回滚被拒（`manager.py:818-823`）；要到第一次集成的父侧状态提交才被扫进集成线。

**已知边界**（B3 审查记录，暂不处理）：

- 步 1 失败后 `<runs_root>/.restore-staging/` 空目录留在盘上（每次尝试的子目录已删）；tar 解包没有总量上限（`definition/` 的 64 MiB 上限只在导出侧）。
- 回滚经 `delete_run` 删记录行，`sqlite_sequence` 会多 1–2 行（自增主键的计数器不回退），不是残留数据。
- A 侧 `work_dir` 含软链时（macOS `/var` → `/private/var`）：映射键取自归档里的原值字符串（`runs.work_dir` 原值、`scopes.workspace_ref` 里的旧树目录前缀），不在 B 侧解析，A 侧的软链形态不影响匹配；目标路径一律取 B 侧 `resolve()` 后的值。跨 OS 恢复时 A 侧路径本来就不同，这只影响 `labels.restore_paths` 的诊断值。
- 恢复出的运行时停在暂停轮；若首轮维护 decide 失败（例如定义文件在归档外被改），`restore()` 仍正常返回，run 已由 run 任务按既有路径落 `failed`——这是运行时的既有语义，不是恢复步的失败。端点的 201 回执因此附 `status`（恢复后 `runs.status` 的当前值），调用方不必再查一次就能看到 `failed`。
- 解包不核 gzip 头第 4–9 字节（MTIME / XFL / OS）与 8 字节 trailer（CRC32 / ISIZE）：`tarfile` 读到 tar 结束标记即停，这些位置改了不影响解出的内容（X1 审查实测：21 KB 归档逐字节翻一位，70 个位置过全部校验）。逐文件 sha256 门保证的只是"解出的内容与清单一致"；`workflow.json.data.state.sha256` 是整个文件的指纹，定位为**人可核对**，不是自动化门。
- 解包期异常一律归 422：`tarfile.TarError` / `OSError`（含 `gzip.BadGzipFile`）/ `EOFError` / `zlib.error`。`zlib.error` 不是 `OSError`——deflate 流坏在文件内容区时 `tarfile` 原样抛出（坏在头部时它才包成 `ReadError`），X1 审查发现它曾逃到端点成 500，随 X1 补上（`kernel_tests/unit/run_plane/test_run_restore.py`）。

## 8. 实验结论（B0 spike）

载体：X0 的 `mini-registry` 工作流，跑到 `write-design` 通过、`cp1-hold` 等在闸门上时暂停。测试：`packages/plugins/graph/tests/test_state_restore_spike.py`（B0 时 `_export_state` / `_import_workspace` / `_import_ledger` 是 B2 / B3 / B1 的手工原型；B3 起已切到产品入口 `export_run(with_state=True)` / `restore_run`，七项结论由产品代码原样复现——八处路径的逐处断言、负例与 `rebase_snapshot` 不改入参另见 `test_state_restore_service.py`，内核单测见 `kernel_tests/unit/run_plane/test_run_restore.py`）。

**(a) 需要改写的路径字段**：八处（§5.1），比设计稿七处多出节点作用域工作区路径、少一处误标的 `variables.WORK_DIR`；另有 §5.2 的 run 标识字段。证据：`test_restore_resume_completes` 用 `_export_hits` 扫描导出里所有指向 A 侧路径的字符串位置，断言恰为 `_PATH_FIELDS`；恢复后 `_restored_hits` 为空集。

**(b) `recover()` 接受导入的成员列表与子图实例状态**：`gen_high_water`、`retired_instances` 与各节点的状态 / 代次 / 尝试数 / 作用域标识逐一相同（快照里的 `running` 在 `GraphState` 构造时落成 `stopped` 断点，`state.py:94-99`，与原地 boot 恢复一致）；回滚后的暂停态再导出、再恢复（`gen_high_water = 1`、`retired_instances` 含 `cp1-hold#0`、`gen-branches#0`）也能改设计后续跑完成。证据：两个 test。

**(c) 回滚再续跑的产物与原地回滚一致**：恢复 → 放行 → 续跑至 `gen-branches` 通过 → 暂停 → 回滚 `[cp1-hold, gen-branches]`（带 `expected_root_epoch`）→ `branch_count` 3→2 → 续跑，`dist/` 排除 `env.json`、`op/build.json`、`op/branches/*.json` 后 9 个文件 sha256 与 X0 自测第 2 条逐个相同；回滚后的暂停态再恢复一次，产物同样相同。证据：`test_restore_rollback_matches_baseline`。

**(d) 体量**：`repo.bundle` 3.6 KB，`work_dir` 47 KB（其中 `.workflow-controller/scopes/` 45 KB），bundle 约为 `work_dir` 的 8%。bundle 的大小由基线种子（整棵树 + 用户 `.git` 镜像）决定，与作用域 worktree 的份数无关；本夹具很小；X1 双 daemon 复测仍是约 8%（§11），真实 cannbot 项目的绝对值不由此推。

**(e) 残留的 `scopes` / `scope_checkpoints`**：B0 时 `delete_run` 后两表原样残留（5 行、7 行），导出须先于删除取齐。**已修（B1）**：`delete_run` 连删该 run 树的两表行。导入时三列要改根作用域标识（§5.2）。`checkpoint_id` 不含 run 标识（`<节点>-w<序号>:<触发>:e<代次>`，`tree_runtime.py`）曾是单列主键：同一份归档往同一实例导第二次 `INSERT` 撞主键（`IntegrityError`），同一实例里两个节点 id 相同的活动 run 也会经 `INSERT OR REPLACE` 互相覆盖检查点行。**已修（B1）**：表增树根列 `root_scope_id`，主键改为 `(root_scope_id, checkpoint_id)`，`user_version` 6 → 7 迁移时按 `scopes` 表回填树根（`traceback-workspace-rollback.md` §7）；`checkpoint_id` 的值不变。证据：`kernel_tests/unit/run_plane/test_checkpoint_scope_isolation.py`（同库两个同名节点的 run 各持其行）、`test_run_store_ledger_slice.py`（同一切片两个 run_id 导入成功）。

**(f) `$SKILLS` 解析**：`program_ref` 指向 `<新 run 根>/definition/mini-registry-invoke/workflows/mini-op-develop.yaml`，`realpath(...).parents[2]` 落在 `<新 run 根>/definition`；续跑后 `op/build.json.skills_root` 以它开头，`env.json.skills_root` 仍是 A 侧路径（历史产物不动）。证据：`_assert_skills_relocated`。

**(g) `status.json`**：重写三键 → `root_status_clean` 为真，回滚成功；删除后重新发布 → 值正确但 `root_status_clean` 为假，对已集成的 `write-design` 请求回滚得到 `failed`，错误含"根检出存在未提交变化"。证据：`test_restore_resume_completes` 后半（产品恢复后把 `status.json` 从集成线上摘掉再让 graph 重新发布，`_probe_rollback`）。

## 9. 对设计稿与后续卡片的修正建议

1. 设计稿 §8.4 第 2 行：`agents_dir_base` 改写为 `Path(新 program_ref).parent`，不是 `<run 根>/agents`；`agents/` 仍物化到 `<run 根>/agents`，由 YAML 的相对 `agents_dir` 解析到达。
2. 设计稿 §8.4 第 3 行改为"节点作用域工作区路径 `state.nodes[*].workspace_path`"；`variables.WORK_DIR` / `USER_PROMPT` 降为"存在才改写"。
3. 设计稿 §2.4 "七处"改为"八处"（上述两处对调）。
4. B1 的改键清单补 `scopes.scope_id`（根行）与 `scope_checkpoints` 四列的根标识；`checkpoint_id` 的唯一性已在内核解决：不把树根纳入 `checkpoint_id`（那会破坏 `node_history` 与 `driver/op` 里的既有引用），而是表增 `root_scope_id` 列并改复合主键（§5.2、§8 (e)）。同一实例可以并存两个节点 id 相同的 run。
5. B3 步 4 的顺序：建空私有仓 → `bundle verify` → `fetch refs/*:refs/*`（校验须在仓内）；`tree-config.json.root_dir` 与 `blob.work_dir` 必须是同一个字符串。
6. 恢复提交会推进集成线（多一个"重绑定 status"提交），各作用域的 `integration_base_commit` 仍是它的祖先，不影响回滚。

## 10. 安全与边界

恢复端点只接受回环请求；`source` 是本机路径；tar 条目拒绝 `..`、绝对路径与一切非普通文件（软链、硬链、设备等），清单 `files[].path` 另有相同的 Schema pattern 且路径唯一；`sessions.config_json` 的 `env_overrides`、`hooks` 不进归档；`.workflow-controller-inner-git/config` 含令牌形态时写进 `manifest.warnings`；环境差异（runner 版本、工具链、全局 skills）不在核对范围。

端点与命令（B4，Experimental）：

- `POST /api/v1/runs/restore`（`api/http/routes/runs_routes.py`）body `{source, work_dir?: {path, reset?}}`。处理顺序：回环检查（`request.client.host` 经 `ipaddress` 判定：127.0.0.0/8、`::1` 与 IPv4-mapped 形态放行；主机名与解析不了的值一律 403，`request.client` 缺失也 403）→ body 校验（`source` 须为非空绝对路径字符串——它由 daemon 而不是客户端解释；`work_dir` 须为对象，`path` 字符串、`reset` 布尔；不符 422）→ `RunAPI.restore_run`（`api/run_api.py`）→ 201 回执 `{run_id, parent_run_id, work_dir, warnings[], status}`。恢复在请求内同步完成（有限步、秒级；B3 的服务内部已把阻塞段与校验的 CPU 段放到线程），不入导出那样的异步任务表，也不是 202 + 轮询。错误映射：`RestoreIncompatibleError`（含 source 下找不到 `state.tar.gz`，以及步 5 驱动无法重建——本机没有该格式的驱动工厂、无快照可恢复、工厂 `restore` 失败，服务层把协调器的 `RuntimeError` 包进来并回滚）→ 422；`RestoreConflictError` / `RestoreWorkdirError` → 409；显式 `work_dir` 落进 run 数据根 → 422（与 `POST /runs` 同规则：`delete_run` 会连 run 根一起删）。错误体一律 `{"detail": "…"}`。
- `workflow-controller restore <目录> [--work-dir <dir>] [--reset] [--url http://127.0.0.1:<port>]`（`__main__.py`）：对运行中 daemon 上述端点的薄 HTTP 客户端——恢复必须写进运行中 daemon 的记录并由它登记运行时，命令不开第二个写记录的进程。只用标准库 `urllib`（不走代理：环境里的 `http_proxy` 会让请求绕道代理，连不上或请求行被改写，回环端点不需要代理）；默认地址 `http://127.0.0.1:18600` 取 `serve` 的默认端口（`DEFAULT_HTTP_API_PORT`）；相对路径在客户端一侧解析成绝对路径。stdout 恰好一行 JSON：成功 = 201 体，失败 = `{"error": {"status": <HTTP 状态码，连不上为 null>, "detail": "…"}}`；stderr 人类可读。退出码：0 成功 / 1 连不上 daemon / 2 用法错误 / 3 daemon 以其他状态拒绝（403、404、5xx）/ 4 不兼容（422）/ 5 冲突（409）。CLI 导入链不加载 `api.http`（`tests/architecture/test_kernel_cli_web_isolation.py`）。

恢复后远端操作方要用的查询面（B6，Stable；`runs_routes.py`，登记在 `kernel_tests/contract/manifest.yaml`）：

- `GET /api/v1/runs/{id}` 的 `run` 加 `labels`：`runs` 表的 `labels` 列原样透出（`name`、恢复盖上的 `parent_run_id` / `origin` / `parent_state_id` / `restore_paths`；空为 `{}`），血统在运行实例的实时面可见。
- `GET /api/v1/runs/{id}/scopes` → `RunAPI.list_run_scopes`：`{"scopes": [作用域记录行…]}`（stable 面留出加顶层键的余地），run 不在账 404，未开启工作区隔离或 run 已无运行时为 `{"scopes": []}`。回滚要带的 `expected_epoch` 是目标节点作用域行（`owner_ref` 为节点 id，且 `state != "discarded"`——废弃行的代次已 +1，驱动不认）的 `scope_epoch`，`expected_root_epoch` 是根作用域行的 `root_epoch`。
- `GET /api/v1/runs/{id}/operations/{operation_id}` → `RunAPI.get_run_operation`：操作记录原样；run 或操作不在账 404、run 已无驱动运行时 409、驱动侧其他异常 503。

三个面此前 `RunAPI` 已实现而未接路由（HTTP 面死代码）；字段明细见 `docs/specs/traceback-workspace-rollback.md` §14.3。

## 11. 跨机实验结论（X1）

形态：本机两个子进程 `workflow-controller serve` 当 A / B 两台机器，只走真实 HTTP 面（`workflow-controller restore` 子进程是 daemon 恢复端点的薄客户端），不经 context-bay。A 有夹具（cannbot 的 plugin 布局 `<A>/cannbot/plugins-official/mini-registry/`）、工作目录基线非空（预置 `README.md`）；B 的 `HOME` 为空、任何地方没有夹具、`work_dir` 路径完全不同（`<B>/data/projects/op-task`）。测试：`packages/plugins/graph/tests/test_cross_machine_restore.py`（标 `e2e`；一个 test 按卡片分 9 个断言块，第 9 步按卡片落在第 5 步之后；约 45 s，其中 X0 的两条原地基线约 25 s）。手工步骤：`examples/mini-registry/README.md`。逐步结论（全部通过）：

| 步 | 结论 | 证据（断言块） |
|---|---|---|
| 1–3 A 到闸门、WIP、导出 | `write-design` 通过、`cp1-hold` 停在闸门时往它的作用域工作区写未跟踪文件 `wip-note.txt` → `pause` → `export {with_state}` → 轮询 → 下载 zip（`state.tar.gz`、`workflow.json`、`workflow.schema.json`）；`workflow.json` 无 `lineage`（A 是原 run） | 块 3、4 |
| 5 B 恢复 | 201 回执 `parent_run_id == A run_id`、`status paused`、`warnings == [environment_unverified]`；`labels.origin == restored`、`parent_state_id == workflow.json.data.state.sha256`、`restore_paths` 记 A 的三处原值；`/state` 逐节点（状态、代次、尝试）与 A 暂停前相同，只差 `cp1-hold` 的 `running → stopped`；`<B run 根>/definition/` 4 个目录（入口 skill + 3 个兄弟）、`agents/`、`program/` 在；记录库 `program_ref` 落 `definition/`、快照 `yaml_path` 落 `program/`；B 的 HOME、settings、run 根与 `work_dir` 里没有 A 的任何路径（字节扫描；两处按设计除外：daemon 记录库 `runs.labels.restore_paths` 保留 A 的原值作诊断，库文件不在扫描范围；`cp1-hold-w*` 作用域 worktree 里的 `.workflow/status.json` 是作用域基线提交的历史产物，续跑后该 worktree 被回收），夹具不在 B 的任何地方；`work_dir` 已检出且是 CP1 现场（基线 `README.md` 在、`design/` 在、无 `op/`）；B 的私有仓集成线 = A 的全部 CP1 提交 + 顶上一个 `restore: rebind workflow status`；**WIP 成立**：`cp1-hold-w<序号>` worktree 的 `git status --porcelain` == `?? wip-note.txt`，内容与 A 侧相同（B0 / B3 / B5 只机械走通，这里第一次有真实差异） | 块 5 |
| 9 崩溃重启 | 恢复后、续跑前 `SIGKILL` B 的 daemon，同 `--settings-dir` / `HOME` 重启 → boot 恢复链接住该 run：仍 `paused`、`/state` 与记录库原样；随后续跑照常完成 | 块 9 |
| 6 B 续跑 | `resume` → completed；`dist/manifest.json` 列全（15 个文件，逐文件 sha256 相符）、`tests/report.json.failed == 0`；`op/build.json.skills_root` 与三个分支构建记录的 `skills_root` / `script` 都以 `<B run 根>/definition` 开头（`$SKILLS` 重定位成立），`env.json` 仍是 A 的路径（历史产物不动）；`dist/` 可比文件（10 个）与 X0 全程基线逐文件 sha256 相同；完成后 B 的 HOME 仍空，settings、run 根、`work_dir` 里只有 `env.json` 提到 A | 块 6 |
| 7 B 回滚 | 同一 zip 再 `restore` 到另一个 `work_dir`：201（纯 bash 无成员会话，不触发 409；B1 复合主键修后同包二次导入成立）→ 放行 → `gen-branches` 通过 → `pause` → `POST /runs/{id}/driver/op {op: rollback_nodes, targets: [cp1-hold, gen-branches] 各带 expected_epoch, expected_root_epoch}`（代次取自 `GET /runs/{id}/scopes`）→ `GET /runs/{id}/operations/{operation_id}` 到 `succeeded`，回执与 B5 进程内回执同形（`new_gen 1`、`new_root_epoch` + 1、`discarded.gen-branches` 3 个分支、`retract_line`）→ 改 `design/design.json` 与 `DESIGN.md` 的 `branch_count` 3 → 2 → `resume` → completed，`op/op.txt` 2 行、`dist/` 13 个文件列全；`cp1-hold` / `gen-branches` 代次 1 而 `merge-branches … deliver` 代次 0（此前未跑过，不是 +1），旧代次进 `retired_instances`，新子图只剩 `build-branch-b0`、`b1`；可比文件（9 个）与 X0 原地回滚基线逐文件 sha256 相同 | 块 7 |
| 8 负例 | 全走 HTTP：解压后翻 `state.tar.gz` 的 gzip 魔数 → 422（`state.tar.gz 无法打开或解包`；`workflow.json.data.state.sha256` 与文件不符，人可核对）；归档内文件改一字节、清单不动 → 422（逐文件 sha256：`文件摘要不符`）；改 `manifest.format_version` 后重打 tar（manifest 不在 `files[]` 里，重打后摘要自洽）→ 422（`format_version 不匹配：归档 kernel-1/graph-1/ws-1，本 controller kernel-7/graph-1/ws-1`）；脏 `work_dir` → 409（`工作目录相对集成线有未提交改动`，树目录随拒绝清理）；四次拒绝 `GET /runs` 条数与记录库各表行数都不变，被拒的落点目录不出现；`--reset` → 201，无 `root_checkout_not_clean`，未跟踪的 `notes.txt` 已删 → 该 run 在暂停态直接对已集成的 `write-design` 请求回滚 → `succeeded`，放行后续跑、`cp1-hold` 再次停到闸门（恢复 → 回滚 → 续跑链路在 reset 路径上成立；此前 `notes.txt` 留在根检出里，这一步被「根检出存在未提交变化」拒绝）。回滚须在放行前做：放行后 `cp1-hold` 的集成会经父侧状态提交把根目录里的未跟踪文件扫进集成线（不清理时实测该提交里有 `notes.txt`），之后再回滚看不出差别 | 块 8 |

体量（结清 §8 (d) 的"待 X1 测"）：本夹具 `state.tar.gz` 21 KB（解包 79 KB：`ledger.json` 29 KB、`definition/` 23.5 KB、`program/` 12 KB、`workspace/` 9.8 KB，其中 `repo.bundle` 3.9 KB），zip 24 KB，A 的 `work_dir` 48.7 KB——bundle 仍约为 `work_dir` 的 8%；夹具很小，真实 cannbot 项目的绝对值不由此推。

与设计稿 §8.9 / 卡片的差异：

1. **HTTP 面的血统与作用域代次（X1 首测的缺口，B6 补齐）**：首测时 `GET /runs/{id}` 的 `run`（`run_record_to_dict`）没有 `labels`，也没有 `GET /runs/{id}/scopes`，X1 只能读 B 本机 daemon 的记录库（`<启动目录>/.workflow-controller/events.db`，只读连接）——真跨机时远端操作方拿不到。B6 后 `labels.parent_run_id` / `restore_paths` 取自 `GET /runs/{id}`，回滚要带的 `expected_epoch`（目标节点作用域行的 `scope_epoch`，`owner_ref` 为节点 id）与 `expected_root_epoch`（根作用域行的 `root_epoch`）取自 `GET /runs/{id}/scopes`，操作状态经 `GET /runs/{id}/operations/{operation_id}`；X1 的 `_ledger` 与第 7 步只按这些 HTTP 面取值（§10），记录库直读保留作交叉核对：`run` 行的 `work_dir` / `program_ref` / `labels` 与 `runs` 表一致，`/scopes` 与 `scopes` 表逐行一致，HTTP 作用域代次 == 快照 `state.nodes[*].workspace_scope_epoch`（驱动核验 `expected_epoch` 的依据）。手工步骤同样只走 HTTP。
2. **"篡改一字节"的拒绝门随落点而定**：翻在 gzip 流的哪个区段不定，拒绝门随之为 `无法打开或解包` / `manifest.json 缺失或不可解析` / `归档文件集与清单不符` / `文件摘要不符` 之一（审查实测 11% / 43% / 33% / 13%），任一门皆 422 零写入。测试用翻 gzip 魔数做确定性负例；逐文件 sha256 门另由"归档内文件改一字节、清单不动"一例覆盖。另：deflate 流坏在文件内容区时 `tarfile` 抛 `zlib.error`，曾逃到端点成 500，随本卡补上（§7 已知边界）。
3. `cp1-hold` 的作用域目录名是 `cp1-hold-w<树内建区序号>`（本实验 `w10`，不是 `w0`），按 glob 找。
4. B5 的 `_daemon` 拆成 `_spawn_serve` / `_await_serve` / `_stop_serve` 三段（`_daemon` 的签名与行为不变，B5 用例照旧），X1 据此做 SIGKILL 后同参数重启。
5. 第 10 步（换 OS 用户 / 容器）未做：本实验 A / B 的差异是目录布局、`HOME` 内容与 `work_dir` 前缀，用户名与 OS 相同。
6. B5 (b) 记录对照（`test_restored_rollback_resume_ledger_matches_in_place_control`）里两类进程事件在两条路径上本来就不对称，比对前滤掉（`_comparable_events`，既有 flake 随本卡修）：① 被杀进程的退出事件（`process_exit` 负返回码）——导出侧暂停后立即导出，退出事件未落或被丢（`run_host._write_process_exit` 对已删 run 短路且 `suppress(Exception)`）；产品侧另开 issue：暂停前须落完被杀进程的退出事件。② 闸门节点 `cp1-hold` 主进程的进程事件——原地路径在闸门暂停时杀它、恢复路径里它是导入的 stopped 断点，而且原地路径偶见它漏杀成孤儿（进程注册晚于组杀的既有竞态，`run_host.kill_processes` 的注释）、放行后正常退出多出一对 `process_output` + `process_exit`；产品侧另开 issue：暂停不得漏杀刚起步的进程。
7. **`/scopes` 含已废弃的作用域行**（B6 切 HTTP 后实测）：恢复出的 run 续跑时 `cp1-hold` 的 stopped 断点重试，旧工作区 `cp1-hold-w10` 被废弃（`state == "discarded"`，代次 +1 变 2）并新建 `cp1-hold-w12`（代次 1），同一 `owner_ref` 两行并存；回滚要带的 `expected_epoch` 须取 `state != "discarded"` 行的 `scope_epoch`（§10）。X1 的 `_ledger` 据此过滤，交叉核对（HTTP 代次 == 快照映射代次）在不过滤时会失败。
