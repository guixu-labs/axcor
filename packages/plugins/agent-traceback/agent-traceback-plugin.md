# Agent Traceback 插件开发者指南

> 面向**想改 `packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback` 的开发者**。讲清两件事：
>
> 1. **代码做了什么**——每个模块职责、关键调用链、不可破坏的不变量；
> 2. **为什么这样写**——背后的设计权衡，便于改进时不踩坑。
>
> 阅读前置：了解 Workflow Controller 的 orchestrator / driver / event_router / plugin 概念即可。深逻辑细节可对照 深逻辑解析（实时）（原链接目标未入库） 与 深逻辑解析（db 重建）（原链接目标未入库）。

---

## 0. 作用与边界

插件管理检查点、文件快照和重放流程。原生对话历史由对应 Driver 读写。两种入口共用检查点存储和重放编排。

- **从检查点重放**。主 Agent 派发直接子 Agent 时，插件保存文件快照。嵌套派发发生在子会话内，不在主会话上另设检查点。重放时插件恢复文件，宿主选择源会话绑定的 Claude CLI 或 OpenCode Driver。Driver 创建独立的原生会话，返回新 ID 和运行环境，插件据此启动续跑。
- **从 cannbot SQLite 归档重建**。插件按时间线恢复文件和 Git 历史，将主会话消息整理成 `SessionHistory` 交给 OpenCode Driver 写入目标工作区。重建完成后可以沿用同一套检查点重放流程。

[原生会话读取与恢复绑定](../../../docs/specs/driver-transcript-recovery.md) 定义了驱动选择与生命周期。普通查询可使用归一化的 `RawInteraction`。分支续跑还要保留原生行、消息关联和工具调用边界，交给 Driver 在原始记录上操作。

---

## 1. 插件文件结构

```
packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/
├── __init__.py            # 空
├── config.yaml            # 插件配置（见 §7）
├── plugin.py              # AgentTracebackPlugin：钩子入口 + 引擎/存储 per-project 缓存 + 重放/重建入口
├── checkpoint_store.py    # Checkpoint dataclass + checkpoints 表 DDL/CRUD（与 events 同库）
├── snapshot_engine.py     # SnapshotEngine：rsync→git add→commit，restore/preview 文件态
├── traceback_runner.py    # 恢复检查点，委托宿主创建会话分支并启动续跑
├── web_api.py             # FastAPI router：列检查点 / 发起重放 / 预览文件态 / 导入 db
└── session_reconstructor/ # 从 cannbot db 重建会话的子包
    ├── __init__.py
    ├── db_reader.py            # cannbot db 读取 + 统一时间线交错排序
    ├── l2_transcriber.py       # Turn/ToolCall 与桥表 → SessionHistory
    ├── file_state_rebuilder.py # 重放 write/edit/bash + git 历史 + 快照仓
    ├── checkpoint_deriver.py  # task 边界推导检查点
    └── orchestrator.py        # 编排上述四步 + 注册 Workflow Controller session
```

原生历史操作位于内核 `packages/kernel/src/workflow_controller/driver/`。两个驱动的 `replay.py` 负责生成分支，`opencode/writer.py` 负责写入导入的历史。插件通过 `PluginServices` 使用这些能力。快照失败会记录状态，原生历史准备失败时不启动新 worker。

---

## 2. 数据流全景

### 2.1 实时检查点 + 透明重放

```
┌───────────────────────── 检查点写入（session 跑时） ─────────────────────────┐
│ worker：「我要派 subagent X」                                                  │
│   ↓ Driver 从原生事件或子会话轮询中识别子 Agent 启动                          │
│   ↓ SubagentTracker 发出 subagent_start，插件的拦截器等待快照                   │
│   ↓    AgentTracebackPlugin._snapshot_subagent_start                          │
│   ↓       ├─ _resolve_engine(cwd)              [per-project 缓存]              │
│   ↓       ├─ cp_store.list_sync               [算 next_n / parent]            │
│   ↓       └─ await engine.snapshot(...)       [阻塞 worker，管道背压]           │
│   ↓            ├─ async with self._lock       [串行化]                          │
│   ↓            ├─ asyncio.wait_for(_do_snapshot, 30s)                          │
│   ↓            │    ├─ _sync_mirror()         [rsync 或 Python]                │
│   ↓            │    ├─ git add -A --force                                      │
│   ↓            │    ├─ git commit --allow-empty  [结构化 trailer]              │
│   ↓            │    └─ git rev-parse HEAD     → git_ref                        │
│   ↓            └─ await cp_store.store(cp)     [INSERT OR REPLACE]            │
│   ↓                                                                          │
│   钩子返回，worker 继续，subagent X 真正动手写文件                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

透明重放由 `TracebackRunner.run` 编排。

```text
POST /api/sessions/{sid}/traceback
  → 验证检查点、原生会话 ID 和来源驱动
  → 恢复文件快照，在独立工作目录准备 Git
  → PluginServices.fork_history(driver_id, ...)
      → Claude CLI 或 OpenCode Driver 生成分支
      ← 新原生会话 ID、分支环境变量
  → PluginServices.start_resumed_session(...)
  → 登记临时目录，供会话删除时清理
```

### 2.2 从 cannbot db 重建会话

```
POST /api/sessions/import-db {db_path, target_cwd, confirm: true}
  ↓ 前置：仅回环客户端（非回环 IP → 403）；缺 confirm → {ok:false}；reconstruct.enabled=false → {ok:false}
  ↓ plugin.import_session → ReconstructOrchestrator.import_session
  ↓   0. CannbotDbReader.validate + read_session + read_timeline + read_bridges
  ↓        └─ framework 校验（opencode / claude-code-proxy，见 §4.8.1 方言归一化）
  ↓   1. build_history(timeline, meta, origin_cwd, bridges) → SessionHistory
  ↓      PluginServices.history_writer().write_session(...)
  ↓        → SessionWriteResult（分支环境、输出路径、派发位置、消息数、片段数）
  ↓   2. FileStateRebuilder.replay(timeline)
  ↓        → <target_cwd>/.workflow-controller/snapshots/.git + <target_cwd>/.git + list[CheckpointFileState]
  ↓   3. CheckpointDeriver.derive(...)
  ↓        → list[Checkpoint]（用临时 session_id 占位）
  ↓   4. PluginServices.create_session(SessionConfig) → session
  ↓        ├─ 设置 driver_id="opencode"、native_session_id 和 loop_status="yes"
  ↓        ├─ 登记 birth_traceback，调用 persist_session 保存归属
  ↓        └─ store_events 写入 reconstructed_session_imported
  ↓   5. dataclasses.replace(cp, session_id=session.id) → CheckpointStore.store_sync
  ↓        → 守护进程库（PluginServices.events_db_path(session.id)）的 checkpoints 表
  ↓   6. _synthesize_historical_events → 合成 SUBAGENT/STEP_FINISH 事件供 Dashboard 展示（Phase 1.7 后；之前为 RESULT）
  ↓
  返回 {ok, session_id, native_session_id, checkpoints[], fork_cwd, opencode_db_path}
```

重建完成后可以通过 `TracebackRunner.run` 从已生成的检查点重放。

---

## 3. 核心概念与不变量

改进任何一处前，先确认没有破坏下面这些不变量。

### 3.1 存储与归属

| 存储 | 路径 | 谁建/写 | 谁读 |
|---|---|---|---|
| `events.db` 的 `events` 表 | 守护进程库（启动目录 `.workflow-controller/events.db`） | 核心 `EventStore` | web、traceback 反查 `event_rowid` |
| `events.db` 的 `checkpoints` 表 | 同上（同库） | **插件 `CheckpointStore`** | web 列检查点、重放查 cp |
| 快照仓 git repo | `<cwd>/.workflow-controller/snapshots/.git` | **`SnapshotEngine`** | restore / list_files / read_file |
| OpenCode 原生会话 | 来源库或 `<fork_cwd>/.workflow-controller/opencode/opencode.db` | OpenCode 运行时和 OpenCode Driver | OpenCode Driver 与续跑进程 |
| Claude CLI 原生会话 | 来源项目的 JSONL 或分支 `CLAUDE_CONFIG_DIR/projects/` 下的 JSONL | Claude CLI 和 Claude Driver | Claude Driver 与续跑进程 |

**关键约束**：

- `checkpoints` 表**物理上**留在 `events.db`（与 `events` 同库，便于 `event_rowid` 双向可查、备份/迁移一致），但 **DDL + CRUD 全部归插件**——核心 `EventStore` 不含 checkpoint 概念。插件经 `PluginServices` 能力端口（`events_db_path`）拿 db 路径后**自己开连接**操作。
- 快照忽略 `.workflow-controller/`。每次重放由 Driver 在新工作区内创建私有历史，嵌套重放时按上一层的工作目录与环境选择来源。
- OpenCode Driver 只复制表结构和允许复制的全局元数据。已有会话、账户和凭据表中的记录不会随数据库初始化带入分支。运行时所需的独立认证文件由驱动另行处理，见 §4.5。

### 3.2 透明重放首轮信号

默认首轮提示为「请继续你之前的工作。」。用户可通过 `overrides.initial_prompt` 修改提示。历史由原生会话提供，重放不会重新发送历史指令。

### 3.3 OpenCode 按消息截断

opencode 一条 assistant 消息可含多 part（reasoning + text + task）共享同一 `message_id`。part 级截断（只丢 task part）会留下同 message 的「我将调用 X」前置 text/reasoning——形成「孤儿文本」，worker 误以为自己已派过 X → 跳过 X。

OpenCode Driver 的 `read_main_session_parts` 优先按 `exclude_message_id` 丢弃整条派发消息及其后的记录。旧库无法取得消息 ID 时可按 `exclude_part_id` 截断。Claude CLI 根据派发工具所在的 JSONL 行截断，见 §4.5。

### 3.4 子会话与派发位置

OpenCode Driver 优先使用检查点保存的 `main_part_id`。没有该字段时，`driver/opencode/replay.py` 的 `find_main_part_id_for_subagent` 查询主会话的 `task` 片段，在 `state.output` 中匹配子会话 ID。归档重建时，插件通过桥表或工具参数取得子会话 ID，写入 `HistoryToolCall.child_id`。Driver 在工具输出缺少该 ID 时添加 `task_id: <子会话 ID>`，并返回 `task_part_ids`，供插件登记检查点。

### 3.5 两个 git 仓严格分离

重建时最容易踩坑。**项目 `.git` 与快照仓互不干扰**：

| | 项目 `.git`（`<cwd>/.git`） | 快照仓（`<cwd>/.workflow-controller/snapshots/.git`） |
|---|---|---|
| 创建者 | session 的 git 命令重放 | `SnapshotEngine._ensure_repo` / `FileStateRebuilder._ensure_snapshot_repo` |
| 内容 | 项目真实历史 | 检查点文件态快照（每检查点一 commit） |
| 是否镜像进 `working/` | **否**（`.git` 在 `DEFAULT_IGNORE_PATTERNS`） | 自身即仓 |
| 消费者 | `TracebackRunner._init_git_sandbox` 复制到 fork | `SnapshotEngine.restore` 抽文件态到 fork |

**快照不捕获项目 `.git`**，与实时 traceback 行为完全一致（实时时项目 `.git` 也被快照排除，fork 时由 `_init_git_sandbox` 从 origin 复制）。

### 3.6 best-effort 约定

| 钩子 / 入口 | 调用方 | async? | 阻塞 worker? | 失败影响 |
|---|---|---|---|---|
| `on_subagent_start` | driver hook 调用栈 | 是 | **是**（管道背压） | 快照超时/失败 → `status=timeout`，仍继续 workflow |
| `on_session_complete` | loop 完成回调 | 是 | 否（best-effort） | 落 `status=error`，不阻塞 loop |
| `_on_session_delete` | `session_delete` 事件拦截器 | 是 | — | 清理失败时记录日志 |
| `run_traceback` | web API `POST /traceback` | 是 | 起 fork session 后即返回 | 失败返回 `{ok:false, error}` |
| `import_session` | web API `POST /import-db`（仅回环客户端、须 `confirm:true`、`reconstruct.enabled` 开着；`reconstruction.log` 创建即 0600，被删重建亦 0600） | 是 | 同步走完后返回 | 失败返回 `{ok:false, error}` |

注意 `on_subagent_start` 是 `await`，**不是 fire-and-forget**——driver 端 poller/解析逻辑在等这个 await 返回前不会继续推进，worker 子进程的 stdout 管道会被背压暂停。于是 `engine.snapshot(...)` 有窗口把文件态冻结在「subagent X 真正动手写之前」。

---

## 4. 模块详解

### 4.1 `plugin.py` — 插件入口

`AgentTracebackPlugin`实现三个生命周期钩子 + 缓存 + 重放/重建入口。

#### 钩子

- `_on_subagent_start`（`plugin.py`，**异步、阻塞型**）：转发到 `_snapshot_subagent_start`。调用链见 §2.1。
- `_on_session_complete`（`plugin.py`，异步、非阻塞）：打终态检查点 `trigger=session_complete`、`agent_id=""`，让用户能从「workflow 跑完后的最终文件态」继续。幂等保护见 `_snapshot_session_complete`：已有 session_complete 检查点直接 return。
- `_on_session_delete` 清理检查点和已登记的重放目录。对用户指定的重建目录，插件依据 `birth_traceback` 记录的归属处理生成的文件，保留用户原有的 Git 仓库和项目配置。

#### 缓存

- `_engines: dict[str, SnapshotEngine]`：按 `Path(cwd).resolve()` 做 key 缓存 `SnapshotEngine`——与 `EventStoreRouter` 的 per-project 路由对称：同一 cwd 的 session 共用一个 engine（共用一个快照仓）。`_resolve_engine` 见 `plugin.py:189-210`。
- `_cp_stores: dict[str, CheckpointStore]`：按 db 路径缓存 `CheckpointStore`。
- `_fork_roots: dict[str, str]`：fork session_id → fork_root path 的 in-memory 生命周期追踪。`TracebackRunner.run()` 注册成功后登记；`on_session_delete` 取出 rmtree。**进程崩溃时此 map 丢失**——由启动期 `_reap_orphan_fork_roots`按 TTL（默认 7 天）扫描 host tempdir 里的 `workflow-controller-tb-*` 目录后备清理。活动集保护：reaper 跳过 pool 中且 `last_activity` 在 TTL 窗口内的 session 引用的 fork_root（liveness = `now - last_activity < TTL`），崩溃后 IDLE ghost 超 TTL 即回收。活动集不可判定（pool 枚举端口未装配或枚举失败）时该次启动整体跳过回收——liveness 保护不 fail-open，宁可孤儿目录堆积等下次可判定的启动再清。

#### 重放 / 重建入口

- `run_traceback`：构造 `TracebackRunner` 转发。
- `import_session`：构造 `ReconstructOrchestrator` 转发，产出物落到 `target_cwd/.workflow-controller/` 下。

### 4.2 `config.yaml` — 插件配置

见 §7 详述。关键字段：`enabled`（默认 `false`，加载即启用才生效）、`snapshot_dir`、`snapshot_timeout_seconds`（30s，须远大于 git 本身耗时）、`reconstruct` 段。

### 4.3 `checkpoint_store.py` — 检查点表

`Checkpoint` dataclass（`checkpoint_store.py:21-43`）+ `checkpoints` 表 DDL/CRUD。

#### 表结构（`checkpoint_store.py:97-122`）

```sql
CREATE TABLE IF NOT EXISTS checkpoints (
    checkpoint_id    TEXT PRIMARY KEY,        -- cp_<sid[:8]>_001 / cp_rc_<sid[:8]>_001
    session_id       TEXT NOT NULL,
    iteration        INTEGER NOT NULL,
    agent_id         TEXT,                    -- subagent 的 ses_xxx；终态检查点为空
    agent_type       TEXT,
    trigger          TEXT NOT NULL,           -- "subagent_start" / "session_complete"
    git_ref          TEXT,                   -- 快照仓 HEAD sha（核心字段）
    event_rowid      INTEGER,                -- 反向链接到 events 表
    main_part_id     TEXT,                   -- 重放时由 find_main_part_id_for_subagent 查
    parent_checkpoint_id TEXT,              -- 检查点链：上一条 cp_id
    created_at       TEXT NOT NULL,
    file_count       INTEGER DEFAULT 0,
    byte_size        INTEGER DEFAULT 0,
    status           TEXT DEFAULT 'ok'       -- ok/timeout/unavailable/skipped/error
);
CREATE INDEX idx_cp_session ON checkpoints (session_id);
CREATE INDEX idx_cp_parent  ON checkpoints (parent_checkpoint_id);
```

#### 双形式 API（sync + async）

```python
async def store(self, cp):     async with self._lock: self.store_sync(cp)
def store_sync(self, cp):     with self._connect() as conn: conn.execute("INSERT OR REPLACE ...", (...))
```

`asyncio.Lock` 只保护 async 入口防协程级重入；sync 入口直接走 sqlite（sqlite 自身 WAL + busy_timeout 保证并发安全）。两类调用方：

- async 钩子内（`_snapshot_subagent_start` / `_snapshot_session_complete`）：用 async `store`；
- 同步路径（web handler 列检查点、`on_session_delete` 删行、`TracebackRunner.run` 查 cp）：用 sync `get_sync` / `list_sync` / `delete_for_session`。

`get_latest_subagent_stop_rowid_sync`（`checkpoint_store.py:177-201`）查的是核心 `events` 表（同库）的 SUBAGENT stop 事件 rowid，给 checkpoint 补 `event_rowid` 反向链接。`except sqlite3.OperationalError` 回退处理 events 表尚未创建的场景。

### 4.4 `snapshot_engine.py` — 文件态快照引擎

`SnapshotEngine` 在独立快照仓 `<cwd>/.workflow-controller/snapshots/` 里为每个检查点打一次快照。

#### `snapshot()` 的两层保护（`snapshot_engine.py:344-395`）

1. `asyncio.Lock` 串行化（同一 project 的多个 subagent 排队打快照，git 不并发安全）；
2. `asyncio.wait_for` 30 秒硬超时——超时直接 `status=timeout` 跳过该检查点（无 `git_ref`，不可重放），不阻塞 workflow。

**为什么 30s 而不是 git 本身耗时的 0.1s？** 见 `snapshot_engine.py:49-58`：opencode 驱动的后台 poller 会对体量可达数 GB 的 opencode.db 做同步全索引扫描（`list_subagent_session_ids`），冷缓存时阻塞事件循环 1-2s。2s 旧值在「冷缓存 + 并发 subagent」场景会被吃光 → 检查点 timeout 落库。30s 留足余量。

#### `_do_snapshot()` 四步（`snapshot_engine.py:397-457`）

```python
# 1. 镜像 project_dir → working/（返回 (file_count, byte_size)）
file_count, byte_size = await self._sync_mirror()
# 2. git add -A --force（独立仓，须收全部镜像文件，不受项目 .gitignore 影响）
rc, _out, err = await _run_async(["git", "add", "-A", "--force"], cwd=self.snapshot_dir)
# 3. commit（结构化 trailer，--allow-empty 让无变更也产生独立 commit）
msg = self._build_commit_message(...)
rc, _out, err = await _run_async(["git", "commit", "-m", msg, "--allow-empty"], cwd=self.snapshot_dir)
# 4. 取 HEAD sha 作为 git_ref
rc, out, err = await _run_async(["git", "rev-parse", "HEAD"], cwd=self.snapshot_dir)
git_ref = out.strip()
```

`_sync_mirror`（`snapshot_engine.py:459-471`）先试 rsync（`--checksum` 而非 size+mtime，避免「同秒同尺寸不同内容」漏掉——subagent 改一个配置数字常见此情形），rsync 不可用降级纯 Python `_python_sync_mirror`（`snapshot_engine.py:173-240`，按 size+mtime_ns 增量、删源已删文件、清空目录）。

**关键约束**（`snapshot_engine.py:8-10` docstring）：`snapshot` 是 `async def`，调用方**必须** `await`——绝不能 `spawn`/`create_task` fire-and-forget，否则 worker 在后台快照期间继续写文件，捕获的就不是检查点时刻的文件态。这正是 §3.6 说「阻塞型钩子」的根因。

#### `restore()` — 重放时抽文件态（`snapshot_engine.py:497-543`）

```python
def restore(self, git_ref: str, dest_dir: Path) -> bool:
    # 空检查点回退：git ls-tree 前置回退，无 working/ 条目 = 空文件态
    # git archive <ref> working | tar -x --strip-components=1 -C dest_dir
```

用管道 `git archive | tar -x` 而不是 `git checkout`：**不污染快照仓的工作树**，直接抽出某 ref 的整树到任意 dest_dir。`--strip-components=1` 剥掉 `working/` 前缀。空检查点回退（`snapshot_engine.py:510-516`）是实时/重建共享 fix：首个 `subagent_start` 前若无 write，commit 不含 `working` tree 条目 → `git archive` 会失败，此情况视为「成功恢复空文件态」返回 True。

ref 本身先用 `git cat-file -e <ref>^{commit}` 校验：ref 不存在或快照仓损坏返回 `ok=False`，不得与「空检查点」混为同一成功分支（否则重放会从空目录静默开始）。`dest_dir` 解包前先清空（目录不保留则 rmtree 后重建），与 docstring 一致——复用目录不残留上一次的旧文件。

#### 预览（`list_files` / `read_file`）

`snapshot_engine.py:547-610`。用 `git ls-tree` / `git cat-file -s` / `git show`，不 restore 直接看。供前端在重放前浏览文件态决定从哪重放。

### 4.5 Driver 负责原生历史

插件经 `PluginServices.replay_source` 查询来源，经 `PluginServices.fork_history` 创建分支。宿主将参数装入 `ForkRequest`，按指定的 `driver_id` 创建 Driver。驱动的 `fork_history` 返回 `ForkResult`，插件只接收新原生 ID 和环境变量。输入输出类型见 [driver/transcript/replay.py](../../kernel/src/workflow_controller/driver/transcript/replay.py)。

#### OpenCode

[driver/opencode/replay.py](../../kernel/src/workflow_controller/driver/opencode/replay.py) 的 `fork_history` 在源目录存在分支库时优先读取该库，支持重建会话的重放和分支上的再次重放。其他会话沿用来源环境。目标库必须独立且尚未使用。

1. 中间检查点按 §3.3 和 §3.4 定位派发边界。终态检查点跳过边界排除。
2. `init_fork_db_from_source` 以只读方式打开模板，按依赖顺序复制表、视图、索引和触发器，保留 `user_version`、迁移信息和指定的全局元数据。新库的历史由本次写入提供。
3. `seed_prebuilt_session` 将保留的片段和所属消息一起写入新库，维持 `message_id` 和 `parentID` 引用。新会话 ID 采用 `ses_tb_` 前缀，`parent_id` 置空，工作目录改为分支目录。
4. 驱动设置 `XDG_DATA_HOME` 指向分支内的 `.workflow-controller/`。它会尝试复制宿主的 `auth.json`，并在分支内写入 `.opencode/opencode.json`。此配置可能允许访问工作区以外的路径，详见 §9.6。

#### Claude CLI

[driver/claude/replay.py](../../kernel/src/workflow_controller/driver/claude/replay.py) 根据来源原生 ID、工作目录与环境定位 JSONL。中间检查点取检查点时间之前、匹配子 Agent 类型的最近一次 `Agent` 或 `Task` 工具调用，允许的时间差为快照超时加 30 秒。驱动保留派发行之前的历史。终态检查点保留全部完整记录。缺少源文件、找不到匹配的派发或截断后没有用户消息会导致重放失败。

驱动为分支分配 UUID，把原生记录中的 `sessionId` 改为新值，并将 JSONL 写到 `<fork_cwd>/.workflow-controller/claude/projects/` 下。它把 `CLAUDE_CONFIG_DIR` 指向这份私有配置，按需复制来源配置和凭据。分支目录可能包含敏感文件。

两条路径都使用 [driver/transcript/paths.py](../../kernel/src/workflow_controller/driver/transcript/paths.py) 将原工作目录的引用改到分支目录，覆盖结构化路径字段、正文和嵌套工具参数。路径改写只改变对话记录里的引用，文件访问范围仍取决于运行时权限。

### 4.6 `traceback_runner.py` — 透明重放编排

#### 前置校验

`TracebackRunner._preflight` 验证检查点归属和 `git_ref`，经 `PluginServices.find_session` 获取内存会话。会话已离开内存时，经 `load_roster_session` 读取持久化配置和 `native_session_id`。缺少有效文件快照、原生会话 ID 或来源仍在运行时拒绝重放。

来源优先使用 `driver_id`，旧记录回退到配置的 `runtime`。两项都缺失时由宿主识别原生记录。当前支持 `claude_cli` 和 `opencode` 两种来源。有效目标运行时必须与来源一致，环境变量导致的冲突同样会被拒绝。

#### 恢复文件和准备分支

`_make_fork_cwd` 在系统临时目录创建 `workflow-controller-tb-<随机串>/cwd/` 并解析真实路径。插件恢复检查点的文件快照，优先采用快照中保存的 Git 历史，再按配置尝试复制源项目的 Git 历史，必要时执行 `git init`。插件随后将来源 ID、原工作目录、原环境和检查点交给宿主创建历史分支，详见 §4.5。

#### 启动续跑

插件继承源会话配置，按分支更新工作目录、运行时、初始提示和环境。分支有独立的运行归属，`birth_traceback` 保存来源。设置覆盖项时采用用户指定值。未明确覆盖 `max_iterations` 且已有循环配置时，增加 10 轮余量。

```python
session = await self._services.start_resumed_session(
    config,
    resume_native_session_id=seed.new_native_session_id,
    plugin_metadata={"agent_traceback": {"birth_traceback": birth}},
    start_action="traceback_session_started",
    inherit_overlays_from=pre.origin_session_id,
    initial_current_iteration=int(pre.cp.iteration) if pre.cp.iteration else None,
)
```

成功后，插件用 `register_fork_root` 登记临时目录并在删除会话时清理。启动前失败或取消时，`_execute_replay` 的 `finally` 清理未登记目录。启动时的孤儿目录回收器按配置的保留期处理崩溃残留。

### 4.7 `web_api.py` — FastAPI router

`web_api.build_router` 注册以下端点。

| Method | Path | 用途 |
|---|---|---|
| GET | `/api/sessions/{sid}/checkpoints` | 列出检查点 |
| GET | `/api/sessions/{sid}/traceback/runtime` | 获取源会话的重放运行时 |
| POST | `/api/sessions/{sid}/traceback` | 发起重放，body `{checkpoint_id, runtime?}` |
| GET | `/api/sessions/{sid}/checkpoints/{cpid}/files` | 列某检查点文件态直接子项（`?path=<sub>` 下钻） |
| GET | `/api/sessions/{sid}/checkpoints/{cpid}/file` | 读某检查点单文件内容（`?path=<rel>`） |
| POST | `/api/sessions/import-db` | 由归档重建，要求回环客户端、`confirm: true` 并启用 `reconstruct.enabled` |
| GET | `/api/sessions/import-db/log` | 按 `target_cwd` 读取导入日志 |

**插件 reload 友好**（`web_api.py`）：路由在 app 启动时注册一次，闭包持有**按名解析插件的回调**（`PluginServices.plugin_by_name`）而非插件实例。每个请求经该回调解析当前已加载的 `agent_traceback` 实例——Settings 页 runtime `reload_plugin`（卸载旧、装入新）后，API 端点仍然落到**活跃**实例，不会指向已卸载的实例。

> **运行期 toggle 启用时的路由注册位置**（设计补充）：当 plugin 启动时为 disabled（不在 `orchestrator.plugins` 中）、用户在 Settings 里运行期 toggle 启用时，插件管理路由（`web/routes/plugins_routes.py` 的 toggle handler）经 `CoreAPI.plugin` 完成翻转与重载后，把 plugin router 交给 Console 装配器注入的注册回调补挂载。但 `app.include_router` 把 router **追加**到 `app.router.routes` 末尾——排在 SPA 挂载（`web/spa.py`）已注册的 catch-all `@app.get("/{full_path:path}")` 之后。Starlette 按注册顺序匹配，GET 请求会被 catch-all 截胡返回 `{"error":"not found"}` 404，永远到不了 plugin router（catch-all 只注册了 GET，故 POST 不受影响——这是诊断该问题的鉴别性特征）。因此运行期补注册时，必须把 plugin router 插到 catch-all **之前**的位置，而非 append 到末尾。

### 4.8 `session_reconstructor/` — db 重建子包

重建与检查点重放共享 `SnapshotEngine` 和 `CheckpointStore`，原生历史写入由 Driver 提供。

#### 4.8.1 `db_reader.py` — 时间线交错排序

设计文档 §2.2 实测样例 db：主 agent（`isSubagent=0`）只有 43 个 tool call（多为 `task` 派发 + 少量 `read`），**2143 个 tool call 在子 agent 里**——文件态变更几乎全发生在子 agent 内。若只重放主 agent 的工具，重建出来的工程目录几乎是空的。因此必须**跨主/子统一按 `startedAt` 排序重放**。

**框架方言归一化（读取时一次性完成）**：不同 framework 录制的 db 工具名不一致——opencode 用 `task`/`write`/`edit`/`bash`（小写），claude-code-proxy 用 `Agent`/`Write`/`Edit`/`Bash`（Claude 原生大写）。下游四处消费点（时间线 interleaving、L2 转写、文件重放、事件合成）都需要 opencode 方言，故在 `_read_tool_call_rows` 读取处经 `_TOOL_NAME_ALIASES` 统一映射（`Agent→task`、`Write→write`、`Edit→edit`、`Bash→bash`、`Read→read`、`MultiEdit→multi_edit`…），未知工具名原样透传。单一归一化点让所有下游零改动获得多框架支持；转写进 fork opencode.db 的 tool part 也自然用 opencode 原生名，resume 语义正确。工具**参数键**同样有方言差异：opencode 是 camelCase（`filePath`/`oldString`/`newString`），Claude Code 原生是 snake_case（`file_path`/`old_string`/`new_string`）——文件态重放对两种键形都接受（见 §4.8.3）。`NotebookEdit`/`Patch` 等其余 Claude 原生工具暂无归一化与重放支持，按未知工具透传并在重放时跳过。

**`role='system'` turn 过滤**：cpx 导出的 db 会把 per-request 注入的系统上下文（environment 描述、token 计数器）录成 `role='system'` 的 Turn——实测一个 session 可达 7.6 万行、全部共享导出时刻的 `createdAt`。它们不是对话内容，进时间线会污染 L2 转写与主 turn 计数，`_read_turn_rows` 读取时直接丢弃（opencode 方言本就不用 Turn 存 system prompt，双方言下丢弃均安全）。过滤条件是 `COALESCE(role,'') != 'system'`——只丢显式 system 行；`role IS NULL` 的行在 SQLite 三值逻辑下会被 `!=` 一并滤掉，故显式保留（转写时按 assistant 处理）。

交错算法（`db_reader.py:275-381`）：

1. 从 `InteractionBridge` 建 `bridge_map: {dispatchToolCallId → subagentSessionId}`。**`dispatchToolCallId` 的命名空间是 `ToolCall.id`（录制器 cuid），不是 `ToolCall.toolCallId`（框架原生 call id，如 `toolu_…`）**——查找时先按行 id、再按 `toolCallId` 回退查找，两个键都查；
2. 读全量 Turn + ToolCall，索引：`tcs_by_turn`、`sub_turns`；
3. 主 agent turn（`isSubagent=0`）按 `(turnIndex, createdAt)` 排序；
4. 遍历主 turn，每个 turn：emit turn entry → 对该 turn 的每个 tool_call（按 `startedAt`）：emit tool_call entry → 若是 `task` tool_call，**先解析子会话 id（bridge 优先、args 回退）再 emit**——task 条目的 `subagent_session_id` 必须携带解析结果：检查点链路只读 `entry.subagent_session_id`、args 抽取仅作回退，而 cpx 的 task args 不含 `subagent_session_id`（子会话 id 只在 bridge 里，键 = `ToolCall.id`），emit 后再解析会把空值钉进条目——检查点 `agent_id` 全空、`main_part_id` 查不到、拓扑节点不可重放；随后 `_interleave_subagent` 把子 agent 的全部 turn + tool_call 按 `turn.createdAt` 序交错 emit；
5. **嵌套派发递归 interleave**：子 agent 自己也可能派 task（实测 cpx db：Designer 派 4 个 Explore、Developer 派 2 个）。`_interleave_subagent` 遇到子 agent 的 `task` tool_call 时递归 interleave 其孙 agent 的 turns——否则孙 agent 的 turn 被整体丢弃，文件态重放缺失；
6. 末尾若有孤儿子 turn（无对应主 task call），按时间序追加 + warning。判重用**全局已 emit sid 集合**：同一集合实例贯穿主循环派发、孤儿补齐与 `_interleave_subagent` 递归层（兼作防环 `seen`），子会话从任一入口 emit 过一次即登记、后续各入口直接跳过。Turn 行序不保证祖先先于后代（时间线依赖末尾全局 ts 排序，行序不被信任）：循环先补齐后代、再补齐孤儿祖先时，祖先的递归层看不到已 emit 的后代，会再 emit 一次；主循环两个 task 派发指向同一子会话同理。重复 Turn/ToolCall 会进 `FileStateRebuilder` 被重复重放（write/edit/multi_edit 二次改写、bash 追加型命令二次执行），文件态失真；
7. 全局按 ts 稳定排序（Python list.sort 稳定，同 ts 保持插入顺序——让主 turn 在其 task call 前）。

缺失数据的回退：

- **`startedAt` 为 NULL**（旧 db）：`_iso_to_ms(tc.get("startedAt")) or _iso_to_ms(tc.get("completedAt"))` 回退到 `completedAt`，再退到 turn 的 `createdAt`。
- **`InteractionBridge` 缺失**：`_extract_subagent_sid_from_args`（`db_reader.py:384-394`）从 task 的 `argsJson.subagent_session_id` 抽——cannbot 录制时确实把子 session id 写进了 task 参数。
- **`InteractionBridge` 缺 `subagentTokens` 列**（旧版 recorder，`validate()` 只校验表不校验列）：`read_bridges` 先 `PRAGMA table_info` 探测，缺失时以 `0 AS subagentTokens` 回退读取，避免导入在 SELECT 上整体崩掉；其余列仍视为必备。
- **`Session.directory` 为空**（cpx 导出的常态，origin cwd 缺失）：orchestrator 从时间线上全部 write/edit/multi_edit 绝对目标路径的公共父目录推断项目根。公共父目录恰为某条目标路径的父目录（单文件或全部同目录）时视为退化——该目录更可能是项目根下的子目录而非根本身，过深的 origin 会让兄弟目录的绝对路径免于重写、或把文件拍平到 target 根，保守回退空串。推断失败（无绝对路径、公共目录退化到文件系统根）同样保持空——空 origin 下文件写入按原样绝对路径 best-effort、bash 命令与文本路径不做前缀重写（空串正则会退化为零宽匹配，把 target 路径插进每个非词边界位置，l2 转写与 bash 重放两侧同此守卫）。

`_iso_to_ms`（`db_reader.py:69-97`）**手算** UTC 而非用 `datetime.fromisoformat`——样例 db 全部以 `Z` 结尾（UTC），用 `calendar.timegm` 公式避免 `datetime` 时区设置差异，毫秒部分补齐到 3 位（`frac + "000")[:3]`）。失败返回 0（排序时退到最早），保证不抛。

#### 4.8.2 `l2_transcriber.py` 与历史写入

`build_history` 按原始顺序收集主 Agent 的 Turn，并以 `turnId` 关联工具调用。插件将 `<thinking>` 内容与正文分开，按桥表或参数解析子会话 ID，将工具参数解码为 JSON 值。归档中多个 Turn 的时间可能都等于导出时间，有工具调用时优先使用第一个有效的工具开始时间。子 Agent 的文件操作仍交给文件重建器。

插件使用 [plugin/session_history.py](../../kernel/src/workflow_controller/plugin/session_history.py) 定义的 `SessionHistory`、`HistoryMessage` 和 `HistoryToolCall` 传递数据。它经 `PluginServices.history_writer()` 请求目标 Driver，调用 `write_session(history, target_cwd=..., source_db=...)`。归档即使来自 `claude-code-proxy`，重建出的目标会话也使用 OpenCode。

[driver/opencode/writer.py](../../kernel/src/workflow_controller/driver/opencode/writer.py) 将输入整理为原生记录。

| 输入 | OpenCode 写入规则 |
|---|---|
| 用户消息 | 保存正文，过滤已由工具输出表达的回注行。后续消息 ID 沿用来源序号 |
| 助手消息 | 创建步骤起止片段，保留思考、正文及工具顺序，关联最近的用户消息 |
| 工具调用 | 保存原生调用 ID、参数、结果、状态和时间。补充缺失的子会话引用，见 §3.4 |

写入器将原工作目录引用改为 `target_cwd`，包括正文、思考内容、嵌套工具参数和输出。后续重放会再次将 `target_cwd` 改为新分支路径。两个阶段都需要处理各自的来源路径。

驱动在目标库的同级临时目录内初始化新库，沿用 §4.5 的结构复制逻辑。它按模板实际列写入占位项目和会话记录，拒绝源目标指向同一库或目标路径越出工作区。成功提交新库后才替换上一次导入的目标库。`SessionWriteResult` 返回输出路径、隔离环境、消息和片段数，以及供检查点推导使用的 `task_part_ids`。

`ReconstructOrchestrator._build_session_config` 优先采用 `target_cwd/workflow-controller.yaml` 的循环配置。未配置时根据检查点推导 `max_iterations`，下限为 10。

#### 4.8.3 `file_state_rebuilder.py` — 逐字节重放

**重放 = 逐字节回放 `argsJson`，非 LLM 重生成**（保真的根基）。`write` 的 `content`、`edit` 的 `oldString`/`newString` 都是 db 里原样录制的完整文本，重放时直接写盘——不经过任何 LLM。因此 `write`/`edit` 产出的文件与原始 session **逐字节一致**。

`_apply_write`（`file_state_rebuilder.py:247-256`）用 `write_bytes(content.encode("utf-8"))` 而非 `write_text`——不转码、不加尾换行，逐字节一致（含中文「hello\n世界」等）。`_apply_edit`（`:258-286`）精确匹配替换；oldString 不匹配 best-effort 跳过 + warning。

**路径重写只产出 `target_cwd` 内的路径**（`_rewrite_path`）：`argsJson` 的 `filePath` / `workdir` 属外部数据，绝对路径或 `..` 都可能逃出重建目录。解析后不在 `target_cwd` 内的目标一律跳过并记 warning（write/edit 不落盘、子进程 cwd 回退 `target_cwd`），重放永远不会写到 `target_cwd` 之外。

**参数键双方言 + `multi_edit`**：`_apply_write`/`_apply_edit` 对 opencode 的 camelCase（`filePath`/`oldString`/`newString`）与 Claude Code 原生 snake_case（`file_path`/`old_string`/`new_string`）都接受——cpx 方言录制的参数键是后者。`MultiEdit`（Claude Code 同文件多组替换，归一化为 `multi_edit`）由 `_apply_multi_edit` 按序逐条精确匹配应用，任一条不匹配 best-effort 跳过该条 + warning，其余条继续。每条 edit 按 Claude 语义读 `replace_all`：缺省/false 仅替换首处匹配，true 全替换——区别于 `_apply_edit` 恒全替换（后者对齐 opencode Edit 的 replaceAll 语义）。

`bash` 三类分类（`_classify_bash_command`，`file_state_rebuilder.py:508-535`）：

| 类别 | 示例 | 重放策略 |
|---|---|---|
| `git`（非 clone/push/pull/fetch） | `git init`/`add`/`commit`/`checkout <branch>` | **始终重放**（项目 `.git` 历史重建硬需求） |
| `file_op` | `mkdir`/`cp`/`rm`/`mv`/`touch`/`chmod`/`sed -i`/`cat >`/`tee` | `git_and_file_ops` 模式重放 |
| `build_test_network` | `./build.sh`/`make`/`pytest`/`git clone`/`curl` | `git_and_file_ops` 模式跳过 / `all` 模式 best-effort |

**网络类 git（clone/push/pull/fetch）优先判别**（`_GIT_NETWORK_RE`）——归入 `build_test_network` 而非 `git`，因为它们不可重放（依赖网络/外部仓）。**无论哪种模式，git 命令始终重放**——项目 `.git` 历史重建是硬需求。

**进程组终止的有界性**（`_kill_process_group` + `_drain_after_kill`）：重放命令后台派生的循环孙进程（如 `for i in $(seq…); do …; sleep 30; done &`）会持有 stdout/stderr 管道，主 shell 退出后 `communicate(timeout)` 仍要等到管道 EOF 才返回。超时杀组必须按**启动时已知的 pgid**（`process_group=0` ⇒ pgid == `proc.pid`）发 `os.killpg`——主进程此时常已退出成 zombie，macOS 对 zombie 调 `os.getpgid` 抛 ESRCH，被 best-effort suppress 吞掉后 killpg 根本不执行；杀组后的排空 `communicate()` 也要有界（`_POST_KILL_DRAIN_SECONDS`），超时则关闭管道断开 read 端 + 有界 `wait()` 收割——脱离进程组的孙进程（setsid/nohup 双 fork）持有管道时，无界等待会把整条重放永久吊死在单条命令上。

git commit hash 保真（`file_state_rebuilder.py:255-290`）：git commit 的 hash 由五元组决定（`tree + parent + author(name/email/timestamp) + committer(name/email/timestamp) + message`）。

- **tree**：由 `write`/`edit` 逐字节重放产出 → tree hash 一致 ✅
- **parent**：首条 hash 一致则链路一致 ✅
- **message**：从 `git commit -m "..."` 命令文本提取 ✅
- **timestamp**：`ToolCall.startedAt` 设 `GIT_AUTHOR_DATE`/`GIT_COMMITTER_DATE` ✅
- **author name/email**：从 `git commit` 的 `resultJson` 解析 `Author: Name <email>` 回填 ✅

五元组全对齐 → commit hash 逐位一致。**但**若 cannbot 把 `git commit` 的 resultJson 包装过（形如 `task_id: ses_xxx\n<task_result>...`），不含原生 git 输出——hash 保真度会降级（hash 不一致，但逻辑历史在），符合设计 §7.2 的降级路径。

`_snapshot_at_boundary`（`file_state_rebuilder.py:318-349`）每遇**主 agent** `task` tool call（`entry.role == "main"`，孙 agent 的嵌套派发条目跳过——理由同 §2.1：孙的派发 part 在子会话，主 session 无重放截断点，打出的检查点不可重放且污染 deriver 边界配对）：mirror → git add → git commit（结构化 trailer，与 `SnapshotEngine._build_commit_message` 同构）→ rev-parse HEAD。commit message 带结构化 trailer（`file_state_rebuilder.py:425-445`），与实时 `SnapshotEngine` 同构——`git log --grep "checkpoint: cp_rc_xxx"` 能反查。末尾 `_snapshot_session_complete` 追加 `trigger=session_complete` 终态检查点。

#### 4.8.4 `checkpoint_deriver.py` — 检查点推导

`CheckpointDeriver.derive`（`checkpoint_deriver.py:49-146`）输入：`timeline` / `file_states`（重放产出的 `CheckpointFileState` 列表，含 git_ref）/ `task_part_ids`（目标 Driver 返回的 `{子会话 ID → 主会话派发片段 ID}`）/ `session_id` / `native_session_id` / `bridges`。

按 `file_states` 里 `trigger=subagent_start` 的 `checkpoint_index` 顺序遍历，每条构造一个 `Checkpoint` 行；末尾追加 `trigger=session_complete` 终态检查点。**关键回退**（`checkpoint_deriver.py:90-98`）：若 timeline 主 task 边界数 ≠ file_states 的 subagent_start 数（重放与转写偶尔对不齐），**以 file_states 为准**（重放才是真相）+ warning——避免 git_ref 错配。

字段取值见 `checkpoint_deriver.py:148-171`。`checkpoint_id` 用 `cp_rc_` 前缀（rc=reconstructed），与实时的 `cp_<sid>_<n>` 命名空间隔离——便于 Dashboard 标识「这是重建出的检查点」+ 溯源 `birth_traceback.reconstructed_from`。`main_part_id` 预填（`task_part_ids[subagent_sdk_id]`）——免得重放时再 `find_main_part_id_for_subagent` 查一次。

#### 4.8.5 `orchestrator.py` — 编排 + 注册

`ReconstructOrchestrator.import_session` 对同一目标目录互斥执行。原生写库和文件重建都移到工作线程。检查点先以临时会话 ID 推导，待 `PluginServices.create_session` 返回后，使用 `dataclasses.replace` 回填真实 ID。

注册时保留驱动返回的 `env_overrides`，将 `driver_id="opencode"`、`native_session_id` 和 `birth_traceback` 写入会话记录并持久化。`PluginServices.events_db_path(session.id)` 返回守护进程的事件库，插件在该库保存检查点。原生会话库和快照仓位于 `<target_cwd>/.workflow-controller/`，项目 Git 仓库位于 `<target_cwd>/.git/`。

**`_synthesize_historical_events`**：重建 session 无实时 driver 事件流，但 front-end「概览」tab 从 events 表的 subagent/step_finish 事件派生数据。**以 InteractionBridge 为驱动源**（bridge 是派发关系的完备真相，覆盖主/子/孙全层级）：每条含 `subagentSessionId` 的 bridge → 一对 SUBAGENT 事件（start/stop），时间戳用 bridge 的 `dispatchTimestamp`/`responseTimestamp`（比派发 ToolCall 的 `startedAt`/`completedAt` 可靠——cpx db 的 ToolCall 完成时刻会被钉到 query 结束或塌缩成毫秒级），token 用 `subagentTokens`，类型/名称用 `subagentType`/`subagentName`（`agent_name` 进事件 data，前端拓扑 label 优先用它）；start 事件另携带 `parent_agent_id`（派发者 agent id，主 agent 派发为空串）供前端拓扑边层级化，父级真相取 timeline 派发条目的 `subagent_session_id`——其语义随 role 而异（子 agent 的 task 条目携带所属会话 id = 派发者；主 agent 的 task 条目携带被派发子会话 id，是检查点链路语义，不可当父级），bridge-only 场景（派发 ToolCall 行缺失）回退 `dispatchTurnId → Turn.subagentSessionId` 索引，两级均无时回退空串（挂到 main）——**不可用 `bridge.dispatchExecutionId` 判父级**（cpx 录制形态下恒指根 execution，孙 agent 的 bridge 也指向 main 的 execution）；timeline 里能定位到的派发 ToolCall 提供后备时间戳，start 的完整回退链为 `dispatchTimestamp → startedAt → completedAt → 子 agent 首条 timeline entry 的 ts`（子 turn `createdAt`——旧 db 的派发 ToolCall 两列时间戳可能均为 NULL，缺这级回退会让子代理节点整条从拓扑消失）。stop 的回退：bridge `status=completed` 或无 bridge（纯 timeline 驱动）时回退 `completedAt`、再退 start_ms（重建 session 是已跑完态，stop 缺失会让节点一直显示 running）；仅 bridge 声明未返回（`status=dispatched` 且无 `responseTimestamp`）→ 只发 start，节点由前端按 session 终态归档为 stopped。bridge 表整体缺失时回退纯 timeline 驱动（主 agent 每个 `task` tool call → 一对事件）。末尾一个 `STEP_FINISH` 事件，`num_turns` = 主 agent turn 数，`usage` 留 0。Phase 1.7 前合成的是 RESULT 事件；Phase 1.7 后改合成 `STEP_FINISH`，与 driver 产出对齐。

> **拓扑层级（孙 agent 边层级化）**：嵌套派发（子 agent 派孙 agent）时，孙 agent 的 start 事件携带 `parent_agent_id`（见上），前端 `useTopology` 以它决定 dispatch 边的 `fromId`（字段缺失或父节点未注册时回退 `main`，兼容实时 driver 旧事件），`AgentTopologyGraph` 按 dispatch 边构建层级树：深度分行、tidy-tree 叶子槽位定位（父节点居中于子节点之上），孙 agent 渲染为其派发者的直接子节点，dispatch 边自真实父节点底部引出。OpenCode Driver 轮询后代会话并报告父级。Claude CLI 与 SDK 通过 `ClaudeSubagentLineage` 关联派发。缺失父级信息时前端回退到主 Agent。

---

## 5. 重建产物与实时 traceback 的同构性（核心承诺）

重建过程准备以下产物。重建会话与实时 OpenCode 会话使用同一套检查点查询、文件预览和分支重放接口。

| 产物 | 路径 | 与实时同构的体现 |
|---|---|---|
| 快照仓 | `<target_cwd>/.workflow-controller/snapshots/.git` | `working/` 镜像 + 每 task 边界一 commit + 结构化 trailer message；`.git` 被 `DEFAULT_IGNORE_PATTERNS` 排除 |
| opencode.db | `<target_cwd>/.workflow-controller/opencode/opencode.db` | session/message/part 行 + 占位 project；task part 的 `state.output` 含子 session id（§3.4） |
| checkpoints 表 | 守护进程库（`PluginServices.events_db_path`） | `cp_rc_` 前缀 + git_ref + main_part_id 预填 + parent_checkpoint_id 链 |
| 项目 `.git` | `<target_cwd>/.git` | session 内 git 命令重放重建（含 hash 保真） |

重放重建会话时，插件按检查点恢复文件并把 `main_part_id`、原生 ID 和来源环境交给 `PluginServices.fork_history`。OpenCode Driver 从重建库读取会话，将检查点之前的消息写入新分支。再次从该分支重放时，来源是该分支自己的会话库。

---

## 6. 关键设计决策小结（供改进者参考）

| 决策 | 理由 | 出处 |
|---|---|---|
| `on_subagent_start` 是 `await` 而非 fire-and-forget | 文件态须冻结在 subagent 真正动手写之前；管道背压暂停 worker | `plugin.py` |
| 检查点表物理在 events.db、逻辑归插件 | `event_rowid` 双向可查、备份/迁移一致；核心 EventStore 不含 checkpoint 概念 | `checkpoint_store.py:73-91` |
| 快照仓是独立 git repo，不是项目 `.git` | 不污染项目 git 历史；`--allow-empty` 让无变更也产生独立 commit 便于 `git log --grep` 反查 | `snapshot_engine.py:284-395` |
| rsync 用 `--checksum` 而非 size+mtime | 避免同秒同尺寸不同内容漏掉（subagent 改一个数字常见） | `snapshot_engine.py:243-281` |
| 30s 硬超时而非 2s | opencode poller 冷缓存时阻塞事件循环 1-2s，2s 在并发 subagent 场景会被吃光 | `snapshot_engine.py:49-58` |
| restore 用 `git archive \| tar -x` 而非 `git checkout` | 不污染快照仓工作树；直接抽整树到任意 dest_dir | `snapshot_engine.py:497-543` |
| OpenCode 按消息定位派发边界 | 保留上一个完整步骤，避免孤立的派发说明 | `driver/opencode/replay.py` |
| 首轮 prompt 是通用「请继续你之前的工作」 | 透明重放：不注入重放语义，主 agent 自然续跑 | `traceback_runner.py` |
| 分支会话 `parent_id=NULL` | 让 OpenCode 将分支作为顶层会话处理 | `driver/opencode/replay.py` |
| fork_cwd = `fork_root/cwd/` 而非 `fork_root/` | 防 worker `ls ..` 看到 host tempdir 下兄弟 fork 目录 | `traceback_runner.py` |
| `resolve(fork_root)` | macOS `/var→/private/var` symlink 展开，匹配 opencode 的 resolved project worktree，避免工具调用悬死 | `traceback_runner.py` |
| 分支目录的运行时配置 | 让各运行时使用独立的原生会话 | `driver/claude/replay.py`、`driver/opencode/replay.py` |
| OpenCode 复制结构及全局小表 | 保留迁移记录，排除无关会话 | `driver/opencode/replay.py` |
| 改写历史中的工作区路径 | 工具参数和消息正文指向目标工作区 | `driver/transcript/paths.py` |
| 快照忽略 `.workflow-controller` | 防止上一层会话库与快照仓混入新分支 | `snapshot_engine.py` |
| `_init_git_sandbox` 复制 origin `.git` 后 `git remote rm` | 让 worker 继承完整 git 历史（log/diff 可用），但不带 remote（防 fetch 误连外部） | `traceback_runner.py` |
| `_reap_orphan_fork_roots` 启动期按 TTL 扫 tempdir | 清理进程崩溃/重启后 in-memory `_fork_roots` map 丢失的 fork_root 残留 | `plugin.py` |
| 双形式 `store` / `store_sync` | async 钩子内 + 同步 web/删除路径都要用同一张表 | `checkpoint_store.py:124-175` |
| `_active_plugin` per-request 解析 | 插件 runtime reload 后 API 端点仍落到活跃实例 | `web_api.py:22-35` |
| 重放 = 逐字节回放 `argsJson`，非 LLM 重生成 | `write`/`edit` 内容与原始逐位一致——保真的根基 | `file_state_rebuilder.py:182-221` |
| 跨主/子统一按 `startedAt` 排序重放 | 文件态变更几乎全在子 agent 内，只重放主 agent 会丢文件 | `db_reader.py:248-317` |
| 两个 git 仓严格分离 | 项目 `.git`（真实历史）与快照仓（检查点快照）互不干扰；快照不捕获 `.git` | `file_state_rebuilder.py:7-15` |
| git 命令始终重放（不受 `bash_replay_mode` 影响） | 项目 `.git` 历史重建是硬需求 | `file_state_rebuilder.py:223-253` |
| `cp_rc_` 前缀命名空间隔离 | 与实时 `cp_<sid>_<n>` 区分，便于 Dashboard 标识 + 溯源 | `checkpoint_deriver.py:108-110` |
| `main_part_id` 预填 | 免得重放时再 `find_main_part_id_for_subagent` 查，加速冷启动 | `checkpoint_deriver.py:117` |
| 写入占位项目 | 保证会话的 `project_id` 指向实际存在的项目 | `driver/opencode/writer.py` |
| 检查点写入守护进程库 | 保证列表和回放使用相同的检查点存储 | `PluginServices.events_db_path` |
| 保留写入器返回的环境 | 重建会话续跑时找到对应的原生历史 | `SessionWriteResult.env_overrides` |
| 临时 session_id 占位 + `dataclasses.replace` 回填 | 避免「先 pool.create 再 derive」的循环依赖 | `session_reconstructor/orchestrator.py` |
| timeline 边界数 ≠ file_states 数时以 file_states 为准 | 重放才是真相，避免 git_ref 错配 | `checkpoint_deriver.py:90-98` |
| `SnapshotEngine.restore` 空检查点回退 | 首个检查点常为空（subagent 前 no write），实时/重建共享 fix | `snapshot_engine.py:510-516` |
| 重建保留检查点和原生会话关联 | 重建会话也能使用 `TracebackRunner`、`web_api` 和 `CheckpointStore` | `session_reconstructor/__init__.py` |

---

## 7. 配置项参考

`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/config.yaml`：

```yaml
name: agent_traceback
version: 0.1.0
enabled: false                 # 设为 true 才会触发 on_subagent_start 快照
snapshot_dir: .workflow-controller/snapshots # 相对 project_dir
ignore: []                     # 留空则用 DEFAULT_IGNORE_PATTERNS
snapshot_timeout_seconds: 30.0  # 单次快照硬超时（须远大于 git 本身耗时）
# 检查点不自动清理：每个 session 的检查点持续累积，释放磁盘由用户删除 session（级联清快照仓）。

# ── 从 cannbot session db 文件重建会话 ──
reconstruct:
  enabled: true
  bash_timeout_seconds: 30      # 重放 bash 单命令超时
  bash_replay_mode: all         # all | git_and_file_ops
  git_hash_fidelity: true       # 回填 GIT_AUTHOR_DATE/author 保 hash
  max_replay_tool_calls: 5000   # 重放上限（防巨型 db 卡死）
  source_opencode_db: ""        # 留空时由 OpenCode Driver 定位模板库
```

`bash_replay_mode` 两种模式：

- `all`（默认，当前阶段推荐）：全量重放——不跳过任何 bash/cd/其它命令（含 build/test/网络/python3 脚本包裹），失败/超时只记日志不中断。**git 命令无论何种模式始终重放**（`git clone/push/pull/fetch` 除外，属网络类）。
- `git_and_file_ops`：git + 文件操作类执行，build/test/网络跳过。

若默认路径没有可用库，可将 `reconstruct.source_opencode_db` 设置为可信的兼容 OpenCode 模板库。写入器需要可写入 `session`、`message` 和 `part` 的表结构。该配置只选择只读模板，目标库由 Driver 在重建工作区内创建。

---

## 8. 测试套件

在仓库根目录运行插件测试和驱动侧的历史读取、回放测试。

```bash
uv run pytest -q packages/plugins/agent-traceback/tests/ packages/kernel/kernel_tests/transcript/
```

`test_l2_transcriber.py` 与 `test_reconstruct_orchestrator.py` 覆盖归档转换、模板验证、目标隔离和注册。`test_traceback_runner.py` 覆盖运行时匹配、失败清理及续跑。需要外部样例库的用例在缺少样例时跳过。

---

## 9. 常见改进点与已知风险

改进前请先读 风险与改进清单（原链接目标未入库）。下面是几个高频改动方向的提示：

### 9.1 bash 命令分类的盲区

`_classify_bash_command`（`file_state_rebuilder.py:508-535`）的设计假设是「**命令首 token 足以判断命令性质**」——这对裸 git 命令（`git add`）、简单文件操作（`mkdir`/`cp`）成立，但失败于：

1. **脚本包裹**：`python3 script.py` 把真实操作（git/文件产出）藏在脚本内部，首 token `python3` 掩断了判断。例如 `python3 git-checkpoint.py`（内部执行 `git checkout -b`/`git add`/`git commit`/`git tag`）会被跳过 → 项目 `.git` 缺所有 checkpoint commit + tag。
2. **`cd` 前缀遮蔽**：`cd X && <cmd>` 是 shell 惯用法，但首 token `cd` 不在任何分类集合 → 整条命令跳过，即使 `&&` 后是 `git add .` 或 `mkdir build/`。
3. **分类粒度不足**：`build_test_network` 是个大杂烩——把 `python3`/`make`/`pytest`/`curl`/`bash`/`cd` 统一全扫进去，但 `python3 git-checkpoint.py`（产出 git 历史）与 `python3 -m pytest`（产出测试结果）性质完全不同。

改进方向（详见深逻辑解析 §12）：

- **方案 A（推荐短期）**：在 `config.yaml` 的 `reconstruct` 段加 `script_overrides`（正则 `pattern` + `classify_as`），分类器在首 token 匹配前先按 override 列表匹配。
- **方案 B（中短期）**：`cd` 剥离 + 复合命令按 `&&`/`;`/`|` 切分逐段分类。
- **方案 C（中期补充）**：重建后做「缺口检测」——把 db 里所有 `read`/`edit` tool call 引用过的文件路径与重建目录实际文件对比，缺失的标记 `partial` + 日志列出。
- **方案 D（长期根治）**：对每条 `build_test_network` 类 bash 命令做重放前后目录差分，新增/修改的文件即该命令的「产出」。

### 9.2 连接管理与并发

- `checkpoint_store._connect`（`checkpoint_store.py:78-91`）每次操作开短连接、`PRAGMA busy_timeout=5000`、`journal_mode=WAL` 持久在 db header 故无需每次重设。busy_timeout 让插件写 checkpoints 时若与 EventStore 写 events 抢锁，会等最多 5 秒而不是立刻 `database is locked`。
- 改进风险：若把连接改成长连接复用，需注意 sqlite 连接不能跨线程/协程共享，且 WAL 模式下长写事务会阻塞 reader。

### 9.3 OpenCode 模板表兼容性

`driver/opencode/replay.py` 的 `_FORK_DB_COPY_DATA_TABLES` 只允许复制指定全局表的数据。新表默认只复制结构。驱动遇到不认识的表会记录警告，升级 OpenCode 时应核实迁移元数据和目标会话所需列是否发生变化。

### 9.4 30s 超时与孤儿 mirror 线程

`_sync_mirror` 经 `loop.run_in_executor` 把 rsync/Python 镜像丢到线程池——`asyncio.wait_for` 超时后**无法中断已运行的线程**（线程不可强制取消），rsync/`os.walk` 仍会跑完，只是结果被丢弃。30s 已留足余量，但极端场景（巨型 repo + 慢磁盘）仍可能残留孤儿线程。改进方向：把镜像改用 `asyncio.create_subprocess_exec`（kill 子进程能真正中断）或加全局 rate limit。

### 9.5 `created_at` 时区

`checkpoint_store` 的 `created_at` 用 `datetime.now().isoformat()`（`plugin.py:279`，naive 本地时区），而 `checkpoint_deriver` 用 `datetime.now(UTC).isoformat()`（`checkpoint_deriver.py:167`，UTC aware）。`list` 的 `ORDER BY created_at`（`checkpoint_store.py:172`）在跨时区混合时会错位。改进：统一用 UTC aware。

### 9.6 `permission` 覆盖与 project_id

`driver/opencode/replay.py` 中的 `_write_permission_config` 尝试将分支项目配置里的 `permission` 设为 `{"external_directory": "allow"}`。这会替换该分支原有的权限子项，避免原项目 worktree 与分支路径不同造成交互式确认。该设置允许访问外部目录，独立工作目录本身不提供系统级文件访问隔离。

### 9.7 路径重写的子串假阳性

`driver/transcript/paths.py` 的 `rewrite_content_string` 以 `(?![a-zA-Z0-9_.-])` 检查路径后一个字符，避免把 `/foo/bar-baz` 误认为 `/foo/bar` 下的文件。含非 ASCII 文件名时仍需核实边界。

---

## 10. 进一步阅读

- 深逻辑解析：实时检查点重放（原链接目标未入库）：本文的深度展开版，含端到端时序图与每条调用链的源码索引
- 深逻辑解析：从 db 文件重建会话（原链接目标未入库）：重建链路的深度展开版，含脚本包裹命令盲区（§12）与全量重放替代路径（§12.8）
- 检查点设计（原链接目标未入库）：需求与设计原理
- 重放隔离修复日志（原链接目标未入库）：fork 隔离演进历史
- 重放完整性分析（原链接目标未入库）：截断/路径/权限的完整论证
- 风险与改进清单（原链接目标未入库）：R1–R8 待审风险 + I1–I19 新增问题 + F1–F8 重构建议（含状态跟踪表，**改代码前必读**）
- 从 db 重建设计（原链接目标未入库）：重建功能的设计与推进计划
- 从 db 重建开发日志（原链接目标未入库）：实现过程中的踩坑记录

代码主入口：

- 钩子与引擎/存储缓存：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/plugin.py`
- 快照引擎：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/snapshot_engine.py`
- 重放编排：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/traceback_runner.py`
- 原生会话回放与归属判断：[接口](../../kernel/src/workflow_controller/driver/transcript/replay.py)、[Claude CLI](../../kernel/src/workflow_controller/driver/claude/replay.py)、[OpenCode](../../kernel/src/workflow_controller/driver/opencode/replay.py)
- 检查点表：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/checkpoint_store.py`
- 重建编排：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/session_reconstructor/orchestrator.py`
- db 读取与时间线：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/session_reconstructor/db_reader.py`
- 归档转换与落库：[归档转换](src/workflow_controller/plugins/agent_traceback/session_reconstructor/l2_transcriber.py)、[历史输入](../../kernel/src/workflow_controller/plugin/session_history.py)、[OpenCode 写入](../../kernel/src/workflow_controller/driver/opencode/writer.py)
- 文件态重建：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/session_reconstructor/file_state_rebuilder.py`
- 检查点推导：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/session_reconstructor/checkpoint_deriver.py`
- Web API：`packages/plugins/agent-traceback/src/workflow_controller/plugins/agent_traceback/web_api.py`
