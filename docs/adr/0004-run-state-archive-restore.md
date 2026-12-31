---
type: adr
title: "ADR-0004：运行状态归档采用一种精确格式与复合版本门，导入即新运行、恢复为暂停态"
status: Proposed
owner: "chenyangwang"
created: 2026-12-30
related_specs:
  - docs/specs/run-state-archive-restore.md
---

# ADR-0004：运行状态归档采用一种精确格式与复合版本门，导入即新运行、恢复为暂停态

## 状态

Proposed（2026-12-30）。依据 B0 spike 的实验结论（`packages/plugins/graph/tests/test_state_restore_spike.py`）提出；实现已随 B4 合入（B1～B4：恢复服务 `RunCoordinator.restore_run`、`POST /api/v1/runs/restore` 与 `workflow-controller restore` 子命令，见 `docs/specs/run-state-archive-restore.md` §10），待评审转 Accepted。

## 背景

controller 一次 run 的状态分散在五处（记录库 8 张表、run 根冻结程序、工作区私有仓与树目录、根检出、程序与 agents 所在的原始目录），不在一个目录，也不归同一个写者。今天的运行包只带成员投影，`run_driver_state`、`scopes`、`scope_checkpoints`、git 引用都无法从投影重建，所以暂停的 run 换机器就续不了。

## 决策

### D1 一种精确格式加复合版本门，不做迁移与重建

- **Context**：状态格式由 kernel 记录库版本、graph 驱动快照版本、工作区目录布局三者共同决定；只看 kernel 版本会把驱动或工作区格式的不匹配当成"精确"。
- **Decision**：状态只以一个 `state.tar.gz` 存在（清单 + 记录切片 + 程序与定义树 + 私有仓 bundle），`format_version = kernel-N/graph-N/ws-N`，恢复只认相等；不匹配 422、零写入，不迁移、不重建。
- **Consequences**：A 与 B 必须跑同一版 axcor，这是阶段 1 的前提也是真实用法；格式演进靠升 `WORKSPACE_FORMAT_VERSION` 显式拒绝旧包。归档是一个文件，外围读者（insight、CrowdMemory）零改动即安全。

### D2 导入即新运行

- **Context**：`run_id` 在 controller 内终生不变；`run_sessions.session_id` 全局唯一；`scopes` 的根标识带 run 信息，`scope_checkpoints` 的检查点标识不带。
- **Decision**：恢复铸新 `run_id`，原 id 落 `labels.parent_run_id`，`origin: restored`；路径字段按实测的八处与前缀映射改写；原机器上同路径有什么无关，程序、agents、工作区全部来自归档；成员会话 id 已存在于本库则 409。记录部分经 `RunStore.export_ledger_slice` / `import_ledger_slice`：导出一个读事务取齐 8 张表，导入 `BEGIN IMMEDIATE` 单事务带改键写回。
- **Consequences**：同一份归档可以恢复多次（每次一个新 run）——同实例与跨实例都成立，因为 B1 把 `scope_checkpoints` 的主键改成 `(root_scope_id, checkpoint_id)`（`user_version` 7，存量行按 `scopes` 表回填树根），检查点标识的值不变；有成员会话的归档往同实例导第二次按 409 拒绝（会话 id 不重铸）。不承诺去重。导入必须改写全部带 run 标识的列，漏一列树重建就失败（B0 实测漏 `scopes.scope_id` 根行的后果）。

### D3 恢复为暂停态，控制走既有原语

- **Context**：`pause` / `resume` / `stop` / `restart` / `steer`、`driver/op`（回滚、重载定义）与导出都在 HTTP 面；boot 恢复链是不变量"boot 恢复单路径"。
- **Decision**：恢复端点只产出暂停态的新 run：前四步只写文件与私有仓，记录库在第五步单事务写入，随后经 boot 恢复链的同一段实现（`_RecoveryService.recover_run`）重建驱动并登记运行时、不推进（运行时停在暂停轮，只应答控制与驱动操作）；`status.json` 三键重写为新值并随集成线提交。之后的续跑、回滚、换定义全部调既有原语。
- **Consequences**：零新增控制端点；B0 实测恢复后续跑完成、暂停态回滚 `[cp1-hold, gen-branches]` 再续跑，产物与原地回滚逐文件相同。删除 `status.json` 让 graph 重新发布会让根检出不干净、回滚被拒，故不采用。

### D4 不依赖 context-bay

- **Context**：归档仓读者按文件树识别会话与运行包；context-bay 只搬运行包目录，不解释内容。
- **Decision**：`state.tar.gz` 的格式归 axcor 所有，放在运行包目录下；context-bay 不打开它，也不复制任何 Schema。传输不经 context-bay 也成立：导出 zip → 解压 → `workflow-controller restore`（对运行中 daemon 恢复端点的薄 HTTP 客户端）。
- **Consequences**：axcor 改归档内容不需要 context-bay 改动；导出、恢复、续跑、回滚可以在完全没有 context-bay 的两台机器之间完成，跨仓接线只是多一种搬运方式。

## 被否决的方案

| 方案 | 否决理由 |
|---|---|
| 从运行包投影重建状态 | 成员列表、驱动快照、作用域、检查点、git 引用都不在投影里，无法重建 |
| 带迁移的版本门 | 迁移与重建路径的复杂度远高于"同一版 axcor"这一真实前提；版本不匹配时静默迁移比显式拒绝更危险 |
| 恢复后立即续跑 | 调用方需要先核对状态、放行或改设计；暂停态把决定权留给调用方，且复用既有 resume |

## 后果

- 正面：暂停的 run 可跨机精确恢复；恢复后的 run 与原地 run 行为一致（B0 对照实验）；控制面零新增端点。
- 代价：导出只能在暂停或终态进行；`repo.bundle` 的大小随项目基线增长（真实项目的绝对值待 X1 测）；`scope_checkpoints` 的主键改为按树根限定（B1 已修，`user_version` 7）。
