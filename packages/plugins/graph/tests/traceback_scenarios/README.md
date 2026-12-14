# Traceback 回滚场景测试

这组测试用同一张 DAG 构造不同的回滚现场。读懂它们，只需要分清三件事：

1. **节点为什么启动**：由 DAG 依赖决定。
2. **节点什么时候合入**：由测试放行顺序决定。
3. **节点建区时看到了什么**：由建区时的集成线头决定，建区后不再变化。

本文完整展开两个最能说明规则的场景，其余场景只列增量差异；测试本身不因文档精简而删减。完整语义以[技术规格](../../../../../docs/specs/traceback-workspace-rollback.md)第 9 节为准。

## 统一示例：DAG、合入顺序与建区基线

世界定义在 [`worlds/unified-world.yaml`](worlds/unified-world.yaml)。除 `late` 外，每个节点都会写一个以自己命名的小写文件，例如 A 写 `a.txt`。

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> late["late<br/>控制 G 的启动"]
    U --> G
    late --> G
    classDef control fill:#eceff1,stroke:#546e7a,stroke-dasharray:5 3
    class late control
```

`late` 不写文件，只负责推迟 G 的启动。这样 G 虽然与 A 没有 DAG 依赖，却会在 A 合入后建区，从而提供“DAG 无关但基线相关”的对照。

这里的“闸门”只是测试工具：节点写完产物后暂停，等待测试放行；停在闸门的节点尚未通过验收，也没有合入集成线。

### 合入时间轴

节点 X 的集成提交记作 `I_X`。完整时间轴按 `U → A → F → B → C → D` 的顺序放行节点；到阶段 A 时同时放行 A 和 `late`，让 C、G 都开始建区。

| 阶段 | 本阶段操作 | 已合入，按顺序排列 | 停在闸门 |
|---|---|---|---|
| U | 等 U 合入 | U | A、B、F、`late` |
| A | 放行 A、`late` | U、A | B、F、C、G |
| F | 放行 F | U、A、F | B、C、G |
| B | 放行 B | U、A、F、B | C、D、G |
| C | 放行 C | U、A、F、B、C | D、G |
| D | 放行 D | U、A、F、B、C、D | E、G |

阶段 D 的集成线为：

```text
baseline → I_U → I_A → I_F → I_B → I_C → I_D
```

`late` 没有文件变更，属于空集成，不在集成线上留下提交。

### 建区基线

节点建区时以当时的集成线头为基线。之后即使其他节点继续合入，这个工作区的基线也不变。

| 节点 | 建区时机 | 建区基线 | 建区时能看到的其他节点产物 |
|---|---|---|---|
| A、B、F | U 合入后 | `I_U` | `u.txt` |
| C、G | A 和 `late` 放行后 | `I_A` | `u.txt`、`a.txt` |
| D | B 合入后 | `I_B` | `u.txt`、`a.txt`、`f.txt`、`b.txt` |
| E | D 合入后 | `I_D` | `u.txt`、`a.txt`、`f.txt`、`b.txt`、`c.txt`、`d.txt` |

两个最容易混淆、也最值得记住的对照是：

- **F 比 A 晚合入，却比 A 早建区**：F 的基线仍是 `I_U`，工作区从未包含 A 的成果。
- **G 不依赖 A，却在 A 合入后建区**：G 的基线是 `I_A`，工作区包含 A 的成果。

因此，**合入顺序不等于建区基线，DAG 依赖也不等于建区基线。**

## 回滚规则与回执字段

| 回滚类型 | 集成线 | 重置范围 |
|---|---|---|
| 未合入目标 | 不动 | 目标及其 DAG 后代，包括尚未启动的后代；新一轮从当前集成头重建 |
| 已合入目标 | 撤下目标集成提交，再重放保留者 | 回滚目标，以及建区基线的祖先链包含目标集成提交的现有写者，不论它在 DAG 上与目标是否相关 |
| 混合请求 | 先回退集成线，再处理未合入目标 | 两种规则的结果取并集；已经被集成线回退覆盖的目标不重复废弃 |

阅读回执时，本文主要使用三个字段：

- `reset`：实际进入新代的节点集。
- `preserved`：已合入但不重跑的写者；其成果按原合入顺序重放到回退后的集成线上。
- `merged_from`：请求目标被其他目标或集成线回退吸收的原因，只改变记录，不改变执行语义。

除验收失败场景外，本文的手动回滚用例都按“构造现场 → 暂停 → 请求回滚 → 检查结果 → resume → 跑完”执行。暂停会结束运行中的进程；resume 后这些节点会从头运行，这是暂停本身的行为，不代表它们都被回滚重置。

## 代表场景一：未合入的 A、B 一起回滚

用例：`test_unmerged_pair_reruns_descendants_without_touching_the_line`

现场从阶段 U 开始，再单独放行 F。此时 A、B 仍停在闸门，F 已合入。请求：

```text
rollback_nodes([A, B])
```

| 检查项 | 结果 |
|---|---|
| `reset` | `[A, B, C, D, E]` |
| 集成线 | 保持 `baseline → U → F`，提交哈希也不变 |
| 根代次 | 不变 |

这个例子说明未合入回滚只看 DAG 后代闭包：

- C、D、E 虽然尚未启动，仍是 A、B 的后代，所以进入 `reset`。
- G 与 A、B 没有 DAG 依赖，而且尚未建区，因此不在其中。
- resume 后 A、B 从**当前**集成头重新建区，所以能看到回滚前刚合入的 `f.txt`。

## 代表场景二：只回滚已合入的 A

用例：`test_rolling_back_only_a_keeps_b_but_still_reruns_its_child_d`

现场走到阶段 D，请求：

```text
rollback_node(A)
```

A 已合入，因此重置范围不按 DAG 后代计算，而是检查每个写者的建区基线是否包含 `I_A`：

| 节点 | 与 A 的 DAG 关系 | 建区基线 | 回滚结果 |
|---|---|---|---|
| A | 回滚目标 | `I_U` | 重置 |
| B | 无直接依赖 | `I_U`，不含 `I_A` | 保留并重放 |
| F | 无直接依赖 | `I_U`，不含 `I_A` | 保留并重放 |
| C | A 的直接后代 | `I_A` | 重置 |
| D | B 的后代，不是 A 的后代 | `I_B`，祖先链含 `I_A` | 重置 |
| E | A 的间接后代 | `I_D`，祖先链含 `I_A` | 重置 |
| G | 与 A 无依赖 | `I_A` | 重置 |

最终：

```text
reset     = [A, C, D, E, G]
preserved = [B, F]
集成线    = baseline → U → A → F → B → C → D
          ↓ 回退到 I_U，再按原顺序重放 F、B
          baseline → U → F → B
```

根代次加一。F、B 重放后会产生新的集成提交，但它们自己的作用域记录和节点代次不变。

这个例子同时解释了两个反直觉结果：

- **B 保留，B 的下游 D 却仍要重跑**：D 建区时看到的 `I_B` 已包含 A 的成果，不能假设它没有消费过 A。
- **F 在 A 之后合入却能保留，G 与 A 无依赖却要重跑**：判断依据是建区基线，不是合入先后或 DAG 距离。

## 其他场景：只看相对增量

- **A、B 都已合入** — `test_passed_pair_resets_by_build_lineage_not_by_dag`。与代表场景二使用同一现场，但把 B 也列为回滚目标。结果变为 `reset == [A, B, C, D, E, G]`、`preserved == [F]`，集成线回退后只重放 F。

- **混合请求 `[A, G]`，G 被集成线回退吸收** — `test_late_building_inflight_target_is_absorbed_by_the_retraction`。现场走到阶段 B，G 虽未合入，但基线包含 `I_A`；回滚 A 时其工作区已被连带废弃，所以 `merged_from == {G: "集成线回退"}`，`reset == [A, C, D, G]`。E 尚未建区，又不是未合入请求目标的 DAG 后代，因此不进入 `reset`。

- **混合请求 `[A, B]`，B 需要单独废弃** — `test_early_building_inflight_target_is_abandoned_in_the_chain`。现场走到阶段 F，B 虽未合入，但基线是不含 `I_A` 的 `I_U`，集成线回退不会影响它；因为 B 本身是请求目标，链会单独废弃 B，并连同 D、E 一起重置。最终 `reset == [A, B, C, D, E, G]`，`preserved == [F]`。

- **只请求 A，未合入的 B 不进入新代** — `test_inflight_sibling_left_out_of_the_request_keeps_its_generation`。现场同上但不请求 B，结果为 `reset == [A, C, G]`。B 的基线不含 `I_A`，作用域记录不变，节点全程保持第 0 代；resume 后 B 仍会换进程、换工作区从头运行，这是暂停再恢复的行为，不是 B 被回滚。

- **未合入的后代目标归并到祖先** — `test_unmerged_descendant_target_merges_into_its_ancestor`。这个场景使用 [`worlds/unmerged-descendant.yaml`](worlds/unmerged-descendant.yaml)，让 mid 验收失败后 leaf 仍能通过 `run_on_failure` 启动。`rollback_nodes([mid, leaf])` 等价于只回滚 mid：`targets == [mid]`、`merged_from == {leaf: mid}`、`reset == [leaf, mid]`，集成线与根代次不变。

## 特殊入口：验收失败自动回滚

用例：`test_acceptance_failure_rollback_reruns_upstream_without_retracting_files`

这个场景给 C 配置失败验收，并设置 `on_exhaust: rollback`、`rollback_to: A`。现场走到阶段 F 后放行 C，触发自动回滚。

它与手动回滚已合入目标的关键区别是：**使用未合入目标的编排语义，不撤回 A 已合入的成果。**

- A、C、E 进入第 1 代，A 立即重跑。
- 集成线不变，根检出仍有 `a.txt`，根代次不变。
- 不经过 `rollback_node` / `rollback_nodes` 操作通道，因此没有操作记录；测试通过 `node_rollback` 事件检查回滚。
- 撤掉 C 的故障标记后，A 重跑产生相同内容，属于空集成，集成线仍不变。
