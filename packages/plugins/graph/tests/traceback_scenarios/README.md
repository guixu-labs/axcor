# traceback 回滚场景

世界是一张 DAG（`worlds/unified-world.yaml`）。每个写者节点写下以自己命名的小写文件（A 写 `a.txt`），然后停在闸门上，由测试放行，所以「每个节点建区时集成线走到哪」完全确定。

下面每张回滚图用三种颜色：**红 = 进新代重跑；绿 = 保留，不进新代；灰 = 不受波及**。

## 世界与时间轴

```mermaid
flowchart LR
    U["U<br/>u.txt"] --> A["A<br/>a.txt"] --> C["C<br/>c.txt"] --> E["E<br/>e.txt"]
    U --> B["B<br/>b.txt"] --> D["D<br/>d.txt"] --> E
    U --> F["F<br/>f.txt"]
    U --> G["G<br/>g.txt"]
```

放行顺序固定为 `U → A → F → B → C → D`，集成线随之长成 `baseline → U → A → F → B → C → D`。每个节点建区时的线头是它的**基线**，建区后不再变：停在闸门的节点，工作区里看得见此前已通过各节点的文件。下文把节点 X 的集成提交记作 `I_X`，把节点工作区里看得见的文件记作 `sees(X)`（省略 `.txt`）。

| 阶段 | 已通过 | 停在闸门 | 未起步 |
|---|---|---|---|
| `U` | U | A、B、F | C、D、E、G |
| `A` | U、A | B、F、C、G | D、E |
| `F` | U、A、F | B、C、G | D、E |
| `B` | U、A、F、B | C、D、G | E |
| `C` | U、A、F、B、C | D、G | E |
| `D` | U、A、F、B、C、D | E、G | |

`late` 是闸门道具：不改文件，只为把 G 的建区推迟到 A 通过之后，图里省略。

谁重跑由两条规则决定：**目标未合并**，集成线不动，重跑的是目标与它的 DAG 后代；**目标已合并**，集成线回退到最早的建区基线，基线里含目标集成提交的写者都重跑，其余保留、成果重放到回退后的线上。

除特别说明外，用例都走暂停路径：搭现场 → 暂停 → 请求回滚 → 断言 → resume → 跑完。暂停会结束运行中的进程，resume 后这些节点从头重跑。

## 回滚情形

### 1. 都未合并：线不动

`test_unmerged_pair_reruns_descendants_without_touching_the_line`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,B,C,D,E reset
    class U,F keep
    class G idle
```

- **现场**：阶段 `U`，再单独放行 F。U、F 已通过，A、B 停在闸门，C、D、E 未起步。
- **请求**：`rollback_nodes([A, B])`。
- **结果**：集成线与根检出一动不动，根代次不变；`reset == [A, B, C, D, E]`。resume 后 A、B 自当前线头重建，`sees(A) == [a, f, u]`。
- **看点**：未起步的 C、D、E 也在 reset 集里（DAG 后代闭包）；与 A、B 无依赖的 G 不在，留在第 0 代。

### 2. 都已合并：按建区基线决定谁重跑

`test_passed_pair_resets_by_build_lineage_not_by_dag`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    class A,B,C,D,E,G reset
    class U,F keep
```

- **现场**：阶段 `D`。
- **请求**：`rollback_nodes([A, B])`。
- **结果**：线从 `baseline → U → A → F → B → C → D` 回退成 `baseline → U → F`，根代次 +1；`reset == [A, B, C, D, E, G]`，`preserved == [F]`。F 被重放：提交换了，内容不变。
- **看点**：决定一个节点是否重跑的是建区时刻，不是依赖关系，也不是合入先后。F 比 A 晚合入却保留：它建区早，工作区里没有 A 的成果。G 与 A、B 毫无依赖却要重跑：它建区晚，工作区里有 `a.txt`。回退点是最早的建区基线 `I_U`，U 的成果原样留在线上。

### 3. 只回滚 A：B 保留，B 的孩子 D 照样重跑

`test_rolling_back_only_a_keeps_b_but_still_reruns_its_child_d`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    class A,C,D,E,G reset
    class U,B,F keep
```

同一现场（阶段 `D`），改发单目标 `rollback_node(A)`：线回退后再重放 F、B，成为 `baseline → U → F → B`；`reset == [A, C, D, E, G]`，`preserved == [B, F]`。

**看点**：D 的依赖里没有 A，但 D 建区时线头是 `I_B`，祖先链里有 `I_A`，无法证明它没消费过 A 的成果，照样重跑。换序只救基线谱系不含目标的写者，不沿 DAG 往下传。

### 4. 混合请求：建区晚的未合并目标被回退吸收

`test_late_building_inflight_target_is_absorbed_by_the_retraction`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,C,D,G reset
    class U,B,F keep
    class E idle
```

- **现场**：阶段 `B`。
- **请求**：`rollback_nodes([A, G])`。G 还停在闸门上、没有合并，但建区晚，基线含 `I_A`。
- **结果**：`merged_from == {G: "集成线回退"}`，`reset == [A, C, D, G]`，`preserved == [B, F]`。回退已经把 G 的工作区连带废弃，链内不再单独对它发废弃动作，请求等效于只回滚 A。
- **看点**：吸收的依据是建区基线，不是 DAG 关系，G 与 A 毫无依赖。C、D 不是请求目标，同样因为基线含 `I_A` 被连带失效；E 未起步、没有作用域，不在 reset 集里。

### 5. 混合请求：建区早的未合并目标由链内废弃

`test_early_building_inflight_target_is_abandoned_in_the_chain`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    class A,B,C,D,E,G reset
    class U,F keep
```

- **现场**：阶段 `F`。
- **请求**：`rollback_nodes([A, B])`。B 未合并，基线是 `I_U`，早于回退点，回退波及不到它。
- **结果**：回退只废弃 A、C、G（`nodes_rollback` 事件的 `invalidated`），B 由链内的废弃动作单独处理，与它们共用同一个新代；`reset == [A, B, C, D, E, G]`，`preserved == [F]`。
- **看点**：B 的物理工作区没被回退波及，但仍要废弃重建，新工作区检出自回退后的头。D、E 靠 B 进入 reset 集。

### 6. 没带进请求的运行中节点：一行没动

`test_inflight_sibling_left_out_of_the_request_keeps_its_generation`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,C,G reset
    class U,B,F keep
    class D,E idle
```

现场同情形 5，请求只带 A：`reset == [A, C, G]`。B 不在回退的波及范围里（基线是 `I_U`，不含 `I_A`）：作用域记录一行没动，全程留在第 0 代。

resume 后 B 换了新进程、新工作区从头重跑（`sees(B) == [b, f, u]`）。这是暂停自身的语义，不是回滚造成的。不暂停的运行路径见已知缺口 ③。

### 7. 验收失败回滚：不撤文件

`test_acceptance_failure_rollback_reruns_upstream_without_retracting_files`

```mermaid
flowchart LR
    U --> A --> C --> E
    U --> B --> D --> E
    U --> F
    U --> G
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    class A,C,E reset
    class U,B,D,F,G keep
```

世界加一处覆盖：C 的验收读控制目录里的故障标记，失败即回滚到 A（`on_exhaust: rollback`）。

- **触发**：阶段 `F`，放上 C 的故障标记后放行 C。
- **结果**：自动回滚按未合并语义处理：集成线不动，`a.txt` 仍在根检出里；A、C、E 进第 1 代，A 立即从头重跑。
- **不走 op 通道**：没有操作记录，由 `node_rollback` 事件取证。
- **之后**：撤掉故障、放行 A，A 重跑的产出与线上一致，属空集成，线不变。

### 8. 未合并的后代目标并入祖先

`test_unmerged_descendant_target_merges_into_its_ancestor`，独立世界 `worlds/unmerged-descendant.yaml`：

```mermaid
flowchart LR
    seed["seed<br/>已通过"] --> mid["mid<br/>验收失败"] --> leaf["leaf<br/>停在闸门"]
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    class mid,leaf reset
    class seed keep
```

统一世界里 C 要等 A 通过才能起步，凑不出「祖先与后代都未合并」的现场，所以单用一个世界：mid 验收默认失败，leaf 用 `run_on_failure` 在 mid 失败后起步。

- **请求**：`rollback_nodes([mid, leaf])`。
- **结果**：leaf 归并入 mid（`targets == [mid]`，`merged_from == {leaf: mid}`），`reset == [leaf, mid]`，根代次不变。
- **等价性**：与只请求 mid 的那次相比，执行记录完全一致（节点代次、根检出、集成线），差别只有 `merged_from`。

## 已知缺口（xfail）

不暂停直接请求回滚时暴露的问题。用例按期望行为写断言，现在失败的标 `xfail(strict=True, raises=AssertionError)`，修复后去掉标记即转绿。

| 缺口 | 现象 | 期望行为 | 用例 |
|---|---|---|---|
| ① 链不靠无关事件推进 | run 在跑、没有任何事件在流动时请求回滚，操作停在 `pending` | 受理后立即推进，5 秒内 `succeeded` 且 `rebuild == "ready"` | `test_running_rollback_chain_advances_without_unrelated_events` |
| ② 被替换的进程被停止 | 回滚后新一轮进程已在新工作区里跑，旧一轮的 bash 进程仍然活着 | 链完成后 `world.orphans() == {}` | `test_running_rollback_stops_the_processes_it_replaces` |
| ③ 运行中的写者不因没带进请求而失败 | 回滚已合并的 A，同基线、仍在运行的 B 不在请求里；B 完成后集成被旧根代次挡下，下游被跳过 | B 通过，整图 `completed` | `test_inflight_writer_left_out_of_the_request_still_integrates` |
| ④ 建区窗口内的节点漏出 reset 集 | 某节点的建区请求尚未返回（核心已建区，引擎还没收到建区回执）时回退，编排的 reset 集里没有它 | 回执的 `reset` 与核心失效清单一致 | 驱动层 `driver/test_engine_batch_rollback.py::test_node_whose_prepare_receipt_arrives_after_the_retraction_is_reset` |

缺口②③要暴露问题，得先开心跳让链推进：控制目录里有 `heartbeat` 文件时，停在闸门的进程每秒输出一行，模拟有输出流量的真实 run。

```bash
uv run pytest packages/plugins/graph/tests/traceback_scenarios -q
uv run pytest packages/plugins/graph/tests/traceback_scenarios -q --runxfail   # 把缺口用例当普通失败跑
```
