# Traceback 回滚场景测试

这组测试用同一张 DAG 构造不同的回滚现场。读懂它们，只需要分清三件事：

1. 节点为什么启动：由 DAG 依赖决定。
2. 节点什么时候合入：由测试放行顺序决定。
3. 节点建区时看到了什么：由建区时的集成线头决定，建区后不会再变。

下面先展开这三点，再看三种回滚情形。语义以 `docs/specs/traceback-workspace-rollback.md` 第 9 节为准。

## 统一示例

### DAG：节点为什么启动

世界定义在 `worlds/unified-world.yaml`。除 `late` 外，每个节点都会写一个以自己命名的小写文件，例如 A 写 `a.txt`。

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

`late` 不写文件，只负责推迟 G 的启动。它不是业务节点，但不能从图里省掉，否则 G 的启动时机会看起来不合理。

**为什么阶段 U 中 A、B、F 停在闸门，G 却没有？**

- U 合入后，A、B、F、`late` 的依赖都已满足，于是它们一起建区。A、B、F 写出产物，然后与 `late` 一样停在闸门。
- G 同时依赖 U 和 `late`。此时 `late` 还没放行，所以 G 尚未启动，而不是已经越过了闸门。
- 到阶段 A，测试同时放行 A 和 `late`。随后 C、G 一起建区并停在闸门，此时 G 的建区基线已经包含 A 的成果。

这样设计是为了构造一个有用的对照：**G 与 A、B 没有业务依赖，但 G 建区时能看到 A 的成果。**

这里的“闸门”只是测试工具。节点写完产物后暂停，等待测试放行；停在闸门的节点还没有通过验收，也没有合入集成线。

### 集成线：节点什么时候合入

测试按 `U → A → F → B → C → D` 的顺序放行节点。节点 X 的集成提交记作 `I_X`，完整时间轴走到阶段 D 时，集成线如下：

```mermaid
flowchart LR
    baseline["baseline"] --> IU["I_U<br/>U"]
    IU --> IA["I_A<br/>A"]
    IA --> IF["I_F<br/>F"]
    IF --> IB["I_B<br/>B"]
    IB --> IC["I_C<br/>C"]
    IC --> ID["I_D<br/>D"]
```

`late` 没有文件变更，属于空集成，不在集成线上留下提交。E、G 在阶段 D 仍停在闸门，所以也还没有 `I_E`、`I_G`。

各阶段的现场如下。每一行先完成“本阶段操作”，再记录其他节点的状态：

| 阶段 | 本阶段操作 | 已合入，按顺序排列 | 停在闸门 | 尚未启动 |
|---|---|---|---|---|
| U | 等 U 合入 | U | A、B、F、`late` | C、D、E、G |
| A | 放行 A、`late` | U、A | B、F、C、G | D、E |
| F | 放行 F | U、A、F | B、C、G | D、E |
| B | 放行 B | U、A、F、B | C、D、G | E |
| C | 放行 C | U、A、F、B、C | D、G | E |
| D | 放行 D | U、A、F、B、C、D | E、G | — |

### 建区基线：节点启动时看到了什么

节点建区时会以当前集成线头为基线。之后即使其他节点继续合入，这个工作区的基线也不变。

| 节点 | 建区时机 | 建区基线 | 建区时能看到的其他节点产物 |
|---|---|---|---|
| A、B、F | U 合入后 | `I_U` | `u.txt` |
| C、G | A 和 `late` 放行后 | `I_A` | `u.txt`、`a.txt` |
| D | B 合入后 | `I_B` | `u.txt`、`a.txt`、`f.txt`、`b.txt` |
| E | D 合入后 | `I_D` | `u.txt`、`a.txt`、`f.txt`、`b.txt`、`c.txt`、`d.txt` |

这张表解释了两个容易混淆的现象：

- F 在 A 之后合入，但 F 建区更早，基线仍是 `I_U`，所以 F 的工作区不包含 A 的成果。
- G 不依赖 A，但 G 建区时线头已经是 `I_A`，所以 G 的工作区包含 A 的成果。

因此，**合入顺序和建区基线不是一回事；DAG 依赖和建区基线也不是一回事。**

### 回滚规则与读图约定

- 回滚未合入目标：集成线不动，目标及其 DAG 后代进入新代重跑。
- 回滚已合入目标：集成线先回退；建区基线包含目标集成提交的写者失效重跑，其余已合入写者保留，并把自己的成果重放到回退后的集成线上。
- 混合请求：先处理集成线回退，再处理仍需单独废弃的未合入目标。

用例都按“构造现场 → 暂停 → 请求回滚 → 检查结果 → resume → 跑完”的顺序执行。暂停会结束运行中的进程；resume 后，这些节点会从头运行，这是暂停本身的行为，不代表它们都被回滚重置。

下面各图同时给出 DAG 和集成线。DAG 中，节点下方文字是发出回滚请求前的状态；颜色表示回滚结果：

- 红色：进入 `reset`，使用新代重跑。
- 绿色：不进入新代。
- 灰色：未启动且不在 `reset` 中，或不参与写者代次的控制节点 `late`。

## 回滚情形

### 1. A、B 都未合入：只重置 DAG 后代，集成线不动

用例：`test_unmerged_pair_reruns_descendants_without_touching_the_line`

现场从阶段 U 开始，再单独放行 F。随后请求 `rollback_nodes([A, B])`。

```mermaid
flowchart TB
    subgraph DAG["DAG：节点状态与回滚结果"]
        direction LR
        U["U<br/>已合入"] --> A["A<br/>目标·闸门"] --> C["C<br/>未启动"] --> E["E<br/>未启动"]
        U --> B["B<br/>目标·闸门"] --> D["D<br/>未启动"] --> E
        U --> F["F<br/>已合入"]
        U --> late["late<br/>闸门"]
        U --> G["G<br/>未启动"]
        late --> G
    end
    subgraph BEFORE["集成线：回滚前"]
        direction LR
        b0[baseline] --> beforeU[U] --> bF[F]
    end
    subgraph AFTER["集成线：回滚后，不变"]
        direction LR
        a0[baseline] --> aU[U] --> aF[F]
    end
    DAG ~~~ BEFORE
    BEFORE ~~~ AFTER
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,B,C,D,E reset
    class U,F keep
    class G,late idle
```

结果：`reset == [A, B, C, D, E]`，根代次不变，集成线仍为 `baseline → U → F`。

C、D、E 虽然尚未启动，也属于 A、B 的 DAG 后代，所以进入 `reset`。G 不是 A、B 的后代，而且尚未建区，不在其中。resume 后，A、B 从当前线头重新建区，因此能看到 F 留下的 `f.txt`。

### 2. A、B 都已合入：按建区基线决定谁重跑

用例：`test_passed_pair_resets_by_build_lineage_not_by_dag`

现场走到阶段 D，随后请求 `rollback_nodes([A, B])`。

```mermaid
flowchart TB
    subgraph DAG["DAG：节点状态与回滚结果"]
        direction LR
        U["U<br/>已合入"] --> A["A<br/>目标·已合入"] --> C["C<br/>已合入"] --> E["E<br/>闸门"]
        U --> B["B<br/>目标·已合入"] --> D["D<br/>已合入"] --> E
        U --> F["F<br/>已合入"]
        U --> late["late<br/>空集成"]
        U --> G["G<br/>闸门"]
        late --> G
    end
    subgraph BEFORE["集成线：回滚前"]
        direction LR
        b0[baseline] --> beforeU[U] --> bA[A] --> bF[F] --> bB[B] --> bC[C] --> bD[D]
    end
    subgraph AFTER["集成线：回退后重放保留者"]
        direction LR
        a0[baseline] --> aU[U] --> aF["F<br/>重放"]
    end
    DAG ~~~ BEFORE
    BEFORE ~~~ AFTER
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,B,C,D,E,G reset
    class U,F keep
    class late idle
```

结果：集成线从 `baseline → U → A → F → B → C → D` 变为 `baseline → U → F`；`reset == [A, B, C, D, E, G]`，`preserved == [F]`，根代次加一。

- F 虽然在 A 之后合入，但建区基线是 `I_U`，不包含 `I_A`，所以保留。重放会生成新的 F 提交，文件内容不变。
- G 虽然不依赖 A、B，但建区基线是 `I_A`，所以必须重跑。
- 回退点是 A、B 最早的建区基线 `I_U`，因此 U 的提交原样保留。

### 3. 只回滚 A：B 保留，B 的下游 D 仍要重跑

用例：`test_rolling_back_only_a_keeps_b_but_still_reruns_its_child_d`

现场仍是阶段 D，但请求改为单目标 `rollback_node(A)`。

```mermaid
flowchart TB
    subgraph DAG["DAG：节点状态与回滚结果"]
        direction LR
        U["U<br/>已合入"] --> A["A<br/>目标·已合入"] --> C["C<br/>已合入"] --> E["E<br/>闸门"]
        U --> B["B<br/>已合入"] --> D["D<br/>已合入"] --> E
        U --> F["F<br/>已合入"]
        U --> late["late<br/>空集成"]
        U --> G["G<br/>闸门"]
        late --> G
    end
    subgraph BEFORE["集成线：回滚前"]
        direction LR
        b0[baseline] --> beforeU[U] --> bA[A] --> bF[F] --> bB[B] --> bC[C] --> bD[D]
    end
    subgraph AFTER["集成线：回退后重放保留者"]
        direction LR
        a0[baseline] --> aU[U] --> aF["F<br/>重放"] --> aB["B<br/>重放"]
    end
    DAG ~~~ BEFORE
    BEFORE ~~~ AFTER
    classDef reset fill:#fdecea,stroke:#c62828
    classDef keep fill:#e8f5e9,stroke:#2e7d32
    classDef idle fill:#eceff1,stroke:#546e7a
    class A,C,D,E,G reset
    class U,B,F keep
    class late idle
```

结果：`reset == [A, C, D, E, G]`，`preserved == [B, F]`，集成线变为 `baseline → U → F → B`。

B 的建区基线是 `I_U`，不包含 `I_A`，所以 B 保留。D 虽然不是 A 的 DAG 后代，但 D 的建区基线是 `I_B`，其祖先链包含 `I_A`，所以 D 仍要重跑。
