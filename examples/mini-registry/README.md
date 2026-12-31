# mini-registry：registry 工作流的确定性镜像

镜像 cannbot registry 的算子开发流程（`ops-registry-invoke` 的 `dsl-op-develop.yaml`）的
**结构与内容**——skills 经 `$SKILLS` 引用、CP1–CP3 门、分支子图、agents——但 10 个节点全是
确定性的 bash + 脚本验收，只用 Python 3 标准库，不依赖模型与网络。

它是导出/恢复实验的共同载体：axcor 侧的恢复对照实验、run 平面端到端，以及本机双 daemon
的跨机续跑实验（手工步骤见下文）都跑这一个工作流。

## 目录布局与 `$SKILLS`

布局对应 cannbot 的 plugin_root。graph 把入口 yaml 的绝对路径发布到
`<work_dir>/.workflow/status.json`，registry 工作流据此推导
`$SKILLS = realpath(status.json["workflow"]).parents[2]`，本目录让这一推导正好落在 `skills/`：

```text
examples/mini-registry/                       ← plugin_root
├── agents/                                   ← agents_dir: ../../../agents（相对 workflows/）
│   ├── mini-architect.md
│   └── mini-reviewer.md
└── skills/                                   ← $SKILLS = realpath(入口 yaml).parents[2]
    ├── mini-registry-invoke/                 ← 入口 skill（parents[1]）
    │   ├── skills.json                       ← cannbot 约定的依赖清单：skills.native 列出三个兄弟 skill
    │   ├── workflows/mini-op-develop.yaml    ← 入口（parents[0]）
    │   └── scripts/check_design.py           ← CP 校验器：env / design / review
    ├── mini-build-system/{SKILL.md, scripts/build.py}
    ├── mini-blackbox-tester/{SKILL.md, scripts/run_cases.py}
    └── mini-design-template/{SKILL.md, templates/design.md}
```

兄弟 skills 都在入口 yaml 所在目录（冻结程序目录 `workflows/`）之外，只经 `$SKILLS` 到达——
换机器恢复时 `program_ref` 必须指到一个"上一级有兄弟 skills"的位置，否则节点找不到脚本。

## 工作流（`mini-op-develop.yaml`）

| 节点 | 做什么 | 门 |
|---|---|---|
| `preflight` | 核对 `status.json` 在位，`check_design.py env` 把 `$SKILLS` 解析结果写进 `env.json` | 重新推导一遍，与 `env.json` 逐字节一致 |
| `write-requirements` | 写 `requirements/spec.md` | 非空 |
| `write-design` | 用 `mini-design-template` 渲染 `design/DESIGN.md`，写 `design/design.json`（`branch_count: 3`） | **CP1** `check_design.py design` |
| `cp1-hold` | 等根检出出现 `.workflow/release/cp2`，上限 5 分钟 | 文件在 |
| `gen-branches` | generator：按 `branch_count` 写子图 `build-branch-b0…`，各跑 `mini-build-system` | 子图文件在 |
| `merge-branches` | 合并分支产物到 `op/op.txt`，`op/build.json` 记录 `$SKILLS` | 行数 == `branch_count` |
| `gen-golden` | 从 `design.json` 独立重算 `tests/golden.json` | 文件在 |
| `run-blackbox` | `mini-blackbox-tester` 逐行核对，写 `tests/report.json` | **CP2** `failed == 0` |
| `code-review` | 写 `review/review.md` | **CP3** `check_design.py review` |
| `deliver` | 拷贝到 `dist/`，写 `dist/manifest.json`（逐文件 sha256） | manifest 列全且 sha 相符 |

几点与 axcor 实际行为对齐的约定：

- **两个 WORK_DIR**：`$WORK_DIR` 是环境变量，指节点自己的作用域工作区（`traceback.enabled`
  开启后每个节点在自己的工作区里跑）；`{{WORK_DIR}}` 是模板变量，指 run 的根检出。评审者放行
  （`touch` 放行文件）、改设计都在根检出，所以 `cp1-hold` 看的是 `{{WORK_DIR}}`。
- **子图节点 id 不含 `/`**：graph 按 `node=<id>/<相位>` 关联回执，含斜杠的 id 收不到建区结果，
  节点会一直挂着。卡片里的 `build-branch/b0` 因此写成 `build-branch-b0`。
- **`status.json` 只在某个节点字面提到它时才发布**（建驱动时静态判定），`preflight` 负责提到。
- **确定性**：产物不含时间戳与随机数；同一机器上两次运行的 `dist/` 逐字节相同。`op/build.json`、
  `op/branches/*.json`、`env.json` 含绝对路径或本机 Python 版本，跨机器会不同；其余产物逐字节
  相同。前两者记录的 `skills_root` / `script` 就是"$SKILLS 实际解析到哪里"，这是跨机实验要看的证据。

## 单机自测

```bash
uv run pytest -q packages/plugins/graph/tests/test_mini_registry_baseline.py
```

两条用例，直接从仓内入口 yaml 起 run（真 git、假会话）：

1. 全程跑到尾，断言 `$SKILLS` 落到 `examples/mini-registry/skills/`、CP 门放行、
   `dist/manifest.json` 15 个文件列全；再跑一次，`dist/` 逐文件 sha256 相同。
2. 原地回滚对照：`gen-branches` 通过后暂停 → 回滚 `cp1-hold` + `gen-branches` → 在根检出把
   `branch_count` 改成 2（`DESIGN.md` 与 `design.json` 一起改）→ 续跑 → `op/op.txt` 2 行、
   子图只剩 2 个分支、`dist/` 13 个文件。

回滚须连 `cp1-hold` 一起，而且改动只能在回退之后做：根检出有未提交变化时拒绝回退；新建的
作用域工作区从集成线头检出，根检出的改动只有经下一次集成才上线，`cp1-hold` 是 `gen-branches`
之前的那次集成。已完成的 run 不能直接回滚（重开会立刻再完成），回滚要在暂停态做。

## 跨机实验手工步骤（X1）

自动化版本：`uv run pytest -q packages/plugins/graph/tests/test_cross_machine_restore.py`（标 `e2e`，约 45 s：
本机起两个子进程 daemon 当 A / B，逐步断言；结论见 `docs/specs/run-state-archive-restore.md` §11）。下面是
同一序列的手工版，供在两台真机上复现。前提：两台机器跑**同一版** axcor（`format_version` 只认相等），命令
都从 axcor 仓根执行（`PY=$PWD/.venv/bin/python` 即 `uv run` 用的解释器）；`$A`、`$B` 是各自的实验目录；
`curl -d` 直接发 JSON 体；`sed -i ''` 是 macOS 写法。

**A 机**——有夹具、工作目录基线非空：

```bash
PY=$PWD/.venv/bin/python; A=~/x1/a; PA=18601
mkdir -p $A/work/op-task $A/start $A/settings $A/cannbot/plugins-official
cp -R examples/mini-registry $A/cannbot/plugins-official/; echo "# op-task" > $A/work/op-task/README.md
(cd $A/start && HOME=$A/home $PY -I -m workflow_controller serve --settings-dir $A/settings --port $PA --hook-port 18765 &)
A1=http://127.0.0.1:$PA; ENTRY=$A/cannbot/plugins-official/mini-registry/skills/mini-registry-invoke/workflows/mini-op-develop.yaml
# 1. 起 run；反复查到 write-design passed、cp1-hold running（十几秒）
curl -s $A1/api/v1/runs -d '{"format":"graph-yaml@1","program_path":"'$ENTRY'","work_dir":"'$A'/work/op-task","label":"mini-registry"}'; echo
RUN=<run_id>; curl -s $A1/api/v1/runs/$RUN/state | jq -c '.driver.nodes[]|[.id,.status,.gen,.attempts]'
# 2. 记快照：/state、env.json、私有仓集成线
curl -s $A1/api/v1/runs/$RUN/state | jq .driver > /tmp/a-state.json; cat $A/work/op-task/env.json
git --git-dir=$A/work/op-task/.workflow-controller/scopes/$RUN/repo.git log --pretty=%s integration/line
# 3. 往 cp1-hold 的作用域工作区塞未跟踪文件 → 暂停 → with_state 导出 → 下载 zip
echo note > $A/work/op-task/.workflow-controller/scopes/$RUN/workspaces/cp1-hold-w*/wip-note.txt
curl -s -X POST $A1/api/v1/runs/$RUN/pause; echo
TASK=$(curl -s -X POST $A1/api/v1/runs/$RUN/export -d '{"with_state":true}' | jq -r .task_id)
curl -s $A1/api/v1/runs/$RUN/export/$TASK | jq .status               # 到 done 再下载
curl -s -o /tmp/$RUN.zip $A1/api/v1/runs/$RUN/export/$TASK/download
```

**4. 传输**：把 `$RUN.zip` 送到 B 机（本实验用 `scp`；经 context-bay 的 `run put / run get` 是 C1 的事）。

**B 机**——`HOME` 为空、任何地方没有夹具、工作目录路径完全不同：

```bash
PY=$PWD/.venv/bin/python; B=~/x1/b; PB=18602; mkdir -p $B/home $B/start $B/settings $B/in $B/data/projects && unzip -q -d $B/in/$RUN-bundle /tmp/$RUN.zip
(cd $B/start && HOME=$B/home $PY -I -m workflow_controller serve --settings-dir $B/settings --port $PB --hook-port 18766 &)
B1=http://127.0.0.1:$PB; W=$B/data/projects/op-task
# 4. 不经 context-bay：CLI 子进程恢复（daemon 的 201 回执打成一行 JSON）→ parent_run_id == $RUN、status paused
$PY -I -m workflow_controller restore $B/in/$RUN-bundle --work-dir $W --url $B1; NEW=<run_id>; R=$B/start/.workflow-controller/runs/$NEW
# 5. 断言：/state 与 a-state.json 只差 run_id、路径与 cp1-hold 的 running → stopped
curl -s $B1/api/v1/runs/$NEW/state | jq -c '.driver.nodes[]|[.id,.status,.gen,.attempts]'
ls $R/definition $R/agents $R/program                                   # 4 个 skill 目录、agents、冻结程序
jq .skills_root $W/env.json; ls $W $W/design                             # A 的路径（历史产物）；CP1 现场，无 op/
git --git-dir=$W/.workflow-controller/scopes/$NEW/repo.git log --pretty=%s integration/line   # A 的 CP1 提交 + restore 提交
git -C $W/.workflow-controller/scopes/$NEW/workspaces/cp1-hold-w* status --porcelain      # ?? wip-note.txt
curl -s $B1/api/v1/runs/$NEW | jq .run.labels                            # parent_run_id、origin、parent_state_id、restore_paths
# 9. 崩溃重启：kill -9 B 的 daemon，同参数再起 → curl -s $B1/api/v1/runs/$NEW | jq .run.status 仍是 paused
# 6. 续跑：放行 → resume → completed；$SKILLS 落在 B 的 run 根
mkdir -p $W/.workflow/release && touch $W/.workflow/release/cp2 && curl -s -X POST $B1/api/v1/runs/$NEW/resume; echo
jq .skills_root $W/op/build.json; jq .failed $W/tests/report.json        # 以 $R/definition 开头；0
# 7. 回滚：同一 zip 再恢复到另一个 work_dir（纯 bash 无成员会话，不触发 409）→ 放行 → gen-branches passed → 暂停
$PY -I -m workflow_controller restore $B/in/$RUN-bundle --work-dir $B/data/projects/op-task-2 --url $B1; SECOND=<run_id>; W2=$B/data/projects/op-task-2
mkdir -p $W2/.workflow/release && touch $W2/.workflow/release/cp2 && curl -s -X POST $B1/api/v1/runs/$SECOND/resume
curl -s $B1/api/v1/runs/$SECOND/state | jq -c '.driver.nodes[]|select(.id=="gen-branches")|.status'   # passed 后立刻暂停
curl -s -X POST $B1/api/v1/runs/$SECOND/pause; echo
# 回滚要带的代次经 HTTP 面取：/scopes 里 owner_ref 为节点、state 非 discarded 的作用域行的 scope_epoch（discarded 是重试前
# 废弃的旧工作区，代次已 +1，驱动不认）、根作用域行的 root_epoch
S=$B1/api/v1/runs/$SECOND/scopes; R2=$(curl -s $S | jq '[.scopes[]|select(.scope_kind=="root")][0].root_epoch')
E() { curl -s $S | jq --arg n "$1" '[.scopes[]|select(.owner_ref==$n and .state!="discarded")][0].scope_epoch'; }
curl -s -X POST $B1/api/v1/runs/$SECOND/driver/op -d '{"op":"rollback_nodes","args":{"client_op_id":"cp1-regenerate","expected_root_epoch":'$R2',"targets":[{"node_id":"cp1-hold","expected_epoch":'$(E cp1-hold)'},{"node_id":"gen-branches","expected_epoch":'$(E gen-branches)'}]}}' | jq .
OP=<operation_id>; curl -s $B1/api/v1/runs/$SECOND/operations/$OP | jq .phase   # succeeded
sed -i '' 's/"branch_count": 3/"branch_count": 2/' $W2/design/design.json; sed -i '' 's/branch_count = 3/branch_count = 2/' $W2/design/DESIGN.md
curl -s -X POST $B1/api/v1/runs/$SECOND/resume; echo; wc -l < $W2/op/op.txt    # completed；2 行
# 8. 负例（都应被拒且 GET $B1/api/v1/runs 条数不变）：篡改一字节 → 退出码 4（422）；脏目录 → 5（409）；--reset → 0
cp -R $B/in/$RUN-bundle /tmp/t && $PY -c "p='/tmp/t/state.tar.gz';b=bytearray(open(p,'rb').read());b[len(b)//2]^=0xff;open(p,'wb').write(b)"
$PY -I -m workflow_controller restore /tmp/t --work-dir $B/data/projects/rejected --url $B1
mkdir -p $B/data/projects/dirty && echo x > $B/data/projects/dirty/notes.txt
$PY -I -m workflow_controller restore $B/in/$RUN-bundle --work-dir $B/data/projects/dirty --url $B1
$PY -I -m workflow_controller restore $B/in/$RUN-bundle --work-dir $B/data/projects/dirty --reset --url $B1   # 201，无 root_checkout_not_clean；notes.txt 已删
# 恢复 → 回滚（须在放行前：放行后 cp1-hold 的集成会把根目录里的未跟踪文件扫进集成线）：暂停态直接回滚已集成的 write-design
THIRD=<run_id>; W3=$B/data/projects/dirty; S=$B1/api/v1/runs/$THIRD/scopes; R3=$(curl -s $S | jq '[.scopes[]|select(.scope_kind=="root")][0].root_epoch')
curl -s -X POST $B1/api/v1/runs/$THIRD/driver/op -d '{"op":"rollback_nodes","args":{"client_op_id":"reset-probe","expected_root_epoch":'$R3',"targets":[{"node_id":"write-design","expected_epoch":'$(curl -s $S | jq '[.scopes[]|select(.owner_ref=="write-design" and .state!="discarded")][0].scope_epoch')'}]}}' | jq .
OP=<operation_id>; curl -s $B1/api/v1/runs/$THIRD/operations/$OP | jq .phase   # succeeded
mkdir -p $W3/.workflow/release && touch $W3/.workflow/release/cp2 && curl -s -X POST $B1/api/v1/runs/$THIRD/resume; echo   # 续跑：cp1-hold 再次停到闸门
```

版本门负例（改 `manifest.format_version` 后重打 tar → 422 "format_version 不匹配"）手工做要重打 tar，
见测试第 8 步的 `versioned`。比对 `dist/` 时，含绝对路径 / Python 版本的 `env.json`、`op/build.json`、
`op/branches/*.json` 是预期的跨机差异，其余文件与单机自测逐文件 sha256 相同。"同包二次导入 409"（成员会话
已在本库）在纯 bash 工作流上不触发，由 B5 的假会话夹具覆盖（`test_state_restore_service.py`）。
