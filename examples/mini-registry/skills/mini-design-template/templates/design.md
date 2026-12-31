# $op 设计

## 目标

`$op` 是 mini-registry 的示例算子：参数 `$params`。每个分支产出一行
`<op>/b<i>=<digest>`，按分支序合并后即交付物 `op/op.txt`。

## 分支

`branch_count = $branch_count`：`gen-branches` 按此数生成 `build-branch-b0` 起的子图，
各分支跑 `mini-build-system/scripts/build.py`，由 `merge-branches` 合并并写 `op/build.json`。

## 验证

- `tests/golden.json` 由本设计独立重算，`mini-blackbox-tester` 逐行核对 `op/op.txt`（CP2）。
- CP1 / CP3 由 `mini-registry-invoke/scripts/check_design.py` 把关。
