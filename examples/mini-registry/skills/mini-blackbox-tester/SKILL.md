---
name: mini-blackbox-tester
description: 按金样逐行核对构建产物并写 tests/report.json；零失败由 CP2 验收脚本判定。
---

# mini-blackbox-tester

```bash
python3 "$SKILLS/mini-blackbox-tester/scripts/run_cases.py" tests/golden.json op/op.txt tests/report.json
```

- 金样第 i 行对产物第 i 行；缺行、多行都计入 `failed`，明细在 `mismatches` / `extra_lines`。
- 退出码始终为 0：它只负责如实报告，`failed == 0` 是 `run-blackbox` 节点验收脚本的事（CP2）。
- 只用标准库。
