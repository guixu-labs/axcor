---
name: mini-build-system
description: 按 design/design.json 为单个分支构建一行产物与构建记录；确定性，只用标准库。
---

# mini-build-system

```bash
python3 "$SKILLS/mini-build-system/scripts/build.py" --index 0 --out op/branches
```

- 读当前工作区的 `design/design.json`，写 `op/branches/b<index>.txt`（一行
  `<op>/b<index>=<digest>`）和 `op/branches/b<index>.json`（本次构建实际运行处的 skills 根）。
- `digest = sha256("<op>|<params 逗号连接>|<index>")[:12]`，与输入一一对应，不含时间戳。
- `index` 越出 `branch_count` 即退出 1。
