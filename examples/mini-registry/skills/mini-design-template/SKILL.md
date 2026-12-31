---
name: mini-design-template
description: 设计文档模板：write-design 节点用它渲染 design/DESIGN.md，占位符为 $op / $params / $branch_count（string.Template）。
---

# mini-design-template

`templates/design.md` 是 `design/DESIGN.md` 的模板。占位符走 Python 标准库 `string.Template`，
取值全部来自同一节点写出的 `design/design.json`，所以两份文件永远自洽（CP1 由
`mini-registry-invoke/scripts/check_design.py design` 把关）。

```bash
python3 - "$SKILLS" <<'PY'
import json, pathlib, sys
from string import Template
design = {"op": "mini-digest", "params": ["text"], "branch_count": 3}
template = pathlib.Path(sys.argv[1], "mini-design-template/templates/design.md").read_text()
pathlib.Path("design/DESIGN.md").write_text(Template(template).substitute(**design))
PY
```
