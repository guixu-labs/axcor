#!/usr/bin/env python3
# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""mini-build-system：为第 --index 个分支构建一行产物。

写 op/branches/b<i>.txt（一行）与 op/branches/b<i>.json（本次构建实际运行处的 skills 根）。
只用标准库；输出只取决于 design/design.json，不含时间戳。
"""

import argparse
import hashlib
import json
import pathlib
import sys


def digest(op: str, params: list[str], index: int) -> str:
    """分支产物的确定性摘要（gen-golden 节点按同一公式独立重算金样）。"""
    return hashlib.sha256(f"{op}|{','.join(params)}|{index}".encode()).hexdigest()[:12]


def main() -> int:
    """构建第 index 个分支：越界即失败（子图由 gen-branches 按 branch_count 生成）。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", type=int, required=True)
    parser.add_argument("--out", default="op/branches")
    args = parser.parse_args()
    design = json.loads(pathlib.Path("design/design.json").read_text(encoding="utf-8"))
    if not 0 <= args.index < design["branch_count"]:
        print(f"分支 {args.index} 越界：branch_count={design['branch_count']}", file=sys.stderr)
        return 1
    script = pathlib.Path(__file__).resolve()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"b{args.index}.txt").write_text(
        f"{design['op']}/b{args.index}={digest(design['op'], design['params'], args.index)}\n",
        encoding="utf-8",
    )
    # 本脚本位于 <skills 根>/mini-build-system/scripts/，parents[2] 即它实际运行处的 skills 根
    record = {"index": args.index, "skills_root": str(script.parents[2]), "script": str(script)}
    (out / f"b{args.index}.json").write_text(
        json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
