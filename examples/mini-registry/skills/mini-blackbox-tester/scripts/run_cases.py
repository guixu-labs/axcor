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

"""mini-blackbox-tester：按金样逐行核对构建产物，写 tests/report.json。

用法：run_cases.py GOLDEN OP_TXT REPORT。退出码始终为 0——零失败是 CP2 验收脚本的事，
本脚本只如实报告。只用标准库。
"""

import json
import pathlib
import sys


def main() -> int:
    """逐行比对：金样第 i 行对产物第 i 行；缺行与多行都计入 failed。"""
    if len(sys.argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    golden_path, op_path, report_path = (pathlib.Path(arg) for arg in sys.argv[1:])
    expected = json.loads(golden_path.read_text(encoding="utf-8"))["expected"]
    actual = op_path.read_text(encoding="utf-8").splitlines() if op_path.is_file() else []
    mismatches = [
        {"line": index, "expected": want, "actual": actual[index] if index < len(actual) else None}
        for index, want in enumerate(expected)
        if index >= len(actual) or actual[index] != want
    ]
    extra = actual[len(expected) :]
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(
        json.dumps(
            {
                "cases": len(expected),
                "passed": len(expected) - len(mismatches),
                "failed": len(mismatches) + len(extra),
                "mismatches": mismatches,
                "extra_lines": extra,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
