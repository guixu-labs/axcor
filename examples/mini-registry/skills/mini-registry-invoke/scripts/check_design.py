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

"""mini-registry 的 CP 校验器（registry cp2/cp3 validator 的对应物），只用标准库。

在节点的作用域工作区内执行；退出码 0 放行，1 拒绝并把原因写到 stderr：
env <SKILLS> 按 cannbot 的推导 realpath(status.json["workflow"]).parents[2] 核对 $SKILLS 并
输出解析结果；design 是 CP1（design.json 自洽且 DESIGN.md 一致）；review 是 CP3（CP1
成立、产物一致、黑盒零失败、评审记录在）。
"""

import json
import pathlib
import platform
import sys


def _read(path: str) -> str:
    """读工作区里的文本；缺失返回空串。"""
    file = pathlib.Path(path)
    return file.read_text(encoding="utf-8") if file.is_file() else ""


def _json(path: str) -> dict:
    """读工作区里的 JSON；缺失或损坏直接以失败退出。"""
    try:
        return json.loads(_read(path))
    except ValueError as exc:
        sys.exit(f"FAIL: 读不了 {path}: {exc}")


def _fails(*checks: tuple[bool, str]) -> list[str]:
    """未通过检查的说明；空列表即放行。"""
    return [message for ok, message in checks if not ok]


def check_design(design: dict, doc: str) -> list[str]:
    """CP1：design.json 字段齐全且自洽，DESIGN.md 与之一致。"""
    count = design.get("branch_count")
    if not isinstance(count, int) or isinstance(count, bool) or count < 1:
        return [f"branch_count 须为正整数: {count!r}"]
    return _fails(
        (bool(design.get("op")) and isinstance(design.get("params"), list), "op / params 不合法"),
        (design.get("op") in doc, f"DESIGN.md 须提到 {design.get('op')}"),
        (f"branch_count = {count}" in doc, f"DESIGN.md 须提到 branch_count = {count}"),
    )


def check_review(design: dict, doc: str) -> list[str]:
    """CP3：CP1 成立、产物与设计一致、黑盒零失败、评审记录存在。"""
    if problems := check_design(design, doc):
        return problems
    count = design["branch_count"]
    build, report = _json("op/build.json"), _json("tests/report.json")
    return _fails(
        (len(_read("op/op.txt").splitlines()) == count, "op/op.txt 行数 ≠ branch_count"),
        (build.get("branch_count") == count and build.get("skills_root"), "op/build.json 不符"),
        (report.get("failed") == 0 and bool(report.get("cases")), f"黑盒报告 {report}"),
        (design["op"] in _read("review/review.md"), "review/review.md 缺失或未提到 op"),
    )


def main(argv: list[str]) -> int:
    """入口：见模块说明；env 子命令在 $SKILLS 与推导不符时以失败退出。"""
    if argv[0] == "env":
        entry = pathlib.Path(_json(".workflow/status.json")["workflow"]).resolve()
        skills = entry.parents[2]
        if pathlib.Path(argv[1]).resolve() != skills:
            sys.exit(f"FAIL: $SKILLS={argv[1]} ≠ realpath(entry).parents[2]={skills}")
        facts = {"skills_root": str(skills), "entry": str(entry)}
        facts["python"] = ".".join(platform.python_version_tuple()[:2])
        print(json.dumps(facts, indent=2, sort_keys=True))
        return 0
    design, doc = _json("design/design.json"), _read("design/DESIGN.md")
    problems = check_design(design, doc) if argv[0] == "design" else check_review(design, doc)
    for problem in problems:
        print(f"FAIL: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
