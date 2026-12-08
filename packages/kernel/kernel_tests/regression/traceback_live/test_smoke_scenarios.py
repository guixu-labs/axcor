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

"""长眠场景步进逻辑：CLI 合成的中断/拒绝结果不得推动步进。

锁定版冒烟覆盖不了这里的行为（旧计数逻辑在锁定版同样通过），步进对合成
结果的容忍只有本用例把守。
"""

from __future__ import annotations

from .scripted_gateway import Answer, ToolCall
from .smoke_scenarios import (
    _FIRST_DONE,
    _FIRST_WRITE,
    _LONG_SLEEP,
    _SECOND_DONE,
    _SECOND_WRITE,
    _worker_sleep_steps,
)


def test_worker_sleep_steps_ignores_synthetic_results() -> None:
    """按完成标记选步：合成的中断与拒绝不跳步，写被拒时重发同一步。"""
    # 全新对话先写 first，写出结果后进入长眠
    assert _worker_sleep_steps("", []) == ToolCall("Bash", {"command": _FIRST_WRITE})
    assert _worker_sleep_steps("", [_FIRST_DONE]) == ToolCall("Bash", {"command": _LONG_SLEEP})
    # 强杀后 resume：CLI 为被打断的 sleep 合成任意形态的结果，不数条数，轮到 second
    assert _worker_sleep_steps("", [_FIRST_DONE, "Exit code 137"]) == ToolCall(
        "Bash", {"command": _SECOND_WRITE}
    )
    # second 被 CLI 拒绝：拒绝不带标记，重发同一步而不是跳到 DONE
    assert _worker_sleep_steps(
        "", [_FIRST_DONE, "Exit code 137", "The user doesn't want to take this action right now"]
    ) == ToolCall("Bash", {"command": _SECOND_WRITE})
    # 观察到 second 的完成标记才收尾
    assert _worker_sleep_steps("", [_FIRST_DONE, "Exit code 137", _SECOND_DONE]) == Answer("DONE")
