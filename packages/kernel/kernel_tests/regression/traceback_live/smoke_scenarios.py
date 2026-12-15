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

"""冒烟场景：提示词、假模型脚本与断言，真实模型与离线用例共用同一份。

断言只盯结构事实（检查点行、作用域工作区、根检出、故障事件）与时序，
每个场景返回证据字典。真实模型用例与离线用例跑的是同一个函数，差别
只在谁来应答模型请求。
"""

from __future__ import annotations

import asyncio
import re
import time
from pathlib import Path
from typing import Any

from workflow_controller.session.events import EventType

from .live_plane import (
    MEMBER_TIMEOUT_S,
    RUN_TIMEOUT_S,
    LivePlane,
    assert_no_fault_events,
    assert_workspaces_released,
    live_plane,
    wait_member,
    wait_tool_use,
    write_workflow,
)
from .scripted_gateway import Answer, Script, ToolCall

# 提示词里的独特片段：假模型据此认出对话。捆绑 CLI 会把提示词里的 & < > ' "
# 做 HTML 转义后再发给模型，标记里不能带这些字符
_EXECUTOR_WRITE = "mkdir -p out"
_VERIFIER_READ = "cat out/a.txt"
_GENERATOR_WRITE = "创建 sub.yaml"
_WORKER_SLEEP = "time.sleep(30)"
# 强杀前多等一会儿，确保落在长眠期间
KILL_SETTLE_S = 3.0

# 子图 yaml 要模型逐字照抄，同样不能含会被转义的字符：命令写成 `>` 时模型
# 照抄成 `&gt;`，子图节点执行 `echo sub-ok &gt; sub-out.txt`，bash exit 127
_SUBGRAPH_YAML = (
    "workflow: sub\n"
    "max_parallel: 1\n"
    "nodes:\n"
    "  - id: s1\n"
    "    task_type: bash\n"
    "    command: echo sub-ok | tee sub-out.txt\n"
    "    acceptance:\n"
    "      enabled: false\n"
)


def _write_then_done(write: ToolCall) -> Script:
    """先执行一次写工具，再回复 DONE。"""
    return lambda text, results: write if not results else Answer("DONE")


# 长眠场景的两条写命令各打印一个完成标记，步进按标记推进。强杀后
# CLI --resume 会为被打断的调用合成结果，条数与形态随 claude-agent-sdk/CLI
# 版本变化，按结果计数步进会被合成结果推着跳步
_FIRST_DONE = "first-written"
_SECOND_DONE = "second-written"
_FIRST_WRITE = f"printf 'first\\n' > first.txt && echo {_FIRST_DONE}"
_SECOND_WRITE = f"printf 'second\\n' > second.txt && echo {_SECOND_DONE}"
_LONG_SLEEP = 'python3 -c "import time; time.sleep(30)"'


def _worker_sleep_steps(text: str, results: list[str]) -> ToolCall | Answer:
    """长眠场景按写命令的完成标记选步，CLI 合成的中断结果不推动步进。"""
    if any(_SECOND_DONE in result for result in results):
        return Answer("DONE")
    if not any(_FIRST_DONE in result for result in results):
        return ToolCall("Bash", {"command": _FIRST_WRITE})
    if any(_FIRST_DONE not in result for result in results):
        # sleep 调用已得到结果——真实完成，或强杀后 CLI 合成的中断/拒绝，
        # 形态随版本变化；轮到第二条写命令，写被拒时不带标记，回到这里重发
        return ToolCall("Bash", {"command": _SECOND_WRITE})
    # 只有第一条写命令留下了结果，长眠还没发出。捆绑 CLI 对独立的 sleep 做
    # 短路、对链式的直接拦截，长眠用 Python
    return ToolCall("Bash", {"command": _LONG_SLEEP})


# 假模型的脚本表：标记 → 该对话的应答
SCRIPTS: dict[str, Script] = {
    _EXECUTOR_WRITE: _write_then_done(
        ToolCall("Bash", {"command": "mkdir -p out && printf 'smoke-a\\n' > out/a.txt"})
    ),
    _VERIFIER_READ: lambda text, results: (
        ToolCall("Bash", {"command": "cat out/a.txt"}) if not results else Answer("内容正确\nPASS")
    ),
    _GENERATOR_WRITE: _write_then_done(
        ToolCall("Write", {"file_path": "sub.yaml", "content": _SUBGRAPH_YAML})
    ),
    _WORKER_SLEEP: _worker_sleep_steps,
}

# ── 工作流节点 ──────────────────────────────────────────────────────────

EXECUTOR_WITH_AGENT_ACCEPTANCE = {
    "id": "writer",
    "task_type": "agent",
    "prompt": (
        "用 Bash 工具执行：mkdir -p out && printf 'smoke-a\\n' > out/a.txt。"
        "成功后回复 DONE。不要做别的事，不要提问。"
    ),
    "acceptance": {
        "enabled": True,
        "type": "agent",
        "verifier_prompt": (
            "用 Bash 工具执行 cat out/a.txt（不要用 Read 工具）。"
            "文件存在且内容是 smoke-a 就通过。最后一行只写 PASS 或 FAILED。"
        ),
    },
}

GENERATOR_NODE = {
    "id": "gen",
    "task_type": "generator",
    "generator_type": "agent",
    "subgraph": {"output": "sub.yaml"},
    "prompt": (
        "用 Write 工具在当前工作目录创建 sub.yaml，内容逐字如下，不要改动：\n\n"
        f"{_SUBGRAPH_YAML}\n"
        "写完后回复 DONE。不要执行子图里的节点，不要提问。"
    ),
    "acceptance": {"enabled": False},
}

WORKER_WITH_SLEEP_NODE = {
    "id": "worker",
    "task_type": "agent",
    "prompt": (
        "依次用 Bash 工具执行下面三条命令，每条单独一次调用，顺序不变，不要合并：\n"
        f"1. {_FIRST_WRITE}\n"
        f"2. {_LONG_SLEEP}\n"
        f"3. {_SECOND_WRITE}\n"
        "全部完成后回复 DONE。不要提问。"
    ),
    "acceptance": {
        "enabled": True,
        "type": "script",
        "script": 'test "$(cat first.txt)" = first && test "$(cat second.txt)" = second',
    },
}


def scope_rows(rows: list[dict[str, Any]], node_id: str) -> list[dict[str, Any]]:
    """节点作用域（键形如「节点 id-w序号」）的检查点行。"""
    pattern = re.compile(rf"{re.escape(node_id)}-w\d+")
    return [row for row in rows if pattern.fullmatch(row["scope_id"])]


def _expect(condition: object, message: object = None) -> None:
    """条件不成立时抛出 AssertionError。"""
    if not condition:
        if message is None:
            raise AssertionError
        raise AssertionError(message)


async def _expect_with_describe(condition: object, plane: LivePlane, run_id: str) -> None:
    """条件不成立时附带 run 现场快照抛出 AssertionError。"""
    if not condition:
        raise AssertionError(await plane.describe(run_id))


# ── 场景 ────────────────────────────────────────────────────────────────


async def executor_with_agent_acceptance(
    plane: LivePlane, wait_s: float = RUN_TIMEOUT_S
) -> dict[str, Any]:
    """agent 执行器用 Bash 写文件、agent 验收用 Bash 读它，产出经集成进根检出。"""
    started = time.monotonic()
    yaml_path = write_workflow(
        plane.project_dir / "executor-acceptance.yaml", [EXECUTOR_WITH_AGENT_ACCEPTANCE]
    )
    run_id = await plane.start_run(yaml_path, "executor-acceptance")
    run = await plane.wait_run_finished(run_id, wait_s)

    await _expect_with_describe(run.status == "completed", plane, run_id)
    nodes = await plane.node_states(run_id)
    await _expect_with_describe(nodes["writer"]["status"] == "passed", plane, run_id)
    _expect((plane.work_dir / "out" / "a.txt").read_text(encoding="utf-8") == "smoke-a\n")
    await assert_no_fault_events(plane, run_id)

    rows = await plane.checkpoints(run_id)
    node_rows = scope_rows(rows, "writer")
    _expect({row["trigger"] for row in node_rows} >= {"scope_start", "terminal"})
    # 执行会话与验收会话都拿到了原生会话标识：init 帧的标识被驱动捕获并入账
    executor = plane.member(run_id, "node=writer")
    verifier = plane.member(run_id, "node=writer/verify")
    _expect(executor["native_session_id"] and verifier["native_session_id"], (executor, verifier))
    assert_workspaces_released(plane.repository(run_id), node_rows[0]["scope_id"])
    return {
        "scenario": "executor_with_agent_acceptance",
        "elapsed_s": round(time.monotonic() - started, 1),
    }


async def generator_writes_subgraph(
    plane: LivePlane, wait_s: float = RUN_TIMEOUT_S
) -> dict[str, Any]:
    """agent 型 generator 用 Write 写出子图 yaml，子图节点被执行，整图完成。"""
    started = time.monotonic()
    yaml_path = write_workflow(plane.project_dir / "generator-subgraph.yaml", [GENERATOR_NODE])
    run_id = await plane.start_run(yaml_path, "generator-subgraph")
    run = await plane.wait_run_finished(run_id, wait_s)

    await _expect_with_describe(run.status == "completed", plane, run_id)
    nodes = await plane.node_states(run_id)
    await _expect_with_describe(nodes["gen"]["status"] == "passed", plane, run_id)
    await _expect_with_describe(nodes["gen:s1"]["status"] == "passed", plane, run_id)
    _expect((plane.work_dir / "sub-out.txt").read_text(encoding="utf-8") == "sub-ok\n")
    await assert_no_fault_events(plane, run_id)
    return {
        "scenario": "generator_writes_subgraph",
        "elapsed_s": round(time.monotonic() - started, 1),
    }


async def restart_reuses_executor_session(
    project_dir: Path, wait_s: float = RUN_TIMEOUT_S
) -> dict[str, Any]:
    """执行器写第一个文件后长眠，期间进程被强杀；重启后续用原会话跑到 passed。"""
    started = time.monotonic()
    member_wait_s = min(wait_s, MEMBER_TIMEOUT_S)
    yaml_path = write_workflow(project_dir / "restart-reuse.yaml", [WORKER_WITH_SLEEP_NODE])
    async with live_plane(project_dir) as crashed:
        run_id = await crashed.start_run(yaml_path, "restart-reuse")
        executor = await wait_member(crashed, run_id, "node=worker", member_wait_s)
        await wait_tool_use(crashed, executor["session_id"], "Bash", "time.sleep", member_wait_s)
        archive = await crashed.node_archive(run_id, "worker")
        first_file = Path(archive["workspace_path"]) / "first.txt"
        _expect(first_file.read_text(encoding="utf-8") == "first\n", "长眠前第一个文件未落盘")
        await asyncio.sleep(KILL_SETTLE_S)
        still_running = await crashed.api.run.get_run(run_id)
        _expect(still_running.finished_at is None, "长眠命令没有阻塞，强杀窗口不存在")
        await crashed.abandon_as_killed()

    async with live_plane(project_dir) as rebooted:
        run = await rebooted.wait_run_finished(run_id, wait_s)

        await _expect_with_describe(run.status == "completed", rebooted, run_id)
        nodes = await rebooted.node_states(run_id)
        await _expect_with_describe(nodes["worker"]["status"] == "passed", rebooted, run_id)
        # 复用崩溃前的执行会话与作用域：经终态提交与集成后 passed
        _expect(nodes["worker"]["workflow_controller_session_id"] == executor["session_id"])
        _expect(
            rebooted.member(run_id, "node=worker")["native_session_id"]
            == executor["native_session_id"]
        )
        _expect((rebooted.work_dir / "first.txt").read_text(encoding="utf-8") == "first\n")
        _expect((rebooted.work_dir / "second.txt").read_text(encoding="utf-8") == "second\n")
        rows = await rebooted.checkpoints(run_id)
        node_rows = scope_rows(rows, "worker")
        _expect({row["scope_id"] for row in node_rows} == {archive["workspace_scope_id"]})
        _expect({row["trigger"] for row in node_rows} >= {"scope_start", "terminal"})
        assert_workspaces_released(rebooted.repository(run_id), archive["workspace_scope_id"])
        await assert_no_fault_events(rebooted, run_id)
        # 重启后续跑同一会话：发了续跑提示，而不是从头重发任务
        queries = [
            event.data.get("prompt") or ""
            for event in await rebooted.session_events(executor["session_id"])
            if event.event_type is EventType.LOG_QUERY
        ]
        _expect(any("请继续你之前的工作" in prompt for prompt in queries), queries)
        return {
            "scenario": "restart_reuses_executor_session",
            "elapsed_s": round(time.monotonic() - started, 1),
        }
