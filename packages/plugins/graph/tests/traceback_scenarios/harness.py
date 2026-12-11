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

"""traceback 回滚语义场景化长测试的基建：世界、放行闸门、时间轴导演与世界报告。

世界（worlds/*.yaml）是一份工作流。写者节点写完产物后停在放行闸门上，由场景
脚本决定何时放行，所以「节点建区时集成线走到哪」完全确定。

失败约定：harness 只在等不到、现场不对、收尾有残留时 pytest.fail，语义预期由
用例里的 assert 表达。已知缺口的用例靠这条约定把 xfail 收窄到 assert 失败。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import os
import re
import shutil
import signal
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

import pytest
import yaml

from workflow_controller.api.run_api import RunAPI
from workflow_controller.core.status_maps import TERMINAL_STATUSES
from workflow_controller.store.run_events_cursor import RunEventsCursor

from ..run_plane_helpers import GraphRunPlaneEnv

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

CASE_BUDGET_S = 30.0  # 单个用例里全部等待共用的预算：超出即失败
_POLL_S = 0.02
_INTEGRATION_REF = "refs/heads/integration/line"
_INTEGRATE_SUBJECT = re.compile(r"integrate (.+)-w\d+")
WORLDS_DIR = Path(__file__).parent / "worlds"
# 闸门道具：不改文件、只为把下游节点的建区推迟到测试放行之后，不算写者
_PROPS = frozenset({"late"})
# 世界报告里列出的事件前缀：回滚落账与故障
_REPORTED_EVENT_PREFIXES = ("node_rollback", "nodes_rollback", "fault.", "workspace.")

_HOLD_SCRIPT = """\
#!/bin/sh
# hold <节点名>：登记本次进程并停在闸门，直到测试放行本进程
echo "$(pwd -P)" > "<CTRL>/pid/$1-$$"
n=0
ticks=0
while [ ! -e "<CTRL>/release/$$" ]; do
  sleep 0.05
  n=$((n + 1))
  ticks=$((ticks + 1))
  if [ "$ticks" -ge 20 ]; then
    ticks=0
    [ -e "<CTRL>/heartbeat" ] && echo "heartbeat $1"
  fi
  [ "$n" -gt 2400 ] && exit 99
done
exit 0
"""


def _git(repo: Path, *args: str) -> str:
    """测试侧只读私有仓：集成线没有公有查询面；git 缺失或命令失败即判失败。"""
    git = shutil.which("git")
    if git is None:
        pytest.fail("测试需要 git 可执行文件")
    proc = subprocess.run(
        [git, "--git-dir", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        pytest.fail(f"读取私有仓失败：git {' '.join(args)}\n{proc.stderr}")
    return proc.stdout


def _process_state(pid: int) -> str:
    """进程状态码（ps 的 stat 列首字母，Z 是僵尸）；进程不存在返回空串。"""
    out = subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False
    )
    return out.stdout.strip()[:1]


def _line_label(subject: str) -> str:
    """线提交主题 → 节点名：基线提交记 baseline，集成提交取作用域的节点段。"""
    if subject == "workspace baseline seed":
        return "baseline"
    matched = _INTEGRATE_SUBJECT.fullmatch(subject)
    return matched.group(1) if matched else subject


def _visible_files(directory: Path) -> list[str]:
    """目录顶层的文件名（排序），不含点开头的条目。"""
    return sorted(
        path.name
        for path in directory.iterdir()
        if path.is_file() and not path.name.startswith(".")
    )


def _same_dir(left: str, right: str | None) -> bool:
    """两个路径是否指向同一目录（按解析后的物理路径比较）。"""
    return bool(right) and Path(left).resolve() == Path(right).resolve()


def _set_marker(path: Path, present: bool) -> None:
    """放下或撤走一个标记文件。"""
    if present:
        path.touch()
    else:
        path.unlink(missing_ok=True)


def scope_owner(scope_id: str) -> str:
    """作用域标识（A-w12）→ 所属节点名（A）。"""
    return scope_id.rpartition("-w")[0] if "-w" in scope_id else scope_id


@dataclass(frozen=True)
class GateProcess:
    """一个登记在册的闸门进程：所属节点、PID 与它登记时的工作目录。"""

    node: str
    pid: int
    cwd: str

    def alive(self) -> bool:
        """进程是否还活着。"""
        try:
            os.kill(self.pid, 0)
        except ProcessLookupError:
            return False
        return True

    def describe(self) -> str:
        """一句话描述：节点、PID 与进程状态码，用于失败信息。"""
        return f"{self.node}(pid {self.pid}, 状态 {_process_state(self.pid) or '已退出'})"


class HoldGate:
    """放行闸门：节点进程登记在册；按 PID 放行、标记文件都落在控制目录里。"""

    def __init__(self, ctrl: Path) -> None:
        self.ctrl = ctrl
        (ctrl / "pid").mkdir(parents=True)
        (ctrl / "release").mkdir()
        hold = ctrl / "hold"
        hold.write_text(_HOLD_SCRIPT.replace("<CTRL>", str(ctrl)), encoding="utf-8")
        hold.chmod(0o755)

    def processes(self) -> list[GateProcess]:
        """登记表里的全部进程实例（含已退出的与孤儿），按登记名排序。

        PID 取自登记文件名；内容是进程登记时的工作目录，可能还没写完（空串）。
        """
        found: list[GateProcess] = []
        for entry in sorted((self.ctrl / "pid").iterdir()):
            node, _, pid = entry.name.rpartition("-")
            cwd = entry.read_text(encoding="utf-8").strip()
            found.append(GateProcess(node=node, pid=int(pid), cwd=cwd))
        return found

    def kill_all(self) -> list[GateProcess]:
        """结束登记表里全部仍活着的进程（整个进程组），返回杀不完的残留。

        僵尸（已退出、只等父进程回收）不算残留：被连带结束的孙进程要等 init 回收，
        有的 CI 环境里迟迟不回收。
        """
        alive = [proc for proc in self.processes() if proc.alive()]
        for proc in alive:
            self._kill(proc)
        deadline = time.monotonic() + 5.0
        while alive and time.monotonic() < deadline:
            time.sleep(_POLL_S)
            alive = [proc for proc in alive if proc.alive() and _process_state(proc.pid) != "Z"]
        return alive

    @staticmethod
    def _kill(proc: GateProcess) -> None:
        """SIGKILL 整个进程组（连同 sleep 子进程），再对进程本身补发；绝不向自己的进程组发信号。"""
        with contextlib.suppress(ProcessLookupError, PermissionError):
            group = os.getpgid(proc.pid)
            if group != os.getpgrp():
                os.killpg(group, signal.SIGKILL)
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(proc.pid, signal.SIGKILL)


class TracebackWorld:
    """一个跑起来的世界：一个 run、一套放行闸门、一组只读的取数面。"""

    _live: ClassVar[list[TracebackWorld]] = []  # 本用例起过的世界，收尾夹具据此打扫
    _deadline: ClassVar[float] = float("inf")  # 当前用例的等待预算截止点

    def __init__(
        self,
        env: GraphRunPlaneEnv,
        run_id: str,
        gate: HoldGate,
        name: str,
        writers: tuple[str, ...],
    ) -> None:
        self.env = env
        self.run_id = run_id
        self.name = name
        self.gate = gate
        self.writers = writers
        self.api = RunAPI(env.coord, RunEventsCursor(env.so.event_router.default_store))
        self.work_dir = env.tmp / "wd"  # 根检出
        self.repo = self.work_dir / ".workflow-controller" / "scopes" / run_id / "repo.git"
        self._released: set[int] = set()

    @classmethod
    async def start(
        cls,
        tmp_path: Path,
        workflow: str,
        patch: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> TracebackWorld:
        """按世界 YAML 起 run：建控制目录、写 hold，控制目录经 run 参数 variables 注入为 CTRL。

        patch 按节点覆盖定义（{节点: {字段: 值}}），落盘前生效：统一世界只维护
        一份 YAML，不为单个用例复制整个世界。
        """
        gate = HoldGate(tmp_path / "ctrl")
        config: dict[str, Any] = yaml.safe_load((WORLDS_DIR / workflow).read_text(encoding="utf-8"))
        config["nodes"] = [
            {**node, **(patch or {}).get(node["id"], {})} for node in config["nodes"]
        ]
        program = tmp_path / "program" / workflow
        program.parent.mkdir()
        program.write_text(
            yaml.safe_dump(config, sort_keys=False, allow_unicode=True), encoding="utf-8"
        )
        env = GraphRunPlaneEnv(tmp_path)
        run_id = await env.start_graph_run(
            yaml_path=program,
            label=workflow,
            params={"variables": json.dumps({"CTRL": str(gate.ctrl)})},
        )
        writers = tuple(sorted(node["id"] for node in config["nodes"] if node["id"] not in _PROPS))
        world = cls(env=env, run_id=run_id, gate=gate, name=workflow, writers=writers)
        cls._live.append(world)
        return world

    @classmethod
    def open_case(cls) -> None:
        """用例开始：清空上一例的世界登记，重置时间预算。"""
        cls._live.clear()
        cls._deadline = time.monotonic() + CASE_BUDGET_S

    @classmethod
    def live(cls) -> list[TracebackWorld]:
        """本用例起过的全部世界。"""
        return list(cls._live)

    # ── 节点与工作区 ────────────────────────────────────────────

    def node(self, node_id: str) -> dict[str, Any]:
        """节点档案（驱动状态的原始切片）。"""
        return self.env.node_info(self.run_id, node_id)

    def generations(self) -> dict[int, list[str]]:
        """离开第 0 代的写者：{代次: [节点]}；没列出的写者仍在第 0 代。"""
        left: dict[int, list[str]] = {}
        for node_id in self.writers:
            gen = self.node(node_id)["gen"]
            if gen:
                left.setdefault(gen, []).append(node_id)
        return left

    def operations(self) -> dict[str, dict[str, Any]]:
        """回滚操作记录（原始记录，按操作号）：没有经过 rollback op 的回滚这里是空的。"""
        return self.env.driver_of(self.run_id).state.snapshot().get("operations", {})

    def sees(self, node: str) -> list[str]:
        """节点当前工作区里的文件名（排序）：建区时看得见什么，加上它自己的产物。"""
        workspace = self.node(node)["workspace_path"]
        if not (workspace and Path(workspace).is_dir()):
            pytest.fail(f"{node} 当前没有在盘的工作区（尚未建区，或集成后已释放）")
        return _visible_files(Path(workspace))

    def _in_current_workspace(self, proc: GateProcess) -> bool:
        """进程是否还跑在所属节点当前这一次尝试的工作区里（登记未写完的不算）。"""
        return bool(proc.cwd) and _same_dir(proc.cwd, self.node(proc.node)["workspace_path"])

    def at_gates(self) -> list[GateProcess]:
        """此刻停在闸门的进程：活着、在所属节点的当前工作区、尚未被放行。"""
        return sorted(
            (
                proc
                for proc in self.gate.processes()
                if proc.pid not in self._released
                and proc.alive()
                and self._in_current_workspace(proc)
            ),
            key=lambda proc: proc.node,
        )

    def orphans(self) -> dict[str, list[GateProcess]]:
        """仍活着、但工作目录已不是所属节点当前工作区的进程，按节点分组。"""
        grouped: dict[str, list[GateProcess]] = {}
        for proc in self.gate.processes():
            if proc.cwd and proc.alive() and not self._in_current_workspace(proc):
                grouped.setdefault(proc.node, []).append(proc)
        return grouped

    def release(self, node: str) -> None:
        """放行 node 当前这一次尝试。"""
        proc = next((proc for proc in self.at_gates() if proc.node == node), None)
        if proc is None:
            pytest.fail(f"{node} 当前没有停在闸门的进程，无法放行")
        self._released.add(proc.pid)
        (self.gate.ctrl / "release" / str(proc.pid)).touch()

    async def held(self, *nodes: str) -> None:
        """等节点停在闸门：已建区、已写出产物、本次尝试的进程活着。"""
        for node in nodes:
            await self._wait_until(
                f"{node} 停在闸门",
                lambda node=node: next(
                    (proc for proc in self.at_gates() if proc.node == node), None
                ),
            )

    async def passed(self, *nodes: str) -> None:
        """等节点 passed（验收通过且集成成功）。"""
        await self._await_status("passed", nodes)

    async def failed(self, *nodes: str) -> None:
        """等节点 failed。"""
        await self._await_status("failed", nodes)

    async def _await_status(self, status: str, nodes: tuple[str, ...]) -> None:
        for node in nodes:
            await self._wait_until(
                f"{node} 变为 {status}",
                lambda node=node, status=status: (
                    node if self.node(node)["status"] == status else None
                ),
            )

    # ── 集成线与根检出 ──────────────────────────────────────────

    def line_commits(self) -> list[tuple[str, str]]:
        """集成线首父链由旧到新：[(节点, 提交哈希)]，基线提交记为 baseline。"""
        out = _git(
            self.repo, "log", "--first-parent", "--reverse", "--pretty=%H%x00%s", _INTEGRATION_REF
        )
        return [
            (_line_label(subject), commit)
            for commit, _, subject in (line.partition("\0") for line in out.splitlines())
        ]

    def line(self) -> list[str]:
        """集成线由旧到新，按节点呈现，如 ["baseline", "U", "F"]。"""
        return [label for label, _ in self.line_commits()]

    def line_commit(self, node: str) -> str:
        """节点当前集成提交的哈希；被重放后哈希会变，用来断言「被重放」。"""
        commits = [commit for label, commit in self.line_commits() if label == node]
        if not commits:
            pytest.fail(f"集成线上没有 {node} 的集成提交：{self.line()}")
        return commits[-1]

    def root_files(self) -> dict[str, str]:
        """根检出的文件名到内容（首尾空白去掉）：最终交付了什么。"""
        return {
            name: (self.work_dir / name).read_text(encoding="utf-8").strip()
            for name in _visible_files(self.work_dir)
        }

    # ── 作用域记录 ──────────────────────────────────────────────

    async def scope_rows(self, owner: str | None = None) -> list[dict[str, Any]]:
        """run 的作用域记录行（RunAPI.list_run_scopes 的原始行）；给出 owner 时只留该节点的行。"""
        rows = await self.api.list_run_scopes(self.run_id)
        return [row for row in rows if owner is None or row["owner_ref"] == owner]

    async def scopes(self) -> dict[str, tuple[str, int]]:
        """写者与根的作用域记录：{节点: (state, scope_epoch)}；根以 root 为键，第二位是 root_epoch。

        只适用于每个节点恰有一个作用域的现场（暂停态回滚之后）。
        """
        root_id = f"{self.run_id}-root"
        scopes: dict[str, tuple[str, int]] = {}
        for row in await self.scope_rows():
            is_root = row["scope_id"] == root_id
            if not is_root and row["owner_ref"] not in self.writers:
                continue  # 闸门道具
            key = "root" if is_root else row["owner_ref"]
            if key in scopes:
                pytest.fail(f"{key} 有多条作用域记录：scopes() 只适用于每节点恰有一个作用域的现场")
            scopes[key] = (row["state"], row["root_epoch"] if is_root else row["scope_epoch"])
        return scopes

    # ── 控制：暂停、恢复、回滚 ──────────────────────────────────

    async def run_status(self) -> str:
        """run 的记录状态（completed / failed / stopped / paused / running）。"""
        return str((await self.env.store.get(self.run_id)).status)

    async def pause(self) -> None:
        """暂停 run，等到 run 记录为 paused。运行中的 bash 进程在暂停时被杀。"""
        await self.env.coord.pause_run(self.run_id)
        await self._wait_until("run 记录为 paused", lambda: self._status_is("paused"))

    async def resume(self) -> None:
        """恢复 run，等到 run 记录回到 running。被杀的运行中节点从头重跑。"""
        await self.env.coord.resume_run(self.run_id)
        await self._wait_until("run 记录回到 running", lambda: self._status_is("running"))

    async def _status_is(self, status: str) -> str | None:
        return status if await self.run_status() == status else None

    async def rollback_nodes(
        self, op: str, targets: Sequence[str], root_epoch: int | None = None
    ) -> dict[str, Any]:
        """批量回滚：发 rollback_nodes 并等到终相，返回操作视图（回执）。"""
        await self._request(op, "rollback_nodes", targets, root_epoch)
        return await self._settled(op)

    async def rollback_node(
        self, op: str, node: str, root_epoch: int | None = None
    ) -> dict[str, Any]:
        """单目标回滚：发 rollback_node 并等到终相，返回操作视图。"""
        await self._request(op, "rollback_node", [node], root_epoch)
        return await self._settled(op)

    async def request_rollback(
        self, op: str, targets: Sequence[str], root_epoch: int | None = None
    ) -> dict[str, Any]:
        """只发回滚请求并返回受理应答，不等终相（缺口用例用）。"""
        driver_op = "rollback_nodes" if len(targets) > 1 else "rollback_node"
        return await self._request(op, driver_op, targets, root_epoch)

    async def observe_rollback(self, op: str, for_s: float) -> dict[str, Any]:
        """观察回滚操作至多 for_s 秒：到终相或到限都返回当前视图，不判失败。"""
        deadline = min(time.monotonic() + for_s, self._deadline)
        while True:
            view = await self.operation(op)
            if view["phase"] in ("succeeded", "failed") or time.monotonic() >= deadline:
                return view
            await asyncio.sleep(_POLL_S)

    async def operation(self, op: str) -> dict[str, Any]:
        """回滚操作的对外视图（经 get_operation）。"""
        return await self.env.coord.request_driver_op(
            self.run_id, "get_operation", {"operation_id": op}
        )

    async def _request(
        self, op: str, driver_op: str, targets: Sequence[str], root_epoch: int | None
    ) -> dict[str, Any]:
        """发回滚请求；expected_epoch 取各节点当前的作用域代次。"""
        epochs = {node: self.node(node)["workspace_scope_epoch"] for node in targets}
        args: dict[str, Any] = {"client_op_id": op}
        if driver_op == "rollback_nodes":
            args["targets"] = [
                {"node_id": node, "expected_epoch": epoch} for node, epoch in epochs.items()
            ]
        else:
            args["node_id"] = targets[0]
            args["expected_epoch"] = epochs[targets[0]]
        if root_epoch is not None:
            args["expected_root_epoch"] = root_epoch
        return await self.env.coord.request_driver_op(self.run_id, driver_op, args)

    async def _settled(self, op: str) -> dict[str, Any]:
        """等回滚到终相、确认本轮状态变化已落盘，返回操作视图；终相是 failed 直接以错误信息失败。"""
        view = await self._wait_until(f"回滚操作 {op} 到终相", lambda: self._settled_operation(op))
        if view["phase"] == "failed":
            pytest.fail(f"回滚操作 {op} 失败：{view['error']}")
        await self._wait_until("回滚引发的状态变化落定", self._snapshot_is_current)
        return await self.operation(op)

    async def _settled_operation(self, op: str) -> dict[str, Any] | None:
        view = await self.operation(op)
        return view if view["phase"] in ("succeeded", "failed") else None

    async def _snapshot_is_current(self) -> bool:
        """持久化的驱动快照已含内存里的操作记录：本轮 decide 派生的动作都已发完。"""
        snapshot = await self.env.coord.load_driver_snapshot(self.run_id)
        return snapshot["state"]["operations"] == self.operations()

    # ── 事件、标记与收尾 ────────────────────────────────────────

    async def events(self, *types: str) -> list[dict[str, Any]]:
        """run 事件（经 RunAPI.fetch_events 全量翻页）：[{type, data}]；给出类型时只留这几类。"""
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            page, cursor, limit = await self.api.fetch_events(self.run_id, cursor, 1000)
            rows.extend(row for row in page if row["source"] == "run_events")
            if len(page) < limit:
                break
        return [
            {"type": row["event_type"], "data": row["data"]}
            for row in rows
            if not types or row["event_type"] in types
        ]

    async def invalidated(self) -> list[str]:
        """nodes_rollback 事件里被回退废弃的作用域所属节点（排序）：回退亲自废弃了谁。"""
        invalidated = (await self.events("nodes_rollback"))[0]["data"]["invalidated"]
        return sorted(scope_owner(scope) for scope in invalidated)

    def mark(self, name: str, present: bool = True) -> None:
        """在控制目录放下或撤走标记文件，供世界的脚本读取：heartbeat、<节点>.fail、mid.pass。"""
        _set_marker(self.gate.ctrl / name, present)

    async def finish(self) -> str:
        """放行陆续到达闸门的节点，等整图到终态，返回 run 状态。"""
        while True:
            status = await self.run_status()
            if status in TERMINAL_STATUSES:
                return status
            for proc in self.at_gates():
                self.release(proc.node)
            await asyncio.sleep(_POLL_S)
            self._check_budget("整图到终态")

    async def close(self) -> list[GateProcess]:
        """收尾：结束全部闸门进程，未终态的 run 落到终态；返回杀不完的残留进程。"""
        leftovers = self.gate.kill_all()
        if await self.run_status() not in TERMINAL_STATUSES:
            await self.env.coord.stop_run(self.run_id)
        return leftovers

    async def report(self) -> str:
        """世界报告：失败时不用重跑就能看出现场。"""
        root_id = f"{self.run_id}-root"
        scopes = [
            f"root=re{row['root_epoch']}"
            if row["scope_id"] == root_id
            else f"{row['scope_id']}={row['state']}/e{row['scope_epoch']}"
            for row in await self.scope_rows()
        ]
        nodes = [
            f"{node_id}={info['status']}/{info['gen']}"
            for node_id, info in self.env.driver_of(self.run_id).state.snapshot()["nodes"].items()
            if node_id in self.writers
        ]
        events = [
            f"{event['type']} {event['data']}"
            for event in await self.events()
            if event["type"].startswith(_REPORTED_EVENT_PREFIXES)
        ]
        line = (
            " → ".join(f"{label}@{commit[:7]}" for label, commit in self.line_commits())
            if self.repo.is_dir()
            else "（私有仓尚未建立）"
        )
        return "\n".join(
            [
                f"===== 世界报告 {self.name}（run {self.run_id}，{await self.run_status()}）=====",
                f"集成线: {line}",
                "根检出: "
                + "  ".join(f"{name}={content!r}" for name, content in self.root_files().items()),
                "节点:   " + "  ".join(nodes),
                "作用域: " + "  ".join(scopes),
                "在闸门: " + "  ".join(f"{proc.node}({proc.pid})" for proc in self.at_gates()),
                "残留:   "
                + "  ".join(
                    f"{node}({proc.pid}, {proc.cwd})"
                    for node, procs in self.orphans().items()
                    for proc in procs
                ),
                "回滚操作: "
                + "  ".join(
                    f"{op}={record.get('phase')} reset={record.get('reset') or record.get('covered')}"
                    for op, record in self.operations().items()
                ),
                "事件:   " + "  ".join(events),
            ]
        )

    # ── 等待 ────────────────────────────────────────────────────

    def _check_budget(self, what: str) -> None:
        """用例时间预算用尽即失败。"""
        if time.monotonic() > self._deadline:
            pytest.fail(f"等待超时（用例预算 {CASE_BUDGET_S:.0f} 秒）：{what}")

    async def _wait_until(self, what: str, probe: Callable[[], Any]) -> Any:
        """在用例时间预算内轮询到 probe 返回非 None；probe 可同步也可异步。"""
        while True:
            found = probe()
            if inspect.isawaitable(found):
                found = await found
            if found is not None:
                return found
            self._check_budget(what)
            await asyncio.sleep(_POLL_S)


# 统一世界的时间轴。阶段名是「这一阶段最后通过集成线的写者」：U → A → F → B → C → D，
# 集成线随之长成 baseline → U → A → F → B → C → D。每阶段先放行 pass 里的节点并等它们
# 通过，再等 hold 里的节点停在闸门。
_UNIFIED_STAGES = [
    ("U", (), ("A", "B", "F", "late")),
    ("A", ("A", "late"), ("G", "C")),
    ("F", ("F",), ()),
    ("B", ("B",), ("D",)),
    ("C", ("C",), ()),
    ("D", ("D",), ("E",)),
]


class UnifiedTimeline:
    """统一世界的时间轴导演：按固定顺序放行，每个阶段结束时做现场自检。

    自检核对集成线，以及刚停到闸门的节点「建区时看得见什么」：此前线上的文件
    加它自己的产物。自检不过说明现场与设计不符，直接判失败，不让后面的断言错位。
    """

    def __init__(self, world: TracebackWorld) -> None:
        self.world = world
        self._played: list[str] = []

    async def play_to(self, stage: str) -> None:
        """把时间轴走到指定阶段；重复调用时从上次停下的地方续走。"""
        for index, (name, release, held) in enumerate(_UNIFIED_STAGES):
            if name in self._played:
                continue
            if index == 0:
                await self.world.passed(name)  # U 不停在闸门
            for node in release:
                await self.release(node)
            await self.world.held(*held)
            self._played.append(name)
            self._check_scene(index, held)
            if name == stage:
                return
        pytest.fail(f"统一世界没有阶段 {stage}")

    async def release(self, node: str) -> None:
        """放行一个节点并等它通过集成。"""
        self.world.release(node)
        await self.world.passed(node)

    def _check_scene(self, index: int, held: tuple[str, ...]) -> None:
        """现场自检：集成线，与刚停在闸门的节点建区时看得见的文件。"""
        passed = [name for name, _, _ in _UNIFIED_STAGES[: index + 1]]
        expected = ["baseline", *passed]
        line = self.world.line()
        if line != expected:
            pytest.fail(f"统一世界阶段 {passed[-1]} 的集成线不对：期望 {expected}，实际 {line}")
        on_line = [f"{name.lower()}.txt" for name in passed]
        for node in held:
            own = [] if node in _PROPS else [f"{node.lower()}.txt"]
            seen = self.world.sees(node)
            if seen != sorted([*on_line, *own]):
                pytest.fail(f"统一世界阶段 {passed[-1]} 里 {node} 建区时看得见的文件不对：{seen}")
