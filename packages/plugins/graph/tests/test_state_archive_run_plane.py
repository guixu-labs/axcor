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

"""B5：run 平面端到端——阶段 1 的恢复验收序列在 X0 的 mini-registry 上固化。

B3（``test_state_restore_service.py``）已覆盖"恢复 → 续跑完成 → 回滚 → 续跑的 ``dist/`` 与 X0 基线
一致"、八处路径、负例与重试收敛；本文件只补五条新增面（设计稿 §8.7、§8.9、§10 M3 进程内部分）：
(a) 成员会话与再导出覆盖、(b) 记录对照、(c) 夹具已删的换机等价、(d) 不装 context-bay 的 zip 全链路
（子进程 serve + 真实 HTTP 面；双 daemon 的跨机版本见 X1）、(e) boot 恢复链接住恢复出的 run；外加
不带 ``with_state`` 的旧路径零改动。
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import re
import shutil
import subprocess
import sys
import time
import zipfile
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import pytest
import yaml

from workflow_controller.core.run_state_export import STATE_ARCHIVE_NAME
from workflow_controller.store.event_store import EventStore

from . import test_mini_registry_baseline as x0
from .run_plane_helpers import GraphRunPlaneEnv, await_run_status
from .test_state_restore_service import (
    _ENTRY_SKILL_DIR,
    _await_completed,
    _comparable_dist,
    _edit_branch_count,
    _env,
    _export,
    _paused_at_gate,
    _read_json,
    _read_state,
    _rows,
    _state_facts,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

_SERVE_READY_S = 30.0
_MEMBER_NODE = "write-requirements"  # (a) 变体里改为 agent 节点的成员节点
_NODE_HISTORY = "SELECT data FROM run_events WHERE run_id = ? AND event_type = 'node_history'"
_CHECKPOINTS_SQL = "SELECT * FROM scope_checkpoints WHERE root_scope_id = ? ORDER BY rowid"
_SCOPE_COLS = ("owner_ref", "scope_kind", "root_epoch", "scope_epoch", "gate_state", "state")
# 记录可比切片里各事件取的事实列（节点、代次、尝试、状态；进程退出取退出码）；进程类事件带上下文
_PROCESS_EVENTS = ("process_exit", "process_output")
_GATE_NODE = "cp1-hold"  # 闸门节点：两条路径在暂停处对它的处置本来就不对称（见 _comparable_events）
_EVENT_FACTS = {
    "node_history": ("node_id", "gen", "attempt", "status"),
    "node_state": ("node_id", "status"),
    "node_rollback": ("node_id",),
    "process_exit": ("returncode",),
}


# ── 小工具 ──────────────────────────────────────────────────────


def _tuples(db_path: Path, sql: str, params: tuple[Any, ...], *columns: str) -> list[tuple]:
    """按行序取给定列为元组。"""
    return [tuple(row[c] for c in columns) for row in _rows(db_path, sql, params)]


def _fixture_copy(dest: Path) -> Path:
    """仓内 mini-registry（plugin_root 布局，含 agents 与兄弟 skills）的一份拷贝，返回入口 yaml。"""
    shutil.copytree(x0.SKILLS_DIR.parent, dest, ignore=shutil.ignore_patterns("__pycache__"))
    return dest / "skills" / _ENTRY_SKILL_DIR / x0.ENTRY.name


async def _paused_at_gate_from(env: GraphRunPlaneEnv, entry: Path) -> str:
    """从给定入口起 run，等到 cp1-hold 停在闸门上后暂停（x0._start 只认仓内入口）。"""
    run_id = await env.start_graph_run(yaml_path=entry, label="mini-registry")

    def at_gate() -> bool:
        hold = env.node_info(run_id, "cp1-hold")
        return hold["status"] == "running" and hold["workspace_path"] is not None

    await x0._wait_until(
        lambda: at_gate() or x0._terminated(env, run_id),
        f"cp1-hold 未起步：{x0._node_status(env, run_id)}",
    )
    assert at_gate(), x0._node_status(env, run_id)
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=x0._TIMEOUT_S)
    return run_id


async def _export_package(env: GraphRunPlaneEnv, run_id: str, dest: Path) -> Path:
    """with_state 导出，整个运行包挪到 dest（随后的 delete_run 会删 run 根）。"""
    shutil.copytree((await env.coord.export_run(run_id, with_state=True))["path"], dest)
    return dest


async def _document(env: GraphRunPlaneEnv, run_id: str, with_state: bool = False) -> dict[str, Any]:
    """导出 run（缺省不带状态）并读出 workflow.json。"""
    result = await env.coord.export_run(run_id, with_state=with_state)
    return _read_json(Path(result["path"]) / "workflow.json")


async def _resume_to_completion(env: GraphRunPlaneEnv, run_id: str, work_root: Path) -> None:
    """放行 CP1 → resume → 等完成，交付物齐全（3 个分支）。"""
    x0._release_cp2(work_root)
    await env.coord.resume_run(run_id)
    await _await_completed(env, run_id)
    x0._assert_delivered(work_root, count=3)


async def _rollback_and_finish(
    env: GraphRunPlaneEnv, run_id: str, work_root: Path
) -> dict[str, Any]:
    """X0 自测第 2 条的后半段：等 gen-branches 通过 → 暂停 → 回滚 [cp1-hold, gen-branches]（带
    expected_root_epoch）→ 改 branch_count 3→2 → 续跑到底；返回回执。"""
    await x0._wait_until(
        lambda: (
            env.node_info(run_id, "gen-branches")["status"] == "passed"
            or x0._terminated(env, run_id)
        ),
        f"gen-branches 未通过：{x0._node_status(env, run_id)}",
    )
    assert env.node_info(run_id, "gen-branches")["status"] == "passed", x0._node_status(env, run_id)
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=x0._TIMEOUT_S)
    receipt = await x0._rollback_to_cp1_gate(env, run_id, await x0._root_epoch(env, run_id))
    _edit_branch_count(work_root, 2)
    await env.coord.resume_run(run_id)
    await _await_completed(env, run_id)
    return receipt


_RECEIPT_KEYS = ("phase", "targets", "reset", "discarded", "new_gen", "new_root_epoch")


def _receipt_facts(view: dict[str, Any]) -> dict[str, Any]:
    """回执的可比事实：目标、重置集、丢弃的子图、新代次与新根代次、回退方式（作用域标识与提交号
    随 run 而异，不比）。"""
    modes = {k: v["mode"] for k, v in view["restored"].items()}
    return {**{k: view[k] for k in _RECEIPT_KEYS}, "restored": modes}


# ── (a) 成员会话：导出文档的可比键 ───────────────────────────────


def _walk(document: dict[str, Any]) -> tuple[dict[str, Any], list[tuple[str, str, str]]]:
    """整棵成员树：{成员 id: 成员文档} 与关系边 [(from, to, type)]（含嵌套 workflow 内层）。"""
    data = document["data"]
    members = {m["id"]: m for m in data["members"]}
    relations = [(r["from"], r["to"], r["type"]) for r in data["relations"]]
    for sub in (m for m in data["members"] if m["kind"] == "workflow"):
        sub_members, sub_relations = _walk(sub)
        members.update(sub_members)
        relations.extend(sub_relations)
    return members, relations


def _member_key(member: dict[str, Any]) -> tuple:
    """成员的可比键：(kind、节点、代次、尝试、角色、会话 id)。process 成员的 id 是 run_id 派生的
    合成值（synthetic_member_id），session 成员的 id 是 s_<sid>——跨 run 比较按键不按 id。"""
    return (
        member["kind"],
        member.get("nodeId"),
        member.get("generation"),
        member.get("attempt"),
        (member.get("annotation") or {}).get("role"),
        member.get("sessionId"),
    )


def _real_keys(members: dict[str, dict[str, Any]]) -> set[tuple]:
    """已发生的尝试（attempt ≥ 1）的成员键；待执行占位（attempt 0）不算。"""
    return {_member_key(m) for m in members.values() if (m.get("attempt") or 0) >= 1}


def _relation_keys(
    members: dict[str, dict[str, Any]],
    relations: list[tuple[str, str, str]],
    *,
    by_node: bool = False,
) -> set[tuple]:
    """关系的可比键：(类型、起成员键、止成员键)。``by_node`` 用粗粒度的 (节点、代次) 代替成员键——
    暂停时挂在待执行占位上的依赖边，跑完后挂到真实尝试上，按节点比才看得出"同一条边还在"。"""

    def end(member_id: str) -> tuple:
        member = members[member_id]
        if by_node:
            return (member.get("nodeId"), member.get("generation"))
        return _member_key(member)

    return {(kind, end(a), end(b)) for a, b, kind in relations}


# ── (b) 记录对照：记录库的可比切片 ───────────────────────────────


def _ledger(env: GraphRunPlaneEnv, run_id: str) -> dict[str, list[tuple]]:
    """记录可比切片：run_events 按事件序（事件类型、进程类事件的上下文、事实列）、scopes 按建区序、
    scope_checkpoints 按写入序（标识去 -w<序号>，根代次在下标 2）。run_id、路径、时间戳不在内。"""
    db, root = env.store.db_path, f"{run_id}-root"
    events = []
    for row in _rows(
        db,
        "SELECT event_type, context, data FROM run_events WHERE run_id = ? ORDER BY id",
        (run_id,),
    ):
        data = json.loads(row["data"])
        facts = tuple(data.get(key) for key in _EVENT_FACTS.get(row["event_type"], ()))
        context = row["context"] if row["event_type"] in _PROCESS_EVENTS else None
        events.append((row["event_type"], context, facts))
    scopes = _tuples(
        db, "SELECT * FROM scopes WHERE root_scope_id = ? ORDER BY seq", (root,), *_SCOPE_COLS
    )
    checkpoints = [
        (re.sub(r"-w\d+", "", r["checkpoint_id"]), r["scope_epoch"], r["root_epoch"], r["status"])
        for r in _rows(db, _CHECKPOINTS_SQL, (root,))
    ]
    return {"events": events, "scopes": scopes, "checkpoints": checkpoints}


# 恢复侧首次 resume 多出的一对事件（见 test_restored_rollback_resume_ledger_matches_in_place_control）
_RESTART_PAIR = (("graph_started", None, ()), ("projection_updated", None, ()))


def _after_last_pause(events: list[tuple]) -> list[tuple]:
    """回滚所在的那次暂停之后的事件（两条路径在此之后的动作完全相同）。"""
    start = max(i for i, event in enumerate(events) if event[0] == "graph_paused")
    return events[start:]


def _comparable_events(events: list[tuple]) -> list[tuple]:
    """记录对照里可比的事件：去掉两类在两条路径上本来就不对称的进程事件。

    - 被杀进程的退出（``process_exit`` 且返回码为负：暂停时被组杀的节点进程）。根因在导出侧：暂停后
      立即导出，退出事件未落或被丢——``run_host._write_process_exit`` 对已删 run 短路且
      ``suppress(Exception)``，退出事件与暂停事件的先后也不定；对照侧（原地暂停 → resume）到读记录时
      早已落下。产品侧另开 issue：暂停前须落完被杀进程的退出事件。
    - 闸门节点 ``cp1-hold`` 主进程（上下文 ``node=cp1-hold``，验收脚本 ``/verify`` 不在内）的
      ``process_exit`` / ``process_output``：原地路径在闸门暂停时杀它，恢复路径里它是导入的 stopped 断点；
      原地路径还偶见它漏杀成孤儿——进程注册晚于组杀的既有竞态（``run_host.kill_processes`` 的注释）——
      放行后正常退出（rc 0、带一条 ``process_output``）多出一对。产品侧另开 issue：暂停不得漏杀刚起步的进程。

    其余（节点历史、图级事件、其他节点的进程事件、``cp1-hold`` 的验收脚本）逐条精确比对。"""
    return [
        e
        for e in events
        if not (e[0] == "process_exit" and e[2] and isinstance(e[2][0], int) and e[2][0] < 0)
        and not (e[0] in _PROCESS_EVENTS and e[1] == f"node={_GATE_NODE}")
    ]


def _at_root_epoch(rows: list[tuple], epoch: int) -> list[tuple]:
    """给定根代次的作用域 / 检查点行。"""
    return [row for row in rows if row[2] == epoch]


def _main_only(items: list[tuple]) -> list[tuple]:
    """去掉分支子节点（gen-branches:*）的行 / 事件——并行起跑、退出时机不定，保序比较只看主链。"""
    return [i for i in items if "gen-branches:" not in repr(i)]


# ── (a) 成员会话 ────────────────────────────────────────────────

_SPEC = "# mini-digest 需求规格\n\n由成员会话撰写。\n"
# 假会话的 sessions 行（已终态）；id、cwd、时间戳由 _persist_roster 补
_ROSTER_ROW = {
    "role": "executor",
    "state": "idle",
    "loop_status": "no",
    "stop_reason": "reviewer_complete",
}


def _member_variant(env: GraphRunPlaneEnv, dest: Path) -> Path:
    """带成员会话的 mini-registry 变体：拷贝夹具，write-requirements 改为 agent 节点（脚本验收
    不变），其余原样；假会话出生即在节点作用域工作区里写 requirements/spec.md（agent 产出）。"""

    def on_spawn(cfg: Any) -> None:
        target = Path(cfg.cwd) / "requirements" / "spec.md"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(_SPEC, encoding="utf-8")

    env.so.on_member_spawn = on_spawn
    entry = _fixture_copy(dest)
    program = yaml.safe_load(entry.read_text(encoding="utf-8"))
    node = next(n for n in program["nodes"] if n["id"] == _MEMBER_NODE)
    node.pop("command")
    node["task_type"] = "agent"
    node["prompt"] = "按 mini-design-template 写 requirements/spec.md"
    entry.write_text(yaml.safe_dump(program, allow_unicode=True, sort_keys=False), encoding="utf-8")
    return entry


async def _persist_roster(env: GraphRunPlaneEnv, run_id: str) -> str:
    """假编排器不落成员 sessions 行：按真实池的写法补 write-requirements 成员的 sessions 行（已终态），
    返回成员会话 id。cwd 取出生调用留档——假会话终态后被驱逐出池，池里没有它。"""
    sid = env.node_info(run_id, _MEMBER_NODE)["workflow_controller_session_id"]
    now = datetime.now(tz=UTC).isoformat()
    config = json.dumps({"cwd": env.so.spawn_calls[0]["cfg"].cwd, "run_id": run_id})
    row = {**_ROSTER_ROW, "id": sid, "name": sid, "config_json": config}
    events = EventStore(env.store.db_path)
    await events.upsert_roster({**row, "created_at": now, "last_activity": now})
    return sid


async def test_member_sessions_survive_restore_and_reexport_covers_original(
    tmp_path: Path,
) -> None:
    """(a) 带成员会话的变体：暂停 → 导出 → 删除 → 恢复 → 续跑完成 → 再导出。原 run 已发生的成员与
    依赖边全部被覆盖；与同变体原地跑完的导出逐键相等；成员会话同一 sid、同一成员 id、文档一致；
    sessions 行、归属行与节点历史里的会话 id 都在新实例；lineage 指回原 run。"""
    a = _env(tmp_path / "a")
    run_id = await _paused_at_gate_from(a, _member_variant(a, tmp_path / "a" / "plugin"))
    sid = await _persist_roster(a, run_id)
    package = await _export_package(a, run_id, tmp_path / "package")
    original = _read_json(package / "workflow.json")
    ledger = json.loads(_read_state(package / STATE_ARCHIVE_NAME)["ledger.json"])
    assert [r["id"] for r in ledger["sessions"]] == [sid]
    assert [(r["session_id"], r["run_id"]) for r in ledger["run_sessions"]] == [(sid, run_id)]
    await a.coord.delete_run(run_id)

    b = _env(tmp_path / "b")
    work_root = (tmp_path / "b" / "wd").resolve()
    restored = await b.coord.restore_run(package / STATE_ARCHIVE_NAME, work_dir=str(work_root))
    new_id = restored.run_id
    assert [m.session_id for m in await b.coord.list_run_sessions(new_id)] == [sid]
    await _resume_to_completion(b, new_id, work_root)
    reexport = await _document(b, new_id, with_state=True)
    assert reexport["data"]["lineage"] == {"parent_run_id": run_id}
    assert _rows(b.store.db_path, "SELECT id FROM sessions WHERE id = ?", (sid,)) == [{"id": sid}]
    history = [json.loads(r["data"]) for r in _rows(b.store.db_path, _NODE_HISTORY, (new_id,))]
    assert {
        h["workflow_controller_session_id"] for h in history if h["node_id"] == _MEMBER_NODE
    } == {sid}

    # 对照：同一变体原地跑完的导出（sessions 行在导出前补齐即可）
    c = _env(tmp_path / "c")
    control_id = await c.start_graph_run(
        yaml_path=_member_variant(c, tmp_path / "c" / "plugin"), label="mini-registry"
    )
    await _resume_to_completion(c, control_id, c.tmp / "wd")
    await _persist_roster(c, control_id)
    o_members, o_relations = _walk(original)
    r_members, r_relations = _walk(reexport)
    c_members, c_relations = _walk(await _document(c, control_id))

    # 再导出覆盖原 run：暂停时已发生的成员全部还在；依赖边按节点比同一条边还在（占位换成了真实尝试）
    assert _real_keys(o_members) <= _real_keys(r_members)
    assert _relation_keys(o_members, o_relations, by_node=True) <= _relation_keys(
        r_members, r_relations, by_node=True
    )
    # 与原生跑完的对照逐键相等（成员数、关系数也相等）
    assert _real_keys(r_members) == _real_keys(c_members)
    assert _relation_keys(r_members, r_relations) == _relation_keys(c_members, c_relations)
    assert (len(r_members), len(r_relations)) == (len(c_members), len(c_relations))
    # 成员会话：同一 sid → 同一成员 id s_<sid>；文档一致（finishedAt 在原生侧取结局事件时间戳、
    # 恢复侧取 sessions 行，不比）
    o_session = next(m for m in o_members.values() if m["kind"] == "session")
    r_session = next(m for m in r_members.values() if m["kind"] == "session")
    assert (o_session["id"], r_session["id"]) == (f"s_{sid}",) * 2
    assert {k: v for k, v in r_session.items() if k != "finishedAt"} == {
        k: v for k, v in o_session.items() if k != "finishedAt"
    }
    assert (r_session["nodeId"], r_session["nodeStatus"]) == (_MEMBER_NODE, "passed")


# ── (b) 记录对照 ────────────────────────────────────────────────


async def test_restored_rollback_resume_ledger_matches_in_place_control(tmp_path: Path) -> None:
    """(b) 恢复 → 放行 → 续跑至 gen-branches → 暂停 → 回滚 [cp1-hold, gen-branches] → 改设计 → 续跑，
    与"不删、原地闸门暂停 → resume → 回滚 → resume"的对照比对记录库：回执同形；作用域与检查点
    整表相同；事件多重集精确到条——恢复侧恰多一对 graph_started + projection_updated，其余逐条相同；
    回滚所在的那次暂停之后主链事件保序相同（分支子图并行、退出时机不定，只按多重集比）。被杀进程的
    退出事件与闸门节点 cp1-hold 主进程的进程事件两边本来就不对称（导出侧暂停后立即导出，退出事件
    未落或被丢；原地暂停偶见漏杀成孤儿、放行后正常退出）——先滤掉（``_comparable_events``）。

    那一对是既有行为、不是 B 线引入：``prepare_recovery`` 只对 ``interrupted_nodes`` / 重开分支置
    ``_started``，恢复出的暂停 run 快照里 cp1-hold 已是 stopped，首次 resume 在 graph_resumed 之后
    ``decide`` 的 ``if not self._started`` 再发一次 graph_started（原地 boot 恢复的暂停 run 同样如此；
    产品侧修复另开 issue）。dist/ 可比文件同样一致。"""
    control = _env(tmp_path / "control")
    control_id = await _paused_at_gate(control)
    x0._release_cp2(control.tmp / "wd")
    await control.coord.resume_run(control_id)
    control_receipt = await _rollback_and_finish(control, control_id, control.tmp / "wd")
    control_ledger = _ledger(control, control_id)

    a = _env(tmp_path / "a")
    state = await _export(a, await _paused_at_gate(a), tmp_path / "state" / STATE_ARCHIVE_NAME)
    await a.coord.delete_run((await a.store.list_runs())[0].run_id)
    b = _env(tmp_path / "b")
    work_root = (tmp_path / "b" / "wd").resolve()
    new_id = (await b.coord.restore_run(state, work_dir=str(work_root))).run_id
    x0._release_cp2(work_root)
    await b.coord.resume_run(new_id)
    receipt = await _rollback_and_finish(b, new_id, work_root)
    ledger = _ledger(b, new_id)

    assert (
        _receipt_facts(receipt)
        == _receipt_facts(control_receipt)
        == {
            "phase": "succeeded",
            "targets": list(x0.ROLLBACK_TARGETS),
            "reset": [*x0.ROLLBACK_TARGETS, *x0._branch_nodes(2)],
            "discarded": {"gen-branches": x0._branch_nodes(3)},
            "new_gen": 1,
            "new_root_epoch": 2,
            "restored": {node: "retract_line" for node in x0.ROLLBACK_TARGETS},
        }
    )
    # 事件：残留精确到条——恢复侧恰多一对 graph_started + projection_updated（见 docstring），其余
    # 逐条相同；回滚所在的那次暂停之后主链保序相同。被杀进程的退出与闸门节点主进程的进程事件两边
    # 本来就不对称，先滤掉
    events, control_events = (_comparable_events(led["events"]) for led in (ledger, control_ledger))
    assert Counter(events) - Counter(control_events) == Counter(_RESTART_PAIR)
    assert Counter(control_events) - Counter(events) == Counter()
    after, control_after = (_main_only(_after_last_pause(e)) for e in (events, control_events))
    assert after == control_after
    # 作用域与检查点：闸门暂停的残留（cp1-hold 被杀的进程重启一次、它的作用域废弃、新作用域一个
    # scope_start 检查点）对照侧同样有，整表相同；根代次 2（回滚之后新建）的行主链保序相同
    for table, count in (("scopes", 18), ("checkpoints", 31)):
        assert (Counter(ledger[table]), len(ledger[table])) == (
            Counter(control_ledger[table]),
            count,
        ), table
        after, control_after = (_at_root_epoch(led[table], 2) for led in (ledger, control_ledger))
        assert _main_only(after) == _main_only(control_after), table
    assert _comparable_dist(work_root) == _comparable_dist(control.tmp / "wd")


# ── (c) 换机等价 ────────────────────────────────────────────────


def _assert_skills_under(work_root: Path, definition: str) -> None:
    """续跑后每一处 $SKILLS 解析都落在 definition：op/build.json 与三个分支构建记录的 skills_root，
    分支构建脚本也在其下。"""
    assert _read_json(work_root / "op" / "build.json")["skills_root"] == definition
    records = [_read_json(path) for path in sorted((work_root / "op" / "branches").glob("b*.json"))]
    assert [record["index"] for record in records] == [0, 1, 2]
    assert all(
        record["skills_root"] == definition
        and record["script"] == f"{definition}/mini-build-system/scripts/build.py"
        for record in records
    )


async def test_restore_into_bare_instance_without_fixture_is_machine_equivalent(
    tmp_path: Path,
) -> None:
    """(c) 换机等价：A 的夹具拷贝与工作目录在导出后删除，新 RunStore + 新 runs 根 + 新 work_dir 只凭
    归档恢复（运行包目录形态）→ 续跑完成。物化保真（run 根的 definition/、program/、agents/ 与归档
    逐字节相同）；每一处 $SKILLS 解析都落在 <run 根>/definition，env.json 里的 A 侧路径是不动的
    历史产物。"""
    entry = _fixture_copy(tmp_path / "a" / "plugin")
    a = _env(tmp_path / "a")
    run_id = await _paused_at_gate_from(a, entry)
    assert (await a.store.get(run_id)).program_ref == str(entry)
    package = await _export_package(a, run_id, tmp_path / "package")
    await a.coord.delete_run(run_id)
    shutil.rmtree(entry.parents[3])
    shutil.rmtree(a.tmp / "wd")

    b = _env(tmp_path / "b")
    work_root = (tmp_path / "b" / "wd").resolve()
    new_id = (await b.coord.restore_run(package, work_dir=str(work_root))).run_id
    run = await b.store.get(new_id)
    run_root = b.coord.run_data_root(new_id)
    assert not entry.exists()
    assert run.program_ref == f"{run_root}/definition/{_ENTRY_SKILL_DIR}/{x0.ENTRY.name}"
    for name, data in _read_state(package / STATE_ARCHIVE_NAME).items():
        if name.startswith(("definition/", "program/", "agents/")):
            assert (run_root / name).read_bytes() == data, name

    await _resume_to_completion(b, new_id, work_root)
    _assert_skills_under(work_root, str(run_root / "definition"))
    assert _read_json(work_root / "env.json")["skills_root"] == str(entry.parents[2])


# ── (d) 不装 context-bay：真实 HTTP 面 ────────────────────────────

_CLI = [sys.executable, "-I", "-m", "workflow_controller"]
_ZIP_ENTRIES = frozenset({"state.tar.gz", "workflow.json", "workflow.schema.json"})
_DATA_KEYS = {"exportDataComplete", "members", "relations", "definition", "state"}
_TERMINAL = ("completed", "failed", "stopped")


def _cli(*args: str) -> list[str]:
    """子进程命令行：已安装环境里的 `python -I -m workflow_controller <args>`。"""
    return [*_CLI, *args]


def _spawn_serve(
    project: Path, home: Path, port: int, hook_port: int, settings_dir: Path | None = None
) -> subprocess.Popen[bytes]:
    """起一个子进程 `workflow-controller serve`：随机端口，HOME 指向给定目录，settings 缺省在启动目录下
    （events.db 与 runs 根也在启动目录的 .workflow-controller/ 下）；日志追加到启动目录的 serve.log
    （同参数重启后续写同一文件）。"""
    project.mkdir(parents=True, exist_ok=True)
    home.mkdir(parents=True, exist_ok=True)
    settings = settings_dir if settings_dir is not None else project / "settings"
    command = _cli("serve", "--port", str(port), "--hook-port", str(hook_port))
    with (project / "serve.log").open("ab") as log:
        return subprocess.Popen(
            [*command, "--settings-dir", str(settings)],
            cwd=project,
            env={**os.environ, "HOME": str(home)},
            stdout=log,
            stderr=subprocess.STDOUT,
        )


def _await_serve(process: subprocess.Popen[bytes], client: httpx.Client, project: Path) -> None:
    """等健康检查就绪；子进程提前退出按日志判失败。"""
    log_path = project / "serve.log"

    def healthy() -> bool:
        if process.poll() is not None:
            pytest.fail(f"serve 提前退出：\n{log_path.read_text()}")
        try:
            return bool(client.get("/api/v1/health").json()["ok"])
        except (httpx.TransportError, ValueError, KeyError):
            return False

    _poll(healthy, lambda: f"serve 未就绪：\n{log_path.read_text()}", _SERVE_READY_S)


def _stop_serve(process: subprocess.Popen[bytes]) -> None:
    """回收子进程：SIGTERM，15 s 不退则 SIGKILL。"""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


@contextmanager
def _daemon(project: Path, home: Path, port: int, hook_port: int) -> Iterator[httpx.Client]:
    """子进程 `workflow-controller serve`：随机端口，settings 与 HOME 指向临时目录，日志落启动目录；
    健康检查就绪后给出客户端，退出时回收子进程。"""
    process = _spawn_serve(project, home, port, hook_port)
    client = httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=30)
    try:
        _await_serve(process, client, project)
        yield client
    finally:
        client.close()
        _stop_serve(process)


def _get(client: httpx.Client, path: str) -> Any:
    return client.get(path).raise_for_status().json()


def _post(client: httpx.Client, path: str, body: dict[str, Any] | None = None) -> Any:
    return client.post(path, json=body).raise_for_status().json()


def _run_view(client: httpx.Client, run_id: str) -> dict[str, Any]:
    return _get(client, f"/api/v1/runs/{run_id}")["run"]


def _node_facts(client: httpx.Client, run_id: str) -> dict[str, tuple]:
    """/state 投影的节点可比切片（状态、代次、尝试数）。"""
    nodes = _get(client, f"/api/v1/runs/{run_id}/state")["driver"]["nodes"]
    return {n["id"]: (n["status"], n["gen"], n["attempts"]) for n in nodes}


def _at_gate(client: httpx.Client, run_id: str) -> bool:
    return _node_facts(client, run_id)["cp1-hold"][0] == "running"


def _poll(predicate: Any, message: Any, timeout_s: float = x0._TIMEOUT_S) -> None:
    """同步轮询等待条件成立；超时按给定信息（str 或失败时才求值的 callable）判失败。"""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    pytest.fail(message() if callable(message) else message)


@pytest.mark.e2e
async def test_zip_download_unzip_cli_restore_and_resume_without_context_bay(
    tmp_path: Path, unused_tcp_port_factory: Any
) -> None:
    """(d) 不装 context-bay：子进程 serve → HTTP 起 mini-registry → cp1-hold 停在闸门 → pause →
    export {with_state} → 轮询 → 下载 zip（下载端点）→ zipfile 解压 → DELETE 原 run → 子进程
    `workflow-controller restore <解压目录> --work-dir … --url …` → 新 run 暂停态、/state 与暂停前一致、
    program_ref 落在 daemon 的 run 根 definition/ → 放行 → HTTP resume → 跑完，dist/manifest.json 列全，
    $SKILLS 全部解析到 run 根。HOME 全程为空。"""
    project, home = tmp_path / "start", tmp_path / "home"
    with _daemon(project, home, unused_tcp_port_factory(), unused_tcp_port_factory()) as client:
        body = {"format": "graph-yaml@1", "program_path": str(x0.ENTRY), "label": "mini-registry"}
        run_id = _post(client, "/api/v1/runs", {**body, "work_dir": str(tmp_path / "a" / "wd")})[
            "run_id"
        ]
        run_path = f"/api/v1/runs/{run_id}"
        _poll(lambda: _at_gate(client, run_id), "cp1-hold 未停在闸门上", 60.0)
        before = _node_facts(client, run_id)
        assert _post(client, f"{run_path}/pause")["status"] == "paused"
        task_id = _post(client, f"{run_path}/export", {"with_state": True})["task_id"]
        progress_path = f"{run_path}/export/{task_id}"
        _poll(lambda: _get(client, progress_path)["status"] != "running", "导出未完成")
        assert _get(client, progress_path)["status"] == "done", _get(client, progress_path)
        download = client.get(f"{run_path}/export/{task_id}/download")
        assert (download.status_code, download.headers["x-export-members"]) == (200, "13")
        inbox = tmp_path / "in" / f"{run_id}-bundle"
        inbox.mkdir(parents=True)
        with zipfile.ZipFile(io.BytesIO(download.content)) as archive:
            assert set(archive.namelist()) == _ZIP_ENTRIES
            archive.extractall(inbox)
        document = _read_json(inbox / "workflow.json")
        assert (
            set(document["data"]) == _DATA_KEYS and document["data"]["exportDataComplete"] is True
        )

        # 删原 run（zip 已在手）；不装 context-bay：解压目录直接交给 CLI 子进程 → daemon 恢复端点
        assert client.delete(run_path).status_code == 200
        assert client.get(run_path).status_code == 404
        work_b = tmp_path / "b" / "wd"
        args = _cli("restore", str(inbox), "--work-dir", str(work_b), "--url", str(client.base_url))
        env = {**os.environ, "HOME": str(home)}
        completed = subprocess.run(
            args, capture_output=True, text=True, timeout=600, cwd=tmp_path, env=env
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr
        [line] = completed.stdout.splitlines()
        receipt = json.loads(line)
        new_id = receipt["run_id"]
        definition = (project / ".workflow-controller" / "runs").resolve() / new_id / "definition"
        assert (receipt["parent_run_id"], receipt["status"], receipt["work_dir"]) == (
            run_id,
            "paused",
            str(work_b.resolve()),
        )
        run = _run_view(client, new_id)
        assert (run["status"], run["program_ref"]) == (
            "paused",
            f"{definition}/{_ENTRY_SKILL_DIR}/{x0.ENTRY.name}",
        )
        # /state 与暂停前一致：cp1-hold 的 running 落成 stopped 断点（与原地 boot 恢复相同），其余不变
        assert _node_facts(client, new_id) == {**before, "cp1-hold": ("stopped", 0, 1)}

        x0._release_cp2(work_b)
        assert _post(client, f"/api/v1/runs/{new_id}/resume")["accepted"] is True
        _poll(lambda: _run_view(client, new_id)["status"] in _TERMINAL, "续跑未收尾")
        assert _run_view(client, new_id)["status"] == "completed", _node_facts(client, new_id)
        x0._assert_delivered(work_b, count=3)
        _assert_skills_under(work_b, str(definition))
        assert not any(home.iterdir())


# ── (e) 崩溃注入 ────────────────────────────────────────────────


async def test_boot_recovery_holds_restored_run_paused_then_resumes(tmp_path: Path) -> None:
    """(e) 恢复后、续跑前关掉协调器（记录保持暂停态）；同库、同 runs 根上的新协调器走 boot 恢复链：
    运行时重新登记、/state 与关停前一致、一轮维护后仍是暂停态且节点不推进；resume 跑完。终态后
    再重启一次，boot 恢复不再拉起运行时。"""
    a = _env(tmp_path / "a")
    run_id = await _paused_at_gate(a)
    state = await _export(a, run_id, tmp_path / "state" / STATE_ARCHIVE_NAME)
    await a.coord.delete_run(run_id)
    b = _env(tmp_path / "b")
    work_root = (tmp_path / "b" / "wd").resolve()
    new_id = (await b.coord.restore_run(state, work_dir=str(work_root))).run_id
    before = await b.coord.run_state(new_id)
    await b.coord.shutdown()
    assert (await b.store.get(new_id)).status == "paused"

    rebooted = GraphRunPlaneEnv(b.tmp)
    await rebooted.recover()
    assert (await rebooted.store.get(new_id)).status == "paused"
    assert rebooted.coord.get_runtime(new_id) is not None
    assert _state_facts(await rebooted.coord.run_state(new_id)) == _state_facts(before)
    await asyncio.sleep(0.3)  # 给暂停轮一次维护机会：不推进节点
    assert (await rebooted.store.get(new_id)).status == "paused"
    assert rebooted.node_info(new_id, "gen-branches")["status"] == "pending"
    await _resume_to_completion(rebooted, new_id, work_root)

    await rebooted.coord.shutdown()
    again = GraphRunPlaneEnv(b.tmp)
    await again.recover()
    assert (await again.store.get(new_id)).status == "completed"
    assert again.coord.get_runtime(new_id) is None


# ── 不变量：不带 with_state 的旧路径 ───────────────────────────────


async def test_export_without_state_has_no_optional_blocks(tmp_path: Path) -> None:
    """卡片不变量：不带 with_state 的普通导出零改动——workflow.json 的 data 只有既有三键，没有
    definition / lineage / state 可选块，运行包里没有 state.tar.gz。B2 的 test_state_archive_export.py
    已覆盖同一断言（金样），此处按卡片保留一例。"""
    env = _env(tmp_path)
    run_id = await x0._start(env)
    assert set((await _document(env, run_id))["data"]) == {
        "exportDataComplete",
        "members",
        "relations",
    }
    bundle = Path((await env.coord.export_run(run_id))["path"])
    assert not (bundle / STATE_ARCHIVE_NAME).exists()
    await env.coord.stop_run(run_id)
