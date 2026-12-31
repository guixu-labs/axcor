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

"""B0 spike：精确恢复对照实验——现为产品代码的集成验证。

B0 阶段用 X0 的 mini-registry 工作流回答"一个暂停的 run 要带走什么、改写哪些路径，才能在
空实例上精确恢复并续跑"，结论见 docs/specs/run-state-archive-restore.md §8。B2 / B3 落地后，
这里的手工导出 / 导入原型已全部换成产品入口（``RunCoordinator.export_run(with_state=True)`` 与
``RunCoordinator.restore_run``），七项断言原样保留：本文件不再有第二份实现，只证明产品代码
复现了实验。八处路径的逐处断言、负例与 ``rebase_snapshot`` 不改入参另见
``test_state_restore_service.py``。
"""

from __future__ import annotations

import asyncio
import json
import re
import shutil
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from workflow_controller.core.workspace.repository import WorkspaceRepository, run_git

from . import test_mini_registry_baseline as x0
from .run_plane_helpers import GraphRunPlaneEnv, await_run_status
from .test_state_restore_service import (
    _assert_skills_relocated,
    _comparable_dist,
    _edit_branch_count,
    _read_json,
    _read_state,
    _root_clean,
)

_TIMEOUT_S = 240.0
_STATE = "state.tar.gz"
_JSON_COLUMNS = {
    "run_driver_state": ("blob", "projection"),
    "sessions": ("config_json",),
}
# (a) 实测清单：导出里指向 A 侧 work_dir / run 根 / 仓内 skills 的全部字段位置。设计稿 §8.4 八处
# 对应 runs.*（1）、blob$ 的四个顶层键（2）、blob$.state.nodes.*.workspace_path（3）、
# scopes.workspace_ref（5）、tree-config.root_dir（6）、status.*（7）；
# sessions.config_json.cwd（4）与 .workflow/<run_id>/user_prompt.md（8）不在记录切片的列里
_PATH_FIELD_SPEC = (
    "runs.work_dir runs.program_ref run_driver_state.blob$.yaml_path run_driver_state.blob$.work_dir"
    " run_driver_state.blob$.agents_dir_base run_driver_state.blob$.user_prompt_path"
    " run_driver_state.blob$.state.nodes.*.workspace_path scopes.workspace_ref"
    " tree-config.root_dir status.workflow status.work_dir status.user_prompt"
)
_PATH_FIELDS = frozenset(_PATH_FIELD_SPEC.split())


@dataclass
class _Export:
    """一份产品导出（state.tar.gz）加上实验比对用的视图：记录切片各表、解包目录、A 侧路径事实与体量。"""

    run_id: str
    archive: Path
    tables: dict[str, list[dict[str, Any]]]
    files: Path
    workspace_json: dict[str, Any]  # tree-config.json / oplog.json / status.json 的解析值
    origins: dict[str, str]
    sizes: dict[str, int]


# ── 小工具 ──────────────────────────────────────────────────────


def _rows(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """只读连接读行（核对用）。"""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _scan_paths(obj: Any, prefixes: tuple[str, ...], trail: str = "$") -> list[str]:
    """递归列出 JSON 里值为 A 侧路径的字符串位置——(a) 清单的证据（值本身是路径，前缀判）。"""
    if isinstance(obj, dict):
        return [h for k, v in obj.items() for h in _scan_paths(v, prefixes, f"{trail}.{k}")]
    if isinstance(obj, list):
        return [h for i, v in enumerate(obj) for h in _scan_paths(v, prefixes, f"{trail}[{i}]")]
    return [trail] if isinstance(obj, str) and obj.startswith(prefixes) else []


def _hits(payloads: dict[str, Any], prefixes: tuple[str, ...]) -> set[str]:
    """{位置: JSON 或文本} 里指向 prefixes 的位置集合（节点 id 归一为 *）。"""
    found = {
        h for trail, payload in payloads.items() for h in _scan_paths(payload, prefixes, trail)
    }
    return {re.sub(r"(nodes|retired_instances)\.[^.\]]+", r"\1.*", hit) for hit in found}


def _row_payloads(table: str, row: dict[str, Any]) -> dict[str, Any]:
    """一行展开成 {表.列[...]: 值}（JSON 列解析后展开，位置带 $ 后缀）。"""
    json_cols = _JSON_COLUMNS.get(table, ())
    return {
        f"{table}.{c}{'$' if c in json_cols else ''}": json.loads(v) if c in json_cols else v
        for c, v in row.items()
        if isinstance(v, str)
    }


def _env(path: Path) -> GraphRunPlaneEnv:
    """在给定目录装配 run 平面（空实例 = 新 RunStore、新 runs 根、新 work_dir）。"""
    path.mkdir(parents=True, exist_ok=True)
    return GraphRunPlaneEnv(path)


async def _await_operation(env: GraphRunPlaneEnv, run_id: str, op_id: str) -> dict[str, Any]:
    """等回滚操作收尾（成功或失败都返回记录）。"""
    deadline = time.monotonic() + _TIMEOUT_S
    while True:
        # 操作在运行时的驱动实例里推进（插件注册表里的实例可能已被重建，不是同一个对象）
        record = env.coord.get_runtime(run_id).driver.state.operation(op_id)
        if record is not None and record.get("phase") in ("succeeded", "failed"):
            return record
        assert time.monotonic() < deadline, f"操作 {op_id} 未收尾：{x0._node_status(env, run_id)}"
        await asyncio.sleep(0.02)


# ── 导出（产品：RunStateExporter，经协调器公开面）─────────────────


async def _paused_at_cp1_gate(env: GraphRunPlaneEnv) -> str:
    """跑到 write-design 通过、cp1-hold 等在闸门上时暂停，返回 run_id。"""
    run_id = await env.start_graph_run(yaml_path=x0.ENTRY, label="mini-registry")
    await x0._wait_until(
        lambda: env.node_info(run_id, "cp1-hold")["workspace_path"],
        f"cp1-hold 未起步：{x0._node_status(env, run_id)}",
    )
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    assert env.node_info(run_id, "write-design")["status"] == "passed"
    return run_id


def _dir_bytes(path: Path) -> int:
    """目录下全部文件字节数（体量测量 (d)）。"""
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file()) if path.exists() else 0


async def _export_state(env: GraphRunPlaneEnv, run_id: str, dest: Path) -> _Export:
    """产品导出 + 实验视图：归档挪到 run 根之外（随后的 delete_run 会删 run 根），解包一次供比对。"""
    run = await env.store.get(run_id)
    assert run.status == "paused"
    result = await env.coord.export_run(run_id, with_state=True)
    dest.mkdir(parents=True)
    archive = dest / _STATE
    shutil.copyfile(Path(result["path"], _STATE), archive)
    files = _read_state(archive)
    for name, data in files.items():
        target = dest / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    ledger = json.loads(files["ledger.json"])
    tables = {
        "runs": [ledger["run"]],
        "run_sessions": ledger["run_sessions"],
        "sessions": ledger["sessions"],
        "run_driver_state": [ledger["driver_state"]] if ledger["driver_state"] else [],
        "run_events": ledger["run_events"],
        "handoff_relations": ledger["handoff_relations"],
        "scopes": ledger["scopes"],
        "scope_checkpoints": ledger["scope_checkpoints"],
    }
    work_dir = Path(run.work_dir).resolve()
    run_root, entry = env.coord.run_data_root(run_id), Path(run.program_ref)
    tree_dir = work_dir / ".workflow-controller" / "scopes" / run_id
    blob = json.loads(tables["run_driver_state"][0]["blob"])
    return _Export(
        run_id=run_id,
        archive=archive,
        tables=tables,
        files=dest,
        workspace_json={
            "tree-config": json.loads(files["workspace/tree-config.json"]),
            "oplog": json.loads(files["workspace/oplog.json"]),
            "status": _read_json(work_dir / ".workflow" / "status.json"),
        },
        origins={
            "work_dir": run.work_dir,
            "work_dir_resolved": str(work_dir),
            "run_root": str(run_root),
            "tree_dir": str(tree_dir),
            "program_ref": run.program_ref,
            "agents_dir_base": str(entry.parent),
            "user_prompt_path": blob["user_prompt_path"],
        },
        sizes={
            "repo.bundle": len(files["workspace/repo.bundle"]),
            "work_dir": _dir_bytes(work_dir),
            "scopes": _dir_bytes(tree_dir.parent),
        },
    )


def _export_hits(export: _Export) -> set[str]:
    """(a) 证据：导出里指向 A 侧路径的全部位置（记录切片的各列 + 三个工作区 JSON）。"""
    payloads: dict[str, Any] = {**export.workspace_json}
    for table, rows in export.tables.items():
        for row in rows:
            payloads.update(_row_payloads(table, row))
    return _hits(payloads, _a_side_prefixes(export))


def _a_side_prefixes(export: _Export) -> tuple[str, ...]:
    """A 侧三类路径前缀：工作目录、run 根、仓内 skills（program_ref 与 agents 都在其下）。"""
    return (export.origins["work_dir_resolved"], export.origins["run_root"], str(x0.SKILLS_DIR))


def _restored_hits(env: GraphRunPlaneEnv, run_id: str, export: _Export) -> set[str]:
    """恢复后记录与工作区文件里仍指向 A 侧路径的位置（run 事件是历史数据，不在内）。"""
    db, root = env.store.db_path, f"{run_id}-root"
    payloads: dict[str, Any] = {}
    for table, where, params in (
        ("runs", "run_id = ?", (run_id,)),
        ("run_driver_state", "run_id = ?", (run_id,)),
        ("scopes", "root_scope_id = ?", (root,)),
        ("scope_checkpoints", "parent_scope_id = ? OR scope_id = ?", (root, root)),
    ):
        for row in _rows(db, f"SELECT * FROM {table} WHERE {where}", params):
            payloads.update(_row_payloads(table, row))
    work_dir = Path(
        _rows(db, "SELECT work_dir FROM runs WHERE run_id = ?", (run_id,))[0]["work_dir"]
    )
    for rel in (".workflow/status.json", f".workflow-controller/scopes/{run_id}/tree-config.json"):
        payloads[rel] = _read_json(work_dir / rel)
    return _hits(payloads, _a_side_prefixes(export))


# ── 恢复（产品：RunRestoreService，经协调器公开面）────────────────


async def _restore(
    env: GraphRunPlaneEnv, export: _Export, dest: Path
) -> tuple[str, Path, dict[str, str]]:
    """§8.3 全五步的产品入口 ``RunCoordinator.restore_run``。

    返回 (新 run_id, 新 work_dir, 重定位后的六个路径事实)——最后一个是记录与快照里应出现的新值，
    供各处断言；恢复后 run 停在暂停态、驱动已重建。
    """
    result = await env.coord.restore_run(export.archive, work_dir=str(dest))
    run = await env.store.get(result.run_id)
    snapshot = await env.coord.load_driver_snapshot(run.run_id)
    assert run.status == "paused"
    run_root = env.coord.run_data_root(run.run_id)
    return (
        run.run_id,
        Path(run.work_dir),
        {
            "work_dir": run.work_dir,
            "work_dir_resolved": run.work_dir,
            "run_root": str(run_root),
            "tree_dir": str(Path(run.work_dir) / ".workflow-controller" / "scopes" / run.run_id),
            "program_ref": run.program_ref,
            "agents_dir_base": snapshot["agents_dir_base"],
            "user_prompt_path": snapshot["user_prompt_path"],
        },
    )


async def _emulate_republish(env: GraphRunPlaneEnv, run_id: str) -> None:
    """(g)(ii) 的反例演示：产品恢复只采用"重写三键"。这里把已恢复的 status.json 从集成线上摘掉
    （删文件并提交），再让 graph 重建驱动时重新发布——复现 B0 实验里"删除后由 graph 重新发布"
    的终局：值正确，但文件未跟踪。"""
    run = await env.store.get(run_id)
    work_dir = Path(run.work_dir)
    repo = WorkspaceRepository(work_dir, run_id)
    (work_dir / ".workflow" / "status.json").unlink()
    for args in (
        ["add", "-A", "--force", "--", ".workflow/status.json"],
        ["commit", "--quiet", "--message", "emulate: untrack workflow status"],
    ):
        await run_git(args, git_dir=repo.repo_dir, work_tree=work_dir, cwd=work_dir)
    # 内存实例优先：先清掉注册表里的实例，restore_driver 才会按快照重建并重新发布
    getattr(env.plugin, "_drivers").pop(run_id, None)
    env.plugin.restore_driver(run, await env.coord.load_driver_snapshot(run_id))


async def _probe_rollback(env: GraphRunPlaneEnv, run_id: str) -> dict[str, Any]:
    """对已集成的 write-design 请求回滚并等收尾（根检出干净才会走到集成线回退）。"""
    epoch = env.node_info(run_id, "write-design")["workspace_scope_epoch"]
    await env.coord.request_driver_op(
        run_id,
        "rollback_nodes",
        {
            "client_op_id": "probe-root-clean",
            "targets": [{"node_id": "write-design", "expected_epoch": epoch}],
            "expected_root_epoch": await x0._root_epoch(env, run_id),
        },
    )
    return await _await_operation(env, run_id, "probe-root-clean")


def _node_facts(nodes: dict[str, Any]) -> dict[str, tuple]:
    """节点态可比切片（状态、代次、尝试数、作用域标识）。恢复语义：GraphState 构造时把快照里的
    running 落成 stopped 断点（与原地 boot 恢复相同），比较前归一。"""
    return {
        n: (
            "stopped" if i["status"] == "running" else i["status"],
            i["gen"],
            i["attempts"],
            i["workspace_scope_id"],
        )
        for n, i in nodes.items()
    }


async def _await_completed(env: GraphRunPlaneEnv, run_id: str) -> None:
    """等 run 完成并核对全部节点 passed。"""
    run = await await_run_status(env, run_id, {"completed", "failed"}, timeout_s=_TIMEOUT_S)
    assert run.status == "completed", x0._node_status(env, run_id)


# ── 实验（产品代码复现）─────────────────────────────────────────


async def test_restore_resume_completes(tmp_path: Path) -> None:
    """删 → 空实例恢复 → 续跑完成：(a) 路径清单、(b) 成员列表与实例状态、(d) 体量、(e) 记录残留、
    (f) $SKILLS、(g) status.json 两种处理。"""
    a = _env(tmp_path / "a")
    export = await _export_state(a, await _paused_at_cp1_gate(a), tmp_path / "state")

    # (a) 设计稿 §8.4 八处：驱动快照里每个节点的作用域工作区路径（第 3 处）也要改写
    hits = _export_hits(export)
    assert hits == _PATH_FIELDS, "\n".join(sorted(hits ^ _PATH_FIELDS))
    # (d) 体量
    sizes = export.sizes
    print(
        f"\n[B0 (d)] repo.bundle={sizes['repo.bundle']} work_dir={sizes['work_dir']} scopes={sizes['scopes']}"
    )
    assert sizes["repo.bundle"] < sizes["work_dir"]

    await a.coord.delete_run(export.run_id)
    # (e) delete_run 连删 scopes / scope_checkpoints（B1 补齐；导出须先于删除取齐两表）
    residual = _rows(
        a.store.db_path,
        "SELECT (SELECT COUNT(*) FROM scopes WHERE root_scope_id = ?) AS scopes,"
        " (SELECT COUNT(*) FROM scope_checkpoints WHERE root_scope_id = ?) AS checkpoints",
        (f"{export.run_id}-root",) * 2,
    )[0]
    assert residual == {"scopes": 0, "checkpoints": 0}

    # (g)(i) 产品恢复（三键重写）：恢复后根检出干净
    b = _env(tmp_path / "b")
    new_id, work_root, relocated = await _restore(b, export, tmp_path / "b" / "wd")
    assert await _root_clean(work_root, new_id)
    # (a) 八处全部落在新路径，记录与工作区文件里没有 A 侧路径
    run, driver = await b.store.get(new_id), b.driver_of(new_id)
    run_root = b.coord.run_data_root(new_id)
    snapshot = await b.coord.load_driver_snapshot(new_id)
    exported_state = json.loads(export.tables["run_driver_state"][0]["blob"])["state"]
    assert (run.status, run.labels["parent_run_id"], run.labels["origin"]) == (
        "paused",
        export.run_id,
        "restored",
    )
    assert (run.work_dir, run.program_ref) == (
        str(work_root),
        f"{run_root}/definition/mini-registry-invoke/workflows/{x0.ENTRY.name}",
    )
    assert {k: snapshot[k] for k in ("work_dir", "agents_dir_base", "user_prompt_path")} == {
        k: relocated[k] for k in ("work_dir", "agents_dir_base", "user_prompt_path")
    }
    # agents_dir_base 是相对 agents_dir 的解析基准：随 program_ref 的目录走，agents 才解析到 <run 根>/agents
    assert (driver.agents_dir, driver.yaml_path) == (
        run_root / "agents",
        run_root / "program" / x0.ENTRY.name,
    )
    cp1_scope = Path(exported_state["nodes"]["cp1-hold"]["workspace_path"]).name
    assert snapshot["state"]["nodes"]["cp1-hold"]["workspace_path"] == (
        f"{relocated['tree_dir']}/workspaces/{cp1_scope}"
    )
    scopes = await b.coord.list_run_scopes(new_id)
    assert [s["scope_id"] for s in scopes] == [
        r["scope_id"].replace(export.run_id, new_id) for r in export.tables["scopes"]
    ]
    assert all(s["parent_scope_id"] in (None, f"{new_id}-root") for s in scopes)
    assert all(s["workspace_ref"].startswith(str(work_root)) for s in scopes if s["workspace_ref"])
    checkpoints = await b.coord.list_run_checkpoints(new_id)
    assert [c["checkpoint_id"] for c in checkpoints] == [
        r["checkpoint_id"].replace(export.run_id, new_id)
        for r in export.tables["scope_checkpoints"]
    ]
    assert _restored_hits(b, new_id, export) == set()

    # (b) recover() 接受导入的成员列表与子图实例状态。恢复语义：GraphState 构造时把快照里的
    # running 落成 stopped 断点（与原地 boot 恢复相同），其余字段逐一相同
    live = driver.state.snapshot()
    assert (live["gen_high_water"], live["retired_instances"]) == (
        exported_state["gen_high_water"],
        exported_state["retired_instances"],
    )
    assert _node_facts(live["nodes"]) == _node_facts(exported_state["nodes"])
    assert await b.coord.list_run_sessions(new_id) == []  # 纯 bash 工作流无成员

    # (e) 同一实例二次恢复不再撞主键（B1：scope_checkpoints 复合主键按树根限定）：纯 bash 工作流
    # 无成员会话，第二个新 run_id 导入成功，两棵树各持全部检查点行、checkpoint_id 的值不变
    other, _, _ = await _restore(b, export, tmp_path / "b" / "wd-other")
    assert _rows(b.store.db_path, "SELECT COUNT(*) AS n FROM runs")[0]["n"] == 2  # 同实例两个 run
    expected_ids = [
        r["checkpoint_id"].replace(export.run_id, new_id)
        for r in export.tables["scope_checkpoints"]
    ]
    assert [c["checkpoint_id"] for c in await b.coord.list_run_checkpoints(new_id)] == expected_ids
    assert [c["checkpoint_id"] for c in await b.coord.list_run_checkpoints(other)] == [
        r["checkpoint_id"].replace(export.run_id, other) for r in export.tables["scope_checkpoints"]
    ]

    # 放行 CP1 → 续跑完成；(f) $SKILLS 落在 <run 根>/definition
    x0._release_cp2(work_root)
    await b.coord.resume_run(new_id)
    await _await_completed(b, new_id)
    assert all(
        b.node_info(new_id, n)["status"] == "passed" for n in (*x0.MAIN_NODES, *x0._branch_nodes(3))
    )
    await _assert_skills_relocated(b, new_id, work_root)

    # (g)(ii) 删除后由 graph 重新发布：值正确，但根检出不干净，回滚被拒
    c = _env(tmp_path / "c")
    republished, republished_root, _ = await _restore(c, export, tmp_path / "c" / "wd")
    await _emulate_republish(c, republished)
    status = _read_json(republished_root / ".workflow" / "status.json")
    assert (status["workflow"], await _root_clean(republished_root, republished)) == (
        (await c.store.get(republished)).program_ref,
        False,
    )
    probe = await _probe_rollback(c, republished)
    assert (probe["phase"], "未提交变化" in probe["error"]) == ("failed", True), probe


async def test_restore_rollback_matches_baseline(tmp_path: Path) -> None:
    """(c) 同一份导出再恢复一次 → 续跑至 gen-branches → 暂停 → 回滚 → 改设计 → 续跑，dist/ 与
    X0 自测的原地回滚逐文件一致；(g)(i) 下回滚不被拒；(b) 回滚后的暂停态再导出、再恢复也能续跑。"""
    baseline_root = tmp_path / "baseline"
    await x0.test_in_place_rollback_rebuilds_branches_with_edited_design(
        baseline_root
    )  # X0 自测第 2 条
    baseline = _comparable_dist(baseline_root / "wd")
    assert len(baseline) == 9  # 13 个交付文件减去含绝对路径 / Python 版本的 4 个

    a = _env(tmp_path / "a")
    export = await _export_state(a, await _paused_at_cp1_gate(a), tmp_path / "state")
    await a.coord.delete_run(export.run_id)
    b = _env(tmp_path / "b")
    run_id, work_root, _ = await _restore(b, export, tmp_path / "b" / "wd")
    x0._release_cp2(work_root)
    await b.coord.resume_run(run_id)

    def gen_passed() -> bool:
        return b.node_info(run_id, "gen-branches")["status"] == "passed"

    await x0._wait_until(
        lambda: gen_passed() or x0._terminated(b, run_id),
        f"gen-branches 未通过：{(await b.store.get(run_id)).status}：{x0._node_status(b, run_id)}",
    )
    assert gen_passed(), x0._node_status(b, run_id)
    await b.coord.pause_run(run_id)
    await await_run_status(b, run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    assert await _root_clean(work_root, run_id)  # (g)(i)：根检出干净，回滚不被拒

    root_epoch = await x0._root_epoch(b, run_id)
    receipt = await x0._rollback_to_cp1_gate(b, run_id, root_epoch)
    assert (receipt["phase"], receipt["new_gen"], receipt["new_root_epoch"]) == (
        "succeeded",
        1,
        root_epoch + 1,
    ), receipt
    assert set(receipt["discarded"]["gen-branches"]) == set(x0._branch_nodes(3))

    # (b) 回滚后的暂停态再导出一次：导入的 gen_high_water / retired_instances 被接受，
    # 空实例上改设计、放行、续跑，产物与基线相同
    after = await _export_state(b, run_id, tmp_path / "state-after-rollback")
    c = _env(tmp_path / "c")
    rid2, root2, _ = await _restore(c, after, tmp_path / "c" / "wd")
    live2 = c.driver_of(rid2).state.snapshot()
    assert (
        live2["gen_high_water"],
        {"cp1-hold#0", "gen-branches#0"} <= set(live2["retired_instances"]),
    ) == (1, True)
    _edit_branch_count(root2, 2)
    x0._release_cp2(root2)
    await c.coord.resume_run(rid2)
    await _await_completed(c, rid2)
    assert _comparable_dist(root2) == baseline

    _edit_branch_count(work_root, 2)
    await b.coord.resume_run(run_id)
    await _await_completed(b, run_id)

    assert _comparable_dist(work_root) == baseline
    live = b.driver_of(run_id).state.snapshot()
    assert {"cp1-hold#0", "gen-branches#0"} <= set(live["retired_instances"])
    assert "gen-branches:build-branch-b2" not in live["nodes"]
    assert all(b.node_info(run_id, n)["gen"] == 1 for n in x0.ROLLBACK_TARGETS)
    await _assert_skills_relocated(b, run_id, work_root)
