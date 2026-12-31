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

"""B3：恢复服务的 run 平面端到端——B0 序列经产品代码复现。

载体是 X0 的 mini-registry 工作流：跑到 write-design 通过、cp1-hold 停在闸门上时暂停 → B2
导出 with_state → delete_run → ``RunCoordinator.restore_run``（设计稿 §8.3 五步）→ 断言暂停态、
labels、``/state`` 一致、八处路径全部改写（``contains`` 扫描记录与工作区文件里所有指向 A 侧
路径的字符串位置）、``$SKILLS`` 落 ``definition/``、根检出干净 → 放行 → ``resume`` 完成 →
``dist/`` 与 X0 基线一致；再从同一归档恢复一次 → 续跑到 gen-branches → 回滚 → 改设计 →
``resume`` → ``dist/`` 与 X0 回滚基线一致。负例各自一例：版本门零写入、篡改、tar 条目、
会话冲突、脏目录、目录被占用、失败后重试收敛；``rebase_snapshot`` 不改入参。
"""

from __future__ import annotations

import copy
import hashlib
import io
import json
import re
import shutil
import sqlite3
import tarfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
import yaml

from workflow_controller.core.run_restore import (
    RestoreIncompatibleError,
    RestoreWorkdirError,
)
from workflow_controller.core.run_state_export import WORKSPACE_FORMAT_VERSION
from workflow_controller.core.runs import SCHEMA_VERSION, RestoreConflictError
from workflow_controller.core.workspace.integration import IntegrationCoordinator
from workflow_controller.core.workspace.manifest import WorkspaceManifest
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    WorkspaceRepository,
    run_git,
)
from workflow_controller.plugins.graph.plugin import GraphDriverFactory
from workflow_controller.store.event_store import EventStore

from . import test_mini_registry_baseline as x0
from .run_plane_helpers import GraphRunPlaneEnv, await_run_status

if TYPE_CHECKING:
    from collections.abc import Sequence

_TIMEOUT_S = 240.0
_STATE = "state.tar.gz"
_SKILL_DIRS = frozenset(
    ("mini-blackbox-tester", "mini-build-system", "mini-design-template", "mini-registry-invoke")
)
_ENTRY_SKILL_DIR = "mini-registry-invoke/workflows"
# 比对 dist/ 时排除含绝对路径或本机 Python 版本的文件（X0 README 列明的预期跨机差异）
_NON_PORTABLE_DIST = re.compile(r"(env\.json|op/build\.json|op/branches/.*\.json)$")
# contains 扫描面：恢复后不得再含 A 侧路径的记录列（run_events 是历史数据、labels.restore_paths
# 按设计保留原值作诊断，二者不在内）
# 每项：(表, WHERE, 参数种类, 列限定或 None = 全部)
_RUN, _ROOT = "run_id", "root"
_MEMBERS = "SELECT session_id FROM run_sessions WHERE run_id = ?"
_SCAN_TABLES = (
    ("runs", "run_id = ?", (_RUN,), ("work_dir", "program_ref")),
    ("run_sessions", "run_id = ?", (_RUN,), None),
    ("run_driver_state", "run_id = ?", (_RUN,), ("blob", "projection")),
    ("run_driver_snapshots", "run_id = ?", (_RUN,), None),
    (
        "handoff_relations",
        f"from_session_id IN ({_MEMBERS}) OR to_session_id IN ({_MEMBERS})",
        (_RUN, _RUN),
        None,
    ),
    ("scopes", "root_scope_id = ?", (_ROOT,), None),
    ("scope_checkpoints", "root_scope_id = ?", (_ROOT,), None),
    ("sessions", f"id IN ({_MEMBERS})", (_RUN,), ("config_json",)),
)
_JSON_COLUMNS = {
    "run_driver_state": ("blob", "projection"),
    "run_driver_snapshots": ("blob",),
    "sessions": ("config_json",),
}


# ── 小工具 ──────────────────────────────────────────────────────


def _env(path: Path, **kwargs: Any) -> GraphRunPlaneEnv:
    """在给定目录装配 run 平面（空实例 = 新 RunStore、新 runs 根、新 work_dir）。"""
    path.mkdir(parents=True, exist_ok=True)
    return GraphRunPlaneEnv(path, **kwargs)


def _read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _rows(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """只读连接直读记录库（核对用）。"""
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _table_counts(db_path: Path) -> dict[str, int]:
    """各表行数（零写入的比对基准）。"""
    names = [
        r["name"] for r in _rows(db_path, "SELECT name FROM sqlite_master WHERE type = 'table'")
    ]
    return {name: _rows(db_path, f'SELECT COUNT(*) AS n FROM "{name}"')[0]["n"] for name in names}


async def _git(repo: WorkspaceRepository, *args: str) -> str:
    """测试侧直调私有仓 git（经内核出口 run_git）。"""
    return (await run_git(list(args), git_dir=repo.repo_dir)).decode().strip()


def _read_state(path: Path) -> dict[str, bytes]:
    """读出 state.tar.gz 的逐文件字节。"""
    with tarfile.open(path, "r:gz") as tf:
        return {m.name: tf.extractfile(m).read() for m in tf.getmembers() if m.isfile()}


def _write_state(
    path: Path, files: dict[str, bytes], *, extra: Sequence[tuple[tarfile.TarInfo, bytes]] = ()
) -> Path:
    """按给定文件重打一个 state.tar.gz（可附加条目：安全负例用）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(path, "w:gz") as tf:
        for name in sorted(files):
            info = tarfile.TarInfo(name)
            info.size = len(files[name])
            tf.addfile(info, io.BytesIO(files[name]))
        for info, data in extra:
            tf.addfile(info, io.BytesIO(data) if data else None)
    return path


def _with_manifest(files: dict[str, bytes], **changes: Any) -> dict[str, bytes]:
    """改写清单的顶层键（文件集不变）。"""
    manifest = {**json.loads(files["manifest.json"]), **changes}
    return {**files, "manifest.json": json.dumps(manifest).encode()}


def _with_file(files: dict[str, bytes], name: str, data: bytes) -> dict[str, bytes]:
    """替换一个归档文件，并同步清单里它的 sha256 / bytes（摘要门照过，内容确已变）。"""
    manifest = json.loads(files["manifest.json"])
    manifest["files"] = [
        {**entry, "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
        if entry["path"] == name
        else entry
        for entry in manifest["files"]
    ]
    return {**files, name: data, "manifest.json": json.dumps(manifest).encode()}


def _with_blob(files: dict[str, bytes], mutate: Any) -> dict[str, bytes]:
    """就地改写记录切片里的驱动快照（mutate(blob)），同步清单里 ledger.json 的摘要。"""
    ledger = json.loads(files["ledger.json"])
    blob = json.loads(ledger["driver_state"]["blob"])
    mutate(blob)
    ledger["driver_state"]["blob"] = json.dumps(blob)
    return _with_file(files, "ledger.json", json.dumps(ledger).encode())


def _member(name: str, *, symlink_to: str | None = None) -> tuple[tarfile.TarInfo, bytes]:
    """一个 tar 条目：普通文件或软链。"""
    info = tarfile.TarInfo(name)
    if symlink_to is not None:
        info.type, info.linkname = tarfile.SYMTYPE, symlink_to
        return info, b""
    info.size = 1
    return info, b"x"


def _contains_hits(obj: Any, needles: tuple[str, ...], trail: str = "$") -> list[str]:
    """递归列出 JSON 里包含任一 needle 的字符串位置（contains，不只前缀）。"""
    if isinstance(obj, dict):
        return [h for k, v in obj.items() for h in _contains_hits(v, needles, f"{trail}.{k}")]
    if isinstance(obj, list):
        return [h for i, v in enumerate(obj) for h in _contains_hits(v, needles, f"{trail}[{i}]")]
    if isinstance(obj, str):
        return [trail] if any(needle in obj for needle in needles) else []
    return []


async def _a_side_paths(env: GraphRunPlaneEnv, run_id: str) -> tuple[str, ...]:
    """A 侧路径事实：工作目录、run 根、仓内夹具（skills 与 agents 都在其下）。"""
    run = await env.store.get(run_id)
    return (
        str(Path(run.work_dir).resolve()),
        str(env.coord.run_data_root(run_id)),
        str(x0.REPO_ROOT / "examples" / "mini-registry"),
    )


def _record_payloads(env: GraphRunPlaneEnv, run_id: str) -> dict[str, Any]:
    """{表.列[...]: 值}：扫描面上各表的字符串列（JSON 列解析后展开）。"""
    payloads: dict[str, Any] = {}
    values = {_RUN: run_id, _ROOT: f"{run_id}-root"}
    for table, where, kinds, columns in _SCAN_TABLES:
        params = tuple(values[kind] for kind in kinds)
        json_cols = _JSON_COLUMNS.get(table, ())
        for row in _rows(env.store.db_path, f"SELECT * FROM {table} WHERE {where}", params):
            for column, value in row.items():
                if not isinstance(value, str) or (columns is not None and column not in columns):
                    continue
                tagged = f"{table}.{column}{'$' if column in json_cols else ''}"
                payloads[tagged] = json.loads(value) if column in json_cols else value
    return payloads


async def _restored_hits(env: GraphRunPlaneEnv, run_id: str, needles: tuple[str, ...]) -> set[str]:
    """恢复后记录库与工作区文件里仍含 needles（contains）的字符串位置。"""
    payloads = {**_record_payloads(env, run_id), **(await _workspace_payloads(env, run_id))}
    return {
        h for trail, payload in payloads.items() for h in _contains_hits(payload, needles, trail)
    }


async def _workspace_payloads(env: GraphRunPlaneEnv, run_id: str) -> dict[str, Any]:
    """工作区里的三个文件：status.json（§8.4 第 7 处）与树目录簿记两件（第 6 处在 tree-config）。"""
    run = await env.store.get(run_id)
    work_root = Path(run.work_dir)
    tree_dir = work_root / ".workflow-controller" / "scopes" / run_id
    candidates = {
        ".workflow/status.json": work_root / ".workflow" / "status.json",
        "tree-config.json": tree_dir / "tree-config.json",
        "oplog.json": tree_dir / "oplog.json",
    }
    return {name: _read_json(path) for name, path in candidates.items() if path.is_file()}


async def _root_clean(work_root: Path, run_id: str) -> bool:
    """回滚受理面的"根检出干净"判据原样调用（manager._require_root_checkout_clean 用的谓词）。"""
    coordinator = IntegrationCoordinator(WorkspaceRepository(work_root, tree_id=run_id))
    return await coordinator.root_status_clean(
        work_root, WorkspaceManifest().git_line_commit_exclude_specs()
    )


def _comparable_dist(work_root: Path) -> dict[str, str]:
    """dist/ 可跨机比对的文件 sha256（排除 manifest.json 与含绝对路径 / Python 版本的文件）。"""
    dist = work_root / "dist"
    return {
        p.relative_to(dist).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(dist.rglob("*"))
        if p.is_file()
        and p.name != "manifest.json"
        and not _NON_PORTABLE_DIST.search(str(p.relative_to(dist)))
    }


def _state_facts(view: dict[str, Any]) -> dict[str, tuple]:
    """/state 的节点可比切片（状态、代次、尝试数）。恢复语义：GraphState 构造时把快照里的
    running 落成 stopped 断点（与原地 boot 恢复相同），比较前归一。"""
    return {
        n["id"]: ("stopped" if n["status"] == "running" else n["status"], n["gen"], n["attempts"])
        for n in view["driver"]["nodes"]
    }


def _edit_branch_count(work_root: Path, count: int) -> None:
    """评审者改设计：两份设计文件一起改（CP1 / CP3 校验器要求它们自洽）。"""
    design_path = work_root / "design" / "design.json"
    design = _read_json(design_path)
    design["branch_count"] = count
    design_path.write_text(json.dumps(design, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    doc_path = work_root / "design" / "DESIGN.md"
    doc_path.write_text(
        doc_path.read_text(encoding="utf-8").replace("branch_count = 3", f"branch_count = {count}"),
        encoding="utf-8",
    )


async def _await_completed(env: GraphRunPlaneEnv, run_id: str) -> None:
    """等 run 完成并核对全部节点 passed。"""
    run = await await_run_status(env, run_id, {"completed", "failed"}, timeout_s=_TIMEOUT_S)
    assert run.status == "completed", x0._node_status(env, run_id)


async def _paused_at_gate(env: GraphRunPlaneEnv) -> str:
    """跑到 write-design 通过、cp1-hold 停在闸门上后暂停，返回 run_id。"""
    run_id = await x0._start(env)
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    assert env.node_info(run_id, "write-design")["status"] == "passed"
    return run_id


async def _export(env: GraphRunPlaneEnv, run_id: str, dest: Path) -> Path:
    """B2 导出 with_state，把 state.tar.gz 挪到 run 根之外（delete_run 会删 run 根）。"""
    result = await env.coord.export_run(run_id, with_state=True)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(Path(result["path"], _STATE), dest)
    return dest


async def _assert_skills_relocated(env: GraphRunPlaneEnv, run_id: str, work_root: Path) -> None:
    """续跑后 $SKILLS 落在 <run 根>/definition，历史产物 env.json 仍是 A 侧路径。"""
    definition = str(env.coord.run_data_root(run_id) / "definition")
    assert _read_json(work_root / "op" / "build.json")["skills_root"].startswith(definition)
    assert _read_json(work_root / "env.json")["skills_root"] == str(x0.SKILLS_DIR.resolve())


def _journal(runs_root: Path) -> list[dict[str, Any]]:
    path = runs_root / ".restore-journal.jsonl"
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


# ── B0 序列经产品代码 ────────────────────────────────────────────


async def test_restore_resume_and_rollback_match_in_place_baselines(tmp_path: Path) -> None:
    """删 → 恢复 → 续跑完成 → 同一归档再恢复 → 续跑 → 回滚 → 改设计 → 续跑：产物与 X0 的两条
    基线逐文件一致；恢复后的 run 为暂停态、labels 正确、/state 一致、八处路径全部改写。"""
    full_root, rollback_root = tmp_path / "baseline-full", tmp_path / "baseline-rollback"
    await x0.test_full_run_resolves_skills_and_delivers_deterministically(full_root)
    await x0.test_in_place_rollback_rebuilds_branches_with_edited_design(rollback_root)
    full_baseline = _comparable_dist(full_root / "first" / "wd")
    rollback_baseline = _comparable_dist(rollback_root / "wd")
    # 含绝对路径 / Python 版本的文件排除后：全程 15 − 5、回滚（branch_count 2）13 − 4
    assert (len(full_baseline), len(rollback_baseline)) == (10, 9)

    a = _env(tmp_path / "a")
    run_id = await _paused_at_gate(a)
    a_run = await a.store.get(run_id)
    state_before = await a.coord.run_state(run_id)
    state = await _export(a, run_id, tmp_path / "state" / _STATE)
    files = _read_state(state)
    ledger = json.loads(files["ledger.json"])
    blob = json.loads(ledger["driver_state"]["blob"])
    a_paths = await _a_side_paths(a, run_id)
    a_run_root = a.coord.run_data_root(run_id)
    await a.coord.delete_run(run_id)

    # ── 换机等价：新 RunStore + 新 runs 根 + 新 work_dir ───────────────
    b = _env(tmp_path / "b")
    work_root = (tmp_path / "b" / "wd").resolve()
    result = await b.coord.restore_run(state, work_dir=str(work_root))
    new_id = result.run_id
    assert (result.parent_run_id, result.work_dir, result.warnings) == (
        run_id,
        str(work_root),
        ("environment_unverified",),
    )
    run, driver = await b.store.get(new_id), b.driver_of(new_id)
    run_root = b.coord.run_data_root(new_id)
    snapshot = await b.coord.load_driver_snapshot(new_id)
    assert (run.status, run.labels["parent_run_id"], run.labels["origin"]) == (
        "paused",
        run_id,
        "restored",
    )
    assert run.labels["parent_state_id"] == hashlib.sha256(state.read_bytes()).hexdigest()
    assert json.loads(run.labels["restore_paths"]) == {
        "work_dir": a_run.work_dir,
        "program_ref": a_run.program_ref,
        "run_root": str(a_run_root),
    }
    # /state 的节点、代次、尝试与导出前一致；投影里的 work_dir 已是新路径
    state_after = await b.coord.run_state(new_id)
    assert _state_facts(state_after) == _state_facts(state_before)
    assert state_after["driver"]["work_dir"] == str(work_root)
    # 子图实例状态（gen_high_water / retired_instances）被接受
    live = driver.state.snapshot()
    assert (live["gen_high_water"], live["retired_instances"]) == (
        blob["state"]["gen_high_water"],
        blob["state"]["retired_instances"],
    )

    # ── 八处路径逐处断言（设计稿 §8.4）──────────────────────────────
    entry = f"{run_root}/definition/{_ENTRY_SKILL_DIR}/{x0.ENTRY.name}"
    prompt = f"{work_root}/.workflow/{new_id}/user_prompt.md"
    scopes_dir = work_root / ".workflow-controller" / "scopes" / new_id
    # 1 runs.work_dir / program_ref
    assert (run.work_dir, run.program_ref) == (str(work_root), entry)
    # 2 快照四个顶层键；agents_dir_base 随 program_ref 的目录走，agents 才解析到 <run 根>/agents
    assert {
        k: snapshot[k] for k in ("yaml_path", "work_dir", "agents_dir_base", "user_prompt_path")
    } == {
        "yaml_path": f"{run_root}/program/{x0.ENTRY.name}",
        "work_dir": str(work_root),
        "agents_dir_base": str(Path(entry).parent),
        "user_prompt_path": prompt,
    }
    assert (driver.agents_dir, driver.yaml_path) == (
        run_root / "agents",
        run_root / "program" / x0.ENTRY.name,
    )
    # 3 节点作用域工作区路径（活动实例与已退役实例同理）
    for group in ("nodes", "retired_instances"):
        for node_id, info in blob["state"][group].items():
            new_info = snapshot["state"][group][node_id]
            if info.get("workspace_path"):
                assert (
                    new_info["workspace_path"]
                    == f"{scopes_dir}/workspaces/{Path(info['workspace_path']).name}"
                )
            else:
                assert new_info.get("workspace_path") is None
    # 4 sessions.config_json.cwd：纯 bash 工作流无成员，由会话冲突用例覆盖
    # 5 scopes：标识换 <新 run_id>-root，工作区引用落在新路径；检查点标识只换 run 标识
    scopes = await b.coord.list_run_scopes(new_id)
    assert [s["scope_id"] for s in scopes] == [
        r["scope_id"].replace(run_id, new_id) for r in ledger["scopes"]
    ]
    assert all(s["parent_scope_id"] in (None, f"{new_id}-root") for s in scopes)
    assert all(
        s["workspace_ref"] is None or s["workspace_ref"].startswith(str(work_root)) for s in scopes
    )
    checkpoints = await b.coord.list_run_checkpoints(new_id)
    assert [c["checkpoint_id"] for c in checkpoints] == [
        r["checkpoint_id"].replace(run_id, new_id) for r in ledger["scope_checkpoints"]
    ]
    # 6 tree-config.json.root_dir 与驱动携带的 work_dir 字符串相等
    assert _read_json(scopes_dir / "tree-config.json")["root_dir"] == snapshot["work_dir"]
    # 7 status.json 三键 = 驱动将要发布的值（重写而非删除重发：根检出保持干净）
    status = _read_json(work_root / ".workflow" / "status.json")
    assert {k: status[k] for k in ("workflow", "work_dir", "user_prompt")} == {
        "workflow": entry,
        "work_dir": str(work_root),
        "user_prompt": prompt,
    }
    # 8 新 user_prompt.md 在位且与归档一致，旧的（目录名嵌旧 run_id）已删
    assert Path(prompt).read_bytes() == files["user_prompt.md"]
    assert not (work_root / ".workflow" / run_id).exists()

    # contains 扫描：记录库八张表与工作区三个文件里没有 A 侧路径
    hits = await _restored_hits(b, new_id, a_paths)
    assert hits == set(), "\n".join(sorted(hits))

    # 物化：$SKILLS 根（4 个 skill 目录）、agents、program 在 run 根；根检出干净；集成线落账
    assert {p.name for p in (run_root / "definition").iterdir()} == _SKILL_DIRS
    assert (run_root / "agents" / "mini-architect.md").is_file()
    assert (run_root / "program" / x0.ENTRY.name).is_file()
    assert await _root_clean(work_root, new_id)
    repo = WorkspaceRepository(work_root, new_id)
    assert (
        await _git(repo, "log", "-1", "--pretty=%s", ROOT_INTEGRATION_REF)
        == "restore: rebind workflow status"
    )
    # 活动作用域 cp1-hold 的 worktree 已重建（分支在、WIP 引用在）
    cp1_workspace = Path(snapshot["state"]["nodes"]["cp1-hold"]["workspace_path"])
    assert cp1_workspace.is_dir() and (cp1_workspace / ".git").is_file()
    assert await repo.resolve_ref(f"refs/archive/{cp1_workspace.name}/wip") is not None
    # journal 记了这次尝试（审计）
    assert [
        (e["new_run_id"], e["run_root"], e["work_dir"]) for e in _journal(b.coord.runs_data_root())
    ] == [(new_id, str(run_root), str(work_root))]

    # 放行 CP1 → 续跑完成；$SKILLS 落在 <run 根>/definition；dist/ 与 X0 全程基线一致
    x0._release_cp2(work_root)
    await b.coord.resume_run(new_id)
    await _await_completed(b, new_id)
    assert all(
        b.node_info(new_id, n)["status"] == "passed" for n in (*x0.MAIN_NODES, *x0._branch_nodes(3))
    )
    await _assert_skills_relocated(b, new_id, work_root)
    assert _comparable_dist(work_root) == full_baseline

    # ── 同一归档再恢复一次（同实例不撞主键）→ 续跑 → 回滚 → 改设计 → 续跑 ──
    work_root2 = (tmp_path / "b" / "wd2").resolve()
    second = await b.coord.restore_run(state, work_dir=str(work_root2))
    assert second.run_id != new_id
    x0._release_cp2(work_root2)
    await b.coord.resume_run(second.run_id)

    def gen_passed() -> bool:
        return b.node_info(second.run_id, "gen-branches")["status"] == "passed"

    await x0._wait_until(
        lambda: gen_passed() or x0._terminated(b, second.run_id),
        f"gen-branches 未通过：{x0._node_status(b, second.run_id)}",
    )
    assert gen_passed(), x0._node_status(b, second.run_id)
    await b.coord.pause_run(second.run_id)
    await await_run_status(b, second.run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    assert await _root_clean(work_root2, second.run_id)  # 根检出干净，回滚不被拒
    root_epoch = await x0._root_epoch(b, second.run_id)
    receipt = await x0._rollback_to_cp1_gate(b, second.run_id, root_epoch)
    assert (receipt["phase"], receipt["new_gen"], receipt["new_root_epoch"]) == (
        "succeeded",
        1,
        root_epoch + 1,
    ), receipt
    assert set(receipt["discarded"]["gen-branches"]) == set(x0._branch_nodes(3))
    _edit_branch_count(work_root2, 2)
    await b.coord.resume_run(second.run_id)
    await _await_completed(b, second.run_id)
    assert _comparable_dist(work_root2) == rollback_baseline
    live2 = b.driver_of(second.run_id).state.snapshot()
    assert {"cp1-hold#0", "gen-branches#0"} <= set(live2["retired_instances"])
    assert "gen-branches:build-branch-b2" not in live2["nodes"]
    await _assert_skills_relocated(b, second.run_id, work_root2)


# ── 负例与边界 ──────────────────────────────────────────────────


async def test_restore_rejects_incompatible_archive_with_zero_write(tmp_path: Path) -> None:
    """版本门、篡改一字节、tar 含 ../绝对路径/越界软链、缺 bundle → RestoreIncompatibleError；
    记录库各表行数不变，runs 根下不留 journal、run 根与暂存目录。"""
    a = _env(tmp_path / "a")
    state = await _export(a, await _paused_at_gate(a), tmp_path / "state" / _STATE)
    files = _read_state(state)
    b = _env(tmp_path / "b")
    await b.store.list_runs()  # 空实例先建 schema，才比对各表行数
    before = _table_counts(b.store.db_path)
    runs_root = b.coord.runs_data_root()
    bad = tmp_path / "bad"

    async def expect(name: str, archive: Path | dict[str, bytes], match: str) -> None:
        path = (
            archive if isinstance(archive, Path) else _write_state(bad / f"{name}{_STATE}", archive)
        )
        with pytest.raises(RestoreIncompatibleError, match=match):
            await b.coord.restore_run(path)

    await expect(
        "version", _with_manifest(files, format_version="kernel-1/graph-1/ws-1"), "format_version"
    )
    # graph 段与归档快照自身的 schema_version 不符（三段与 versions 须逐一相符）
    await expect(
        "graph-segment",
        _with_manifest(
            files,
            format_version=f"kernel-{SCHEMA_VERSION}/graph-2/ws-{WORKSPACE_FORMAT_VERSION}",
            versions={"kernel": SCHEMA_VERSION, "graph": 2, "workspace": WORKSPACE_FORMAT_VERSION},
        ),
        "format_version",
    )
    await expect("schema", _with_manifest(files, consistency="live"), "Schema")
    # ws 段：本 controller 的工作区格式版本不等
    await expect(
        "ws-segment",
        _with_manifest(
            files,
            format_version=f"kernel-{SCHEMA_VERSION}/graph-1/ws-2",
            versions={"kernel": SCHEMA_VERSION, "graph": 1, "workspace": 2},
        ),
        "format_version",
    )
    # graph 段对本机工厂：归档快照 graph-2（三段自洽），本机 graph 工厂是 graph-1
    graph2 = _with_manifest(
        _with_blob(files, lambda blob: blob.update(schema_version=2)),
        format_version=f"kernel-{SCHEMA_VERSION}/graph-2/ws-{WORKSPACE_FORMAT_VERSION}",
        versions={"kernel": SCHEMA_VERSION, "graph": 2, "workspace": WORKSPACE_FORMAT_VERSION},
    )
    await expect("graph-2-on-graph-1", graph2, "驱动快照版本")
    # 驱动快照的 yaml_path 是相对路径：步 1 就拒，不留到步 5 驱动重建才失败
    await expect(
        "relative-yaml-path",
        _with_blob(files, lambda blob: blob.update(yaml_path="program/mini-op-develop.yaml")),
        "绝对路径",
    )
    await expect(
        "missing",
        _write_state(
            bad / "missing" / _STATE,
            {k: v for k, v in files.items() if k != "workspace/repo.bundle"},
        ),
        "归档文件集与清单不符",
    )
    tampered = {
        **files,
        "program/mini-op-develop.yaml": files["program/mini-op-develop.yaml"] + b" ",
    }
    await expect("tampered", tampered, "摘要")
    # gzip 流里翻三个分散位置（len//4、len//2、3*len//4）。单个位置有空操作可能：逐字节实测约 0.36%
    # 的字节翻了解出的内容不变、校验全过——gzip 头的 MTIME/XFL/OS、tar 结束标记后按记录块补齐的零填充
    # 与 gzip 尾、零星的 deflate 填充位——三处同时落进去实际上不会发生。拒绝门随首个有效翻转的落点
    # 为解包报错 / 流被截断成缺文件 / manifest 残缺不过 Schema 之一，任一完整性门都归不兼容（spec §11）
    corrupted = bytearray(state.read_bytes())
    for index in (len(corrupted) // 4, len(corrupted) // 2, 3 * len(corrupted) // 4):
        corrupted[index] ^= 0xFF
    corrupted_path = bad / "corrupted" / _STATE
    corrupted_path.parent.mkdir(parents=True)
    corrupted_path.write_bytes(corrupted)
    await expect("corrupted", corrupted_path, "无法打开或解包|缺失|不符|不过 Schema")
    for name, member, match in (
        ("dotdot", _member("../escape.txt"), r"\.\."),
        ("absolute", _member("/etc/passwd"), "绝对路径"),
        ("symlink", _member("program/evil", symlink_to="../../../../etc/passwd"), "链接"),
    ):
        path = _write_state(bad / name / _STATE, files, extra=[member])
        with pytest.raises(RestoreIncompatibleError, match=match):
            await b.coord.restore_run(path)
    await expect("no-state", tmp_path / "empty", "找不到 state.tar.gz")
    # bundle 的 pack 区翻一字节并同步清单摘要：bundle verify 只核包头照样"okay"，真取一遍
    # （index-pack）才炸——步 1 拒绝（仓操作失败归"归档不可用"），盘上不建树目录
    scopes_dir = tmp_path / "a" / "wd" / ".workflow-controller" / "scopes"
    scopes_before = set(scopes_dir.iterdir())
    pack = bytearray(files["workspace/repo.bundle"])
    pack[len(pack) // 2] ^= 0xFF
    await expect(
        "bad-pack", _with_file(files, "workspace/repo.bundle", bytes(pack)), "私有仓操作失败"
    )
    assert set(scopes_dir.iterdir()) == scopes_before

    assert _table_counts(b.store.db_path) == before
    assert not (runs_root / ".restore-journal.jsonl").exists()
    assert [p.name for p in runs_root.iterdir()] == [".restore-staging"]
    assert list((runs_root / ".restore-staging").iterdir()) == []


def test_rebase_snapshot_rewrites_paths_without_mutating_input(tmp_path: Path) -> None:
    """rebase_snapshot 改写 §8.4 第 2、3 处（含 variables 存在才改写），入参 blob 深相等、嵌套 dict 不是同一对象。"""
    blob = {
        "schema_version": 1,
        "yaml_path": "/old/runs/aaa/program/op.yaml",
        "work_dir": "/old/wd",
        "agents_dir_base": "/old/skills/entry/workflows",
        "user_prompt_path": "/old/wd/.workflow/aaa/user_prompt.md",
        "variables": {
            "OP": "x",
            "WORK_DIR": "/old/wd",
            "USER_PROMPT": "/old/wd/.workflow/aaa/user_prompt.md",
        },
        "state": {
            "nodes": {
                "n1": {
                    "workspace_path": "/old/wd/.workflow-controller/scopes/aaa/workspaces/n1~w0"
                },
                "n2": {"workspace_path": None},
            },
            "retired_instances": {
                "n1#0": {
                    "workspace_path": "/old/wd/.workflow-controller/scopes/aaa/workspaces/n1~w0"
                }
            },
        },
    }
    original = copy.deepcopy(blob)
    path_map = {
        "/old/wd": "/new/wd",
        "/old/wd/.workflow-controller/scopes/aaa": "/new/wd/.workflow-controller/scopes/bbb",
        "/old/runs/aaa": "/new/runs/bbb",
        "/old/skills/entry/workflows": "/new/runs/bbb/definition/entry/workflows",
        "/old/wd/.workflow/aaa/user_prompt.md": "/new/wd/.workflow/bbb/user_prompt.md",
    }
    rebased = GraphDriverFactory.rebase_snapshot(blob, path_map)
    assert blob == original  # 入参未被改动
    assert rebased["yaml_path"] == "/new/runs/bbb/program/op.yaml"
    assert rebased["agents_dir_base"] == "/new/runs/bbb/definition/entry/workflows"
    assert rebased["work_dir"] == "/new/wd"
    assert rebased["user_prompt_path"] == "/new/wd/.workflow/bbb/user_prompt.md"
    assert rebased["variables"] == {
        "OP": "x",
        "WORK_DIR": "/new/wd",
        "USER_PROMPT": "/new/wd/.workflow/bbb/user_prompt.md",
    }
    scopes = "/new/wd/.workflow-controller/scopes/bbb/workspaces/n1~w0"
    assert rebased["state"]["nodes"]["n1"]["workspace_path"] == scopes
    assert rebased["state"]["nodes"]["n2"]["workspace_path"] is None
    assert rebased["state"]["retired_instances"]["n1#0"]["workspace_path"] == scopes
    assert rebased["state"]["nodes"] is not blob["state"]["nodes"]
    assert rebased["state"]["nodes"]["n1"] is not blob["state"]["nodes"]["n1"]
    assert rebased["variables"] is not blob["variables"]


async def test_restore_guards_work_dir_and_retries_converge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """脏目录 409（显式 reset 放行：未跟踪文件被删、无告警）、同目录活动 run 409、失败后重试收敛
    （journal 清理上次留下的目录）。"""
    a = _env(tmp_path / "a")
    state = await _export(a, await _paused_at_gate(a), tmp_path / "state" / _STATE)
    b = _env(tmp_path / "b")

    dirty = tmp_path / "b" / "dirty"
    dirty.mkdir()
    (dirty / "notes.txt").write_text("user file\n", encoding="utf-8")
    with pytest.raises(RestoreWorkdirError, match="未提交改动"):
        await b.coord.restore_run(state, work_dir=str(dirty))
    assert not (dirty / ".workflow-controller").exists()  # 树目录随拒绝清理
    assert (dirty / "notes.txt").read_text(encoding="utf-8") == "user file\n"
    reset = await b.coord.restore_run(state, work_dir=str(dirty), reset=True)
    assert reset.warnings == ("environment_unverified",)
    assert not (dirty / "notes.txt").exists()  # reset 让目录等于归档状态：未跟踪文件被删

    # 同目录已有其他活动 run → 409，零写入
    with pytest.raises(RestoreWorkdirError, match="占用"):
        await b.coord.restore_run(state, work_dir=str(dirty))

    # 步 4 中途抛错：回滚到零记录写入，只留可重试的目录与 journal 一行
    work_root = tmp_path / "b" / "retry"

    async def explode(self: WorkspaceRepository, specs: Any) -> None:
        raise RuntimeError("injected: worktree 重建失败")

    monkeypatch.setattr(WorkspaceRepository, "rebuild_worktrees", explode)
    with pytest.raises(RuntimeError, match="injected"):
        await b.coord.restore_run(state, work_dir=str(work_root))
    monkeypatch.undo()
    runs_root = b.coord.runs_data_root()
    assert await b.store.list_runs() == [await b.store.get(reset.run_id)]
    # journal：脏目录 409 的那次也是死尝试（run 不在记录库），重试时一并清理
    entries = _journal(runs_root)
    assert [e["work_dir"] for e in entries] == [
        str(dirty.resolve()),
        str(dirty.resolve()),
        str(work_root.resolve()),
    ]
    dead = entries[-1]
    assert not Path(dead["run_root"]).exists()
    assert not (work_root / ".workflow" / dead["new_run_id"]).exists()
    assert not (work_root / ".workflow-controller" / "scopes" / dead["new_run_id"]).exists()
    assert not list((runs_root / ".restore-staging").iterdir())

    # 同一归档、同一目录重试：收敛为暂停态的新 run；死尝试的目录已清
    retried = await b.coord.restore_run(state, work_dir=str(work_root))
    assert retried.run_id != dead["new_run_id"]
    assert (await b.store.get(retried.run_id)).status == "paused"
    assert len(_journal(runs_root)) == 4
    assert (work_root / ".workflow" / retried.run_id / "user_prompt.md").is_file()
    assert WorkspaceRepository(Path(retried.work_dir), retried.run_id).repo_dir.is_dir()


async def test_restore_member_sessions_rebase_cwd_and_conflict_on_second_import(
    tmp_path: Path,
) -> None:
    """带成员会话的归档：sessions.config_json.cwd 落到新路径（§8.4 第 4 处）；同一实例再导一次
    → RestoreConflictError 且零写入。"""
    a = _env(tmp_path / "a", auto_release=False)
    program = tmp_path / "a" / "agent.yaml"
    program.write_text(
        yaml.safe_dump(
            {
                "workflow": "members",
                "max_parallel": 1,
                "work_dir": ".",
                "traceback": {"enabled": True},
                "nodes": [{"id": "one", "task_type": "agent", "prompt": "wait"}],
            }
        ),
        encoding="utf-8",
    )
    run_id = await a.start_graph_run(yaml_path=program)
    await x0._wait_until(lambda: a.so.sessions, "成员会话未出生")
    # 假编排器不落成员列表行：按真实池的写法补上 sessions 行（cwd 在 run 的工作目录下）
    events = EventStore(a.store.db_path)
    now = datetime.now(tz=UTC).isoformat()
    for sid in a.so.sessions:
        await events.upsert_roster(
            {
                "id": sid,
                "name": sid,
                "role": "executor",
                "state": "running",
                "loop_status": "yes",
                "config_json": json.dumps({"cwd": str(a.tmp / "wd"), "run_id": run_id}),
                "created_at": now,
                "last_activity": now,
            }
        )
    await a.coord.pause_run(run_id)
    await await_run_status(a, run_id, {"paused"}, timeout_s=_TIMEOUT_S)
    state = await _export(a, run_id, tmp_path / "state" / _STATE)
    ledger = json.loads(_read_state(state)["ledger.json"])
    assert ledger["sessions"] and ledger["run_sessions"]

    b = _env(tmp_path / "b", auto_release=False)
    work_root = (tmp_path / "b" / "wd").resolve()
    first = await b.coord.restore_run(state, work_dir=str(work_root))
    cwds = [
        json.loads(r["config_json"])["cwd"]
        for r in _rows(
            b.store.db_path,
            "SELECT config_json FROM sessions WHERE id IN (SELECT session_id FROM run_sessions WHERE run_id = ?)",
            (first.run_id,),
        )
    ]
    assert cwds and all(cwd.startswith(str(work_root)) for cwd in cwds)
    # 全库 contains 扫描（记录库八张表 + 工作区三个文件）：没有 A 侧路径
    assert await _restored_hits(b, first.run_id, await _a_side_paths(a, run_id)) == set()
    assert (await b.store.get(first.run_id)).status == "paused"
    before = _table_counts(b.store.db_path)
    with pytest.raises(RestoreConflictError, match="已存在于本库"):
        await b.coord.restore_run(state, work_dir=str(tmp_path / "b" / "wd2"))
    assert _table_counts(b.store.db_path) == before
