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

"""mini-registry 静态工作流的单机基线：全程跑通 + 原地回滚对照。

夹具住 examples/mini-registry/（镜像 cannbot registry 的 plugin_root 布局），直接从仓内
入口 yaml 起 run；$SKILLS 经 status.json["workflow"].parents[2] 解析到仓内的 skills/。
这条基线也是跨机实验（X1）比对"与原地回滚一致"的对照。
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from workflow_controller.core.status_maps import TERMINAL_STATUSES

from .run_plane_helpers import GraphRunPlaneEnv, await_operation_succeeded, await_run_status

if TYPE_CHECKING:
    from collections.abc import Callable

REPO_ROOT = Path(__file__).resolve().parents[4]
SKILLS_DIR = REPO_ROOT / "examples" / "mini-registry" / "skills"
ENTRY = SKILLS_DIR / "mini-registry-invoke" / "workflows" / "mini-op-develop.yaml"
MAIN_NODES = (
    "preflight",
    "write-requirements",
    "write-design",
    "cp1-hold",
    "gen-branches",
    "merge-branches",
    "gen-golden",
    "run-blackbox",
    "code-review",
    "deliver",
)
# 回滚 gen-branches 须连 cp1-hold 一起：根检出须干净才能回退，设计改动只能在回退后改，
# 而新建的作用域工作区从集成线头检出——改动只有经下一次集成才上线，cp1-hold 就是
# gen-branches 之前的那次集成
ROLLBACK_TARGETS = ("cp1-hold", "gen-branches")
_OP_ID = "cp1-regenerate"
_TIMEOUT_S = 240.0


def _branch_nodes(count: int) -> list[str]:
    """前 count 个分支子图节点（父节点前缀 + build-branch-b<i>）。"""
    return [f"gen-branches:build-branch-b{index}" for index in range(count)]


def _dist_files(work_root: Path) -> dict[str, str]:
    """dist/ 下除 manifest.json 外的逐文件 sha256（按相对路径）。"""
    dist = work_root / "dist"
    return {
        path.relative_to(dist).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(dist.rglob("*"))
        if path.is_file() and path.name != "manifest.json"
    }


def _read_json(path: Path) -> Any:
    """读工作区里的 JSON 文件。"""
    return json.loads(path.read_text(encoding="utf-8"))


async def _wait_until(predicate: Callable[[], Any], message: str) -> None:
    """轮询等待条件成立（谓词可同步也可异步）；超时按给定信息判失败。"""
    deadline = time.monotonic() + _TIMEOUT_S
    while True:
        found = predicate()
        if inspect.isawaitable(found):
            found = await found
        if found:
            return
        if time.monotonic() > deadline:
            pytest.fail(message)
        await asyncio.sleep(0.02)


def _node_status(env: GraphRunPlaneEnv, run_id: str) -> str:
    """失败信息用：全部节点状态与失败原因。"""
    nodes = env.driver_of(run_id).state.snapshot()["nodes"]
    return "  ".join(
        f"{node_id}={info['status']}/{info.get('gen')}"
        + (f" ({info['failure_reason']})" if info.get("failure_reason") else "")
        for node_id, info in nodes.items()
    )


async def _terminated(env: GraphRunPlaneEnv, run_id: str) -> bool:
    """run 已停住（终态或暂停）：提前失败时不必等到超时。"""
    run = await env.store.get(run_id)
    return run.status in TERMINAL_STATUSES or run.status == "paused"


async def _start(env: GraphRunPlaneEnv) -> str:
    """从仓内入口 yaml 起 run，等到 cp1-hold 真正停在闸门上（进程已在自己的工作区里等）。"""
    run_id = await env.start_graph_run(yaml_path=ENTRY, label="mini-registry")

    def _at_gate() -> bool:
        hold = env.node_info(run_id, "cp1-hold")
        return hold["status"] == "running" and hold["workspace_path"] is not None

    await _wait_until(
        lambda: _at_gate() or _terminated(env, run_id),
        f"cp1-hold 未起步：{_node_status(env, run_id)}",
    )
    assert _at_gate(), _node_status(env, run_id)
    assert env.node_info(run_id, "gen-branches")["status"] == "pending"
    return run_id


def _release_cp2(work_root: Path) -> None:
    """评审者放行 CP1：在根检出里放下放行文件。"""
    release = work_root / ".workflow" / "release"
    release.mkdir(parents=True, exist_ok=True)
    (release / "cp2").touch()


def _assert_skills_resolution(work_root: Path) -> None:
    """$SKILLS 解析证据：env.json 记录的与 op/build.json 记录的都是仓内 skills/。"""
    skills = str(SKILLS_DIR.resolve())
    env_json = _read_json(work_root / "env.json")
    assert env_json["skills_root"] == skills
    assert env_json["entry"] == str(ENTRY.resolve())
    build = _read_json(work_root / "op" / "build.json")
    assert build["skills_root"] == skills
    records = [_read_json(path) for path in sorted((work_root / "op" / "branches").glob("b*.json"))]
    assert [record["skills_root"] for record in records] == [skills] * build["branch_count"]


def _expected_dist_paths(count: int) -> set[str]:
    """branch_count 对应的 dist/ 清单：固定文件 + 每分支两个文件。"""
    fixed = {
        "env.json",
        "requirements/spec.md",
        "design/DESIGN.md",
        "design/design.json",
        "op/op.txt",
        "op/build.json",
        "tests/golden.json",
        "tests/report.json",
        "review/review.md",
    }
    return fixed | {
        f"op/branches/b{index}.{suffix}" for index in range(count) for suffix in ("txt", "json")
    }


def _assert_delivered(work_root: Path, count: int) -> None:
    """交付物齐全：manifest 列全且逐文件 sha256 相符，黑盒零失败，op/op.txt 行数等于分支数。"""
    dist = work_root / "dist"
    manifest = _read_json(dist / "manifest.json")
    listed = {entry["path"]: entry["sha256"] for entry in manifest["files"]}
    assert manifest["count"] == len(listed) == len(_expected_dist_paths(count))
    assert set(listed) == _expected_dist_paths(count)
    assert _dist_files(work_root) == listed
    assert len((work_root / "op" / "op.txt").read_text(encoding="utf-8").splitlines()) == count
    report = _read_json(work_root / "tests" / "report.json")
    assert (report["cases"], report["failed"]) == (count, 0)


async def _assert_completed(env: GraphRunPlaneEnv, run_id: str, passed: list[str]) -> None:
    """等 run 完成并核对节点全部 passed。"""
    run = await await_run_status(env, run_id, {"completed", "failed"}, timeout_s=_TIMEOUT_S)
    assert run.status == "completed", _node_status(env, run_id)
    assert all(env.node_info(run_id, node_id)["status"] == "passed" for node_id in passed)


async def _run_to_completion(env: GraphRunPlaneEnv) -> tuple[str, Path]:
    """放行 CP1 后从头跑到尾，返回 run_id 与根检出。"""
    run_id = await _start(env)
    work_root = env.tmp / "wd"
    _release_cp2(work_root)
    await _assert_completed(env, run_id, [*MAIN_NODES, *_branch_nodes(3)])
    return run_id, work_root


def _env(path: Path) -> GraphRunPlaneEnv:
    """在给定目录装配 run 平面（目录先建好）。"""
    path.mkdir(parents=True, exist_ok=True)
    return GraphRunPlaneEnv(path)


async def test_full_run_resolves_skills_and_delivers_deterministically(tmp_path: Path) -> None:
    """全程：$SKILLS 落到仓内 skills/，CP1–CP3 放行，dist/manifest.json 列全；两次运行产物相同。"""
    _, first = await _run_to_completion(_env(tmp_path / "first"))
    _assert_skills_resolution(first)
    _assert_delivered(first, count=3)

    _, second = await _run_to_completion(_env(tmp_path / "second"))
    assert _dist_files(second) == _dist_files(first)


async def test_in_place_rollback_rebuilds_branches_with_edited_design(tmp_path: Path) -> None:
    """原地回滚对照：回滚到 CP1 闸门、改 branch_count 3→2、续跑，子图与交付物随之变化。"""
    env = _env(tmp_path)
    run_id = await _start(env)
    work_root = env.tmp / "wd"
    _release_cp2(work_root)
    await _wait_until(
        lambda: (
            env.node_info(run_id, "gen-branches")["status"] == "passed" or _terminated(env, run_id)
        ),
        f"gen-branches 未通过：{_node_status(env, run_id)}",
    )
    assert env.node_info(run_id, "gen-branches")["status"] == "passed", _node_status(env, run_id)
    await env.coord.pause_run(run_id)
    await await_run_status(env, run_id, {"paused"}, timeout_s=_TIMEOUT_S)

    root_epoch = await _root_epoch(env, run_id)
    receipt = await _rollback_to_cp1_gate(env, run_id, root_epoch)
    reset = set(receipt["reset"])
    assert (receipt["phase"], receipt["new_gen"], receipt["new_root_epoch"]) == (
        "succeeded",
        1,
        root_epoch + 1,
    )
    assert set(ROLLBACK_TARGETS) <= reset
    assert reset.isdisjoint(MAIN_NODES[:3])
    assert set(receipt["discarded"]["gen-branches"]) == set(_branch_nodes(3))

    # 评审者改设计：两份设计文件一起改，CP1 / CP3 校验器要求它们自洽
    design_path = work_root / "design" / "design.json"
    design = _read_json(design_path)
    design["branch_count"] = 2
    design_path.write_text(json.dumps(design, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    doc_path = work_root / "design" / "DESIGN.md"
    doc_path.write_text(
        doc_path.read_text(encoding="utf-8").replace("branch_count = 3", "branch_count = 2"),
        encoding="utf-8",
    )

    await env.coord.resume_run(run_id)
    await _assert_completed(env, run_id, [*MAIN_NODES, *_branch_nodes(2)])

    snapshot = env.driver_of(run_id).state.snapshot()
    assert "gen-branches:build-branch-b2" not in snapshot["nodes"]
    assert {"cp1-hold#0", "gen-branches#0"} <= set(snapshot["retired_instances"])
    assert all(env.node_info(run_id, node_id)["gen"] == 1 for node_id in ROLLBACK_TARGETS)
    assert all(env.node_info(run_id, node_id)["gen"] == 0 for node_id in MAIN_NODES[:3])
    _assert_skills_resolution(work_root)
    _assert_delivered(work_root, count=2)


async def _root_epoch(env: GraphRunPlaneEnv, run_id: str) -> int:
    """根作用域的当前代次（已合并回滚须携带）。"""
    rows = await env.coord.list_run_scopes(run_id)
    return next(row["root_epoch"] for row in rows if row["scope_id"] == f"{run_id}-root")


async def _rollback_to_cp1_gate(env: GraphRunPlaneEnv, run_id: str, root_epoch: int) -> dict:
    """暂停态批量回滚 cp1-hold 与 gen-branches，等到终相并返回对外的回执视图。"""
    targets = [
        {
            "node_id": node_id,
            "expected_epoch": env.node_info(run_id, node_id)["workspace_scope_epoch"],
        }
        for node_id in ROLLBACK_TARGETS
    ]
    await env.coord.request_driver_op(
        run_id,
        "rollback_nodes",
        {"client_op_id": _OP_ID, "targets": targets, "expected_root_epoch": root_epoch},
    )
    await await_operation_succeeded(env, run_id, _OP_ID, timeout_s=_TIMEOUT_S)
    return await env.coord.request_driver_op(run_id, "get_operation", {"operation_id": _OP_ID})
