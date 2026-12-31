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

"""X1：跨机续跑实验——本机两个子进程 daemon 当 A / B 两台机器，只走真实 HTTP 面。

A 有夹具、工作目录基线非空；B 没有夹具、`HOME` 为空、`work_dir` 路径完全不同。序列（计划 §8 X1、设计稿 §8.9）：A 跑到 CP1 闸门并留下未提交改动 → 暂停 →
`with_state` 导出 → 下载 zip → 落到 B 解压 → `workflow-controller restore` 子进程 → B 断言暂停态、`/state`
一致、`definition/` 物化、WIP 留作未提交改动 → SIGKILL B 的 daemon 同参数重启仍是暂停态 → 续跑到底，
`$SKILLS` 落在 B 的 run 根 → 同一包再恢复一次 → HTTP 回滚 → 改设计 → 续跑，`dist/` 与 X0 原地回滚基线
逐文件相同 → 篡改（归档打不开、逐文件 sha256 不符）/ 版本 / 脏目录负例零写入 → `--reset` 恢复出的 run
在暂停态直接回滚被受理、放行后照常续跑（恢复 → 回滚 → 续跑在 reset 路径上成立）。血统（`labels`）与回滚要带的
作用域代次经 `GET /runs/{id}`、`GET /runs/{id}/scopes` 取，操作状态经 `GET /runs/{id}/operations/{id}`；
B 本机记录库的直读只作交叉核对。进程内版本见 B3、B5。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import zipfile
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import httpx
import pytest

from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    WorkspaceRepository,
    run_git,
)

from . import test_mini_registry_baseline as x0
from . import test_state_archive_run_plane as b5
from .test_state_restore_service import (
    _ENTRY_SKILL_DIR,
    _SKILL_DIRS,
    _comparable_dist,
    _edit_branch_count,
    _git,
    _read_json,
    _read_state,
    _rows,
    _table_counts,
    _with_manifest,
    _write_state,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

_OP_ID = "cp1-regenerate"
# 第 8 步 reset 恢复出的 run 在放行前对 write-design 的回滚探针
_RESET_PROBE_OP_ID = "reset-probe"
_WIP_NOTE = "# WIP\n\nA 机评审者在 cp1-hold 的作用域工作区里留下的未提交笔记。\n"
# 操作员的事实来源是 HTTP 面（labels 走 GET /runs/{id}，作用域行走 GET /runs/{id}/scopes）；记录库直读只作交叉核对
_BLOB_SQL = "SELECT blob FROM run_driver_state WHERE run_id = ?"
_SCOPES_SQL = (
    "SELECT scope_id, owner_ref, scope_epoch, root_epoch FROM scopes"
    " WHERE root_scope_id = ? ORDER BY scope_id"
)


# ── 两台"机器" ─────────────────────────────────────────────────


class _Machine:
    """一台机器：独立的 HOME、settings 目录、启动目录（daemon 的 events.db 与 runs 根在启动目录的
    .workflow-controller/ 下）与两个端口；daemon 是子进程，SIGKILL 后可同参数重启。"""

    def __init__(self, root: Path, port: int, hook_port: int) -> None:
        self.root = root
        self.home, self.start, self.settings = root / "home", root / "start", root / "settings"
        self.client = httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=30)
        self._ports = (port, hook_port)
        self.process: subprocess.Popen[bytes] | None = None

    @property
    def runs_root(self) -> Path:
        return (self.start / ".workflow-controller" / "runs").resolve()

    @property
    def db_path(self) -> Path:
        return self.start / ".workflow-controller" / "events.db"

    def boot(self) -> None:
        """起 daemon（首次，或 SIGKILL 之后同 settings / HOME 重启）并等健康检查。"""
        self.process = b5._spawn_serve(self.start, self.home, *self._ports, self.settings)
        b5._await_serve(self.process, self.client, self.start)

    def kill(self) -> None:
        """SIGKILL：不给关停钩子任何机会。"""
        self.process.kill()
        self.process.wait()

    def shutdown(self) -> None:
        b5._stop_serve(self.process)
        self.client.close()


@contextmanager
def _machines(tmp_path: Path, ports: Any) -> Iterator[tuple[_Machine, _Machine]]:
    """A、B 两台机器（随机端口，尚未起 daemon）；退出时回收已起的 daemon。"""
    a, b = _Machine(tmp_path / "a", ports(), ports()), _Machine(tmp_path / "b", ports(), ports())
    try:
        yield a, b
    finally:
        for machine in (a, b):
            if machine.process is not None:
                machine.shutdown()


# ── 操作员工具（HTTP 面 + 本机文件 / 记录库）────────────────────────


def _diag(a_state: dict[str, Any], b_state: dict[str, Any], restore_paths: dict[str, Any]) -> None:
    """失败诊断：打印两边 /state 与路径映射（labels.restore_paths）。"""
    for title, payload in (
        ("A /state", a_state),
        ("B /state", b_state),
        ("restore_paths", restore_paths),
    ):
        print(f"── {title} ──\n{json.dumps(payload, indent=2, ensure_ascii=False)}")


def _await_status(
    client: httpx.Client,
    run_id: str,
    statuses: tuple[str, ...],
    what: str,
    timeout_s: float = x0._TIMEOUT_S,
) -> None:
    """等 run 进入给定状态；超时按全部节点状态判失败。"""
    b5._poll(
        lambda: b5._run_view(client, run_id)["status"] in statuses,
        lambda: f"{what}：{b5._node_facts(client, run_id)}",
        timeout_s,
    )


def _await_node(
    client: httpx.Client,
    run_id: str,
    node_id: str,
    status: str,
    what: str,
    timeout_s: float = x0._TIMEOUT_S,
) -> None:
    """等某节点到给定状态（run 停住即提前判失败）。"""
    b5._poll(
        lambda: (
            b5._node_facts(client, run_id)[node_id][0] == status
            or b5._run_view(client, run_id)["status"] in (*b5._TERMINAL, "paused")
        ),
        lambda: f"{what}：{b5._node_facts(client, run_id)}",
        timeout_s,
    )
    assert b5._node_facts(client, run_id)[node_id][0] == status, b5._node_facts(client, run_id)


def _pause_export_download(client: httpx.Client, run_id: str) -> bytes:
    """A 侧 HTTP 面：暂停 → export {with_state} → 轮询 → 下载 zip（返回字节）。"""
    run_path = f"/api/v1/runs/{run_id}"
    assert b5._post(client, f"{run_path}/pause")["status"] == "paused"
    task_id = b5._post(client, f"{run_path}/export", {"with_state": True})["task_id"]
    progress_path = f"{run_path}/export/{task_id}"
    b5._poll(lambda: b5._get(client, progress_path)["status"] != "running", "导出未完成")
    assert b5._get(client, progress_path)["status"] == "done", b5._get(client, progress_path)
    download = client.get(f"{run_path}/export/{task_id}/download")
    assert download.status_code == 200, download.text
    return download.content


def _restore_cli(
    machine: _Machine, source: Path, work_dir: Path, *flags: str
) -> tuple[int, dict[str, Any]]:
    """B 机操作员：`workflow-controller restore` 子进程（daemon 恢复端点的薄客户端），HOME 同 daemon；
    返回 (退出码, stdout 那一行 JSON)。"""
    args = b5._cli(
        "restore",
        str(source),
        "--work-dir",
        str(work_dir),
        *flags,
        "--url",
        str(machine.client.base_url),
    )
    completed = subprocess.run(
        args,
        capture_output=True,
        text=True,
        timeout=600,
        cwd=machine.root,
        env={**os.environ, "HOME": str(machine.home)},
    )
    [line] = completed.stdout.splitlines()
    return completed.returncode, json.loads(line)


def _restore_http(machine: _Machine, source: Path, work_dir: Path) -> httpx.Response:
    """直接 POST 恢复端点（负例要看状态码）。"""
    return machine.client.post(
        "/api/v1/runs/restore",
        json={
            "source": str(source.resolve()),
            "work_dir": {"path": str(work_dir.resolve()), "reset": False},
        },
    )


def _scope_worktree(work_dir: Path, run_id: str, node_id: str) -> list[Path]:
    """节点作用域工作区目录（<work_dir>/.workflow-controller/scopes/<run>/workspaces/<节点>-w<序号>）。"""
    return sorted(
        (work_dir / ".workflow-controller" / "scopes" / run_id / "workspaces").glob(f"{node_id}-w*")
    )


async def _line_log(work_dir: Path, run_id: str) -> list[str]:
    """私有仓集成线的提交标题（新 → 旧）。"""
    log = await _git(
        WorkspaceRepository(work_dir, run_id), "log", "--pretty=%s", ROOT_INTEGRATION_REF
    )
    return log.splitlines()


def _ledger(machine: _Machine, run_id: str) -> dict[str, Any]:
    """这次恢复在 B 上的事实，操作员只经 HTTP 面取：GET /runs/{id} 的 run 行（labels 原样）与 /scopes 的作用域行
    （各节点作用域的 scope_epoch、根作用域的 root_epoch）、program_ref；驱动快照的 yaml_path 仍读记录库。
    同项直读 B 本机记录库交叉核对：run 行三键与 runs 表一致，作用域行与 scopes 表逐行一致，HTTP 代次与快照里
    各节点映射的代次（驱动核验 expected_epoch 的依据）一致。"""
    run = b5._run_view(machine.client, run_id)
    scopes = b5._get(machine.client, f"/api/v1/runs/{run_id}/scopes")["scopes"]
    [row] = _rows(
        machine.db_path,
        "SELECT work_dir, program_ref, labels FROM runs WHERE run_id = ?",
        (run_id,),
    )
    assert (run["work_dir"], run["program_ref"], run["labels"]) == (
        row["work_dir"],
        row["program_ref"],
        json.loads(row["labels"]),
    )
    assert {s["scope_id"]: (s["owner_ref"], s["scope_epoch"], s["root_epoch"]) for s in scopes} == {
        r["scope_id"]: (r["owner_ref"], r["scope_epoch"], r["root_epoch"])
        for r in _rows(machine.db_path, _SCOPES_SQL, (f"{run_id}-root",))
    }
    # 废弃的作用域行（state == "discarded"：重试前的旧工作区）留在表里且代次已 +1，不是驱动映射所指的当前作用域
    epochs = {
        s["owner_ref"]: s["scope_epoch"]
        for s in scopes
        if s["scope_kind"] != "root" and s["state"] != "discarded"
    }
    [blob] = _rows(machine.db_path, _BLOB_SQL, (run_id,))
    snapshot = json.loads(blob["blob"])
    mapped = {
        n: info["workspace_scope_epoch"]
        for n, info in snapshot["state"]["nodes"].items()
        if info.get("workspace_scope_id")
    }
    assert {n: epochs[n] for n in mapped} == mapped
    return {
        "work_dir": run["work_dir"],
        "program_ref": run["program_ref"],
        "labels": run["labels"],
        "restore_paths": json.loads(run["labels"]["restore_paths"]),
        "yaml_path": snapshot["yaml_path"],
        "scope_epochs": epochs,
        "root_epoch": next(s["root_epoch"] for s in scopes if s["scope_kind"] == "root"),
    }


async def _rollback_over_http(
    machine: _Machine,
    run_id: str,
    *,
    targets: tuple[str, ...] = x0.ROLLBACK_TARGETS,
    op_id: str = _OP_ID,
) -> dict[str, Any]:
    """暂停态经 HTTP 面回滚 targets：expected_epoch 取各节点作用域的当前代次、
    expected_root_epoch 取根作用域的（均经 GET /scopes）；操作状态经 GET /runs/{id}/operations/{op_id}
    等到终相，返回 (回执视图, 回滚前的根代次)。"""
    facts = _ledger(machine, run_id)
    operation = b5._post(
        machine.client,
        f"/api/v1/runs/{run_id}/driver/op",
        {
            "op": "rollback_nodes",
            "args": {
                "client_op_id": op_id,
                "targets": [
                    {"node_id": n, "expected_epoch": facts["scope_epochs"][n]} for n in targets
                ],
                "expected_root_epoch": facts["root_epoch"],
            },
        },
    )["operation_id"]
    views: list[dict[str, Any]] = []

    def finished() -> bool:
        views.append(b5._get(machine.client, f"/api/v1/runs/{run_id}/operations/{operation}"))
        return views[-1]["phase"] in ("succeeded", "failed")

    b5._poll(finished, lambda: f"回滚未到终相：{views[-1] if views else operation}")
    return {**views[-1], "root_epoch_before": facts["root_epoch"]}


def _files_mentioning(
    paths: Iterable[Path], needle: bytes, *, skip: tuple[str, ...] = ()
) -> list[str]:
    """各路径（文件或目录）之下内容含 needle 的文件（skip 为不看的文件名）。"""
    files = [p for root in paths for p in ([root] if root.is_file() else sorted(root.rglob("*")))]
    return [
        str(path)
        for path in files
        if path.is_file()
        and not path.is_symlink()
        and path.name not in skip
        and needle in path.read_bytes()
    ]


# ── 序列 ────────────────────────────────────────────────────────


@pytest.mark.e2e
async def test_cross_machine_export_restore_resume_rollback_and_restart(
    tmp_path: Path, unused_tcp_port_factory: Any
) -> None:
    """X1 全序列（每步一个断言块；第 9 步"SIGKILL 重启"按卡片落在第 5 步之后、第 6 步之前）。
    serve 起不来或端口被占时 B5 的 `_spawn_serve` / `_await_serve` 直接判失败，不会假绿。"""
    # 对照：X0 自测的两条原地基线，B 的产物要与它们逐文件相同
    full_root, rollback_root = tmp_path / "baseline-full", tmp_path / "baseline-rollback"
    await x0.test_full_run_resolves_skills_and_delivers_deterministically(full_root)
    await x0.test_in_place_rollback_rebuilds_branches_with_edited_design(rollback_root)
    full_baseline = _comparable_dist(full_root / "first" / "wd")
    rollback_baseline = _comparable_dist(rollback_root / "wd")

    with _machines(tmp_path, unused_tcp_port_factory) as (a, b):
        # A 机：夹具拷到 cannbot 的 plugin 布局下；工作目录预置 README.md，基线非空
        entry = b5._fixture_copy(a.root / "cannbot" / "plugins-official" / "mini-registry")
        work_a = a.root / "work" / "op-task"
        work_a.mkdir(parents=True)
        readme = "# op-task\n\nA 机的既有工作目录，基线非空。\n"
        (work_a / "README.md").write_text(readme, encoding="utf-8")
        a.boot()
        # B 机：HOME 还不存在（daemon 起来后也是空的）、没有夹具、工作目录不存在
        assert not list(b.home.glob("*")) and not list(b.runs_root.glob("*"))
        work_b = b.root / "data" / "projects" / "op-task"
        assert not work_b.exists()
        b.boot()
        assert not any(b.home.iterdir())
        assert not list(b.root.rglob("skills.json"))  # 夹具（cannbot 约定标记）不在 B 的任何地方

        # ── 1. A：起 run，等到 write-design 通过、cp1-hold 停在闸门上 ──────────
        run_id = b5._post(
            a.client,
            "/api/v1/runs",
            {
                "format": "graph-yaml@1",
                "program_path": str(entry),
                "label": "mini-registry",
                "work_dir": str(work_a),
            },
        )["run_id"]
        b5._poll(
            lambda: (
                b5._at_gate(a.client, run_id)
                or b5._run_view(a.client, run_id)["status"] in b5._TERMINAL
            ),
            lambda: f"cp1-hold 未停在闸门上：{b5._node_facts(a.client, run_id)}",
            60.0,
        )
        a_facts = b5._node_facts(a.client, run_id)
        assert a_facts["cp1-hold"] == ("running", 0, 1), a_facts
        assert all(a_facts[n][0] == "passed" for n in x0.MAIN_NODES[:3]), a_facts

        # ── 2. A：记录 /state、env.json、私有仓集成线 ──────────────────────────
        a_state = b5._get(a.client, f"/api/v1/runs/{run_id}/state")
        a_env = _read_json(work_a / "env.json")
        a_line = await _line_log(work_a, run_id)
        assert (a_line[0].startswith("integrate write-design-w"), a_line[-1]) == (
            True,
            "workspace baseline seed",
        )  # CP1 的那次集成在顶上
        assert a_env["skills_root"] == str(entry.parents[2])

        # ── 3. A：往 cp1-hold 的作用域工作区塞未跟踪文件 → 暂停 → 导出 → 下载 zip ──
        [hold_a] = _scope_worktree(work_a, run_id, "cp1-hold")
        (hold_a / "wip-note.txt").write_text(_WIP_NOTE, encoding="utf-8")
        zip_bytes = _pause_export_download(a.client, run_id)
        assert b5._run_view(a.client, run_id)["status"] == "paused"

        # ── 4. 不经 context-bay：zip 落到 B 解压 → CLI 子进程 restore 到 B 的 daemon ──
        inbox = b.root / "in"
        inbox.mkdir()
        (inbox / f"{run_id}.zip").write_bytes(zip_bytes)
        bundle = inbox / f"{run_id}-bundle"
        with zipfile.ZipFile(inbox / f"{run_id}.zip") as archive:
            assert set(archive.namelist()) == b5._ZIP_ENTRIES
            archive.extractall(bundle)
        archive_files = _read_state(bundle / "state.tar.gz")
        document = _read_json(bundle / "workflow.json")
        assert (
            set(document["data"]) == b5._DATA_KEYS and "lineage" not in document["data"]
        )  # A 是原 run，无父
        code, receipt = _restore_cli(b, bundle, work_b)
        assert code == 0, receipt
        new_id = receipt["run_id"]
        assert (
            receipt["parent_run_id"],
            receipt["status"],
            receipt["work_dir"],
            receipt["warnings"],
        ) == (
            run_id,
            "paused",
            str(work_b.resolve()),
            ["environment_unverified"],
        )
        assert new_id != run_id

        # ── 5. B：暂停态、/state 一致、物化、记录库、CP1 现场、集成线、WIP ───────────
        b_state = b5._get(b.client, f"/api/v1/runs/{new_id}/state")
        facts = _ledger(b, new_id)
        _diag(a_state, b_state, facts["restore_paths"])
        run_root = b.runs_root / new_id
        definition = run_root / "definition"
        assert b5._run_view(b.client, new_id)["status"] == "paused"
        assert (facts["labels"]["parent_run_id"], facts["labels"]["origin"]) == (run_id, "restored")
        assert facts["labels"]["parent_state_id"] == document["data"]["state"]["sha256"]
        assert facts["restore_paths"] == {
            "work_dir": str(work_a.resolve()),
            "program_ref": str(entry.resolve()),
            "run_root": str(a.runs_root / run_id),
        }
        # /state：除 run_id、路径与 cp1-hold 的 running → stopped 断点外逐节点相同（状态、代次、尝试）
        assert b5._node_facts(b.client, new_id) == {**a_facts, "cp1-hold": ("stopped", 0, 1)}
        assert (b_state["driver"]["edges"], b_state["driver"]["work_dir"]) == (
            a_state["driver"]["edges"],
            str(work_b.resolve()),
        )
        # 物化：definition/ 4 个目录（入口 skill + 3 个兄弟）、agents/、program/；记录库两处路径落在 B 的 run 根
        assert {p.name for p in definition.iterdir()} == _SKILL_DIRS
        assert (run_root / "agents" / "mini-architect.md").is_file()
        assert (run_root / "program" / x0.ENTRY.name).is_file()
        assert facts["program_ref"] == f"{definition}/{_ENTRY_SKILL_DIR}/{x0.ENTRY.name}"
        assert facts["yaml_path"] == f"{run_root}/program/{x0.ENTRY.name}"
        # B 的 HOME、settings、run 根、work_dir 里没有 A 的任何路径。两处按设计
        # 除外：daemon 记录库 runs.labels.restore_paths 保留 A 的原值作诊断（库文件不在扫描范围内）；
        # cp1-hold-w* 作用域 worktree 里的 .workflow/status.json 是作用域基线提交的历史产物（A 的路径），
        # 续跑后该 worktree 被回收，第 6 步对 work_dir 的扫描就不再除外它
        a_root = str(a.root).encode()
        assert _files_mentioning([b.home, b.settings, b.runs_root], a_root) == []
        assert _files_mentioning([work_b], a_root, skip=("env.json", "status.json")) == []
        # work_dir 已检出且是 CP1 现场：基线在、design/ 在、op/ 还没有
        assert (work_b / "README.md").read_text(encoding="utf-8") == readme
        assert (work_b / "design" / "design.json").is_file() and not (work_b / "op").exists()
        assert _read_json(work_b / "env.json") == a_env
        # B 的私有仓集成线：A 的全部 CP1 提交都在，顶上多一个恢复提交
        assert await _line_log(work_b, new_id) == ["restore: rebind workflow status", *a_line]
        # WIP：cp1-hold 的作用域 worktree 已重建，A 侧那处未提交改动留作未跟踪文件
        [hold_b] = _scope_worktree(work_b, new_id, "cp1-hold")
        assert (await run_git(["status", "--porcelain"], cwd=hold_b)).decode().splitlines() == [
            "?? wip-note.txt"
        ]
        assert (hold_b / "wip-note.txt").read_text(encoding="utf-8") == _WIP_NOTE

        # ── 9. SIGKILL B 的 daemon → 同 settings / HOME 重启 → boot 恢复链接住 ──────
        b.kill()
        b.boot()
        assert b5._run_view(b.client, new_id)["status"] == "paused"
        assert b5._node_facts(b.client, new_id) == {**a_facts, "cp1-hold": ("stopped", 0, 1)}
        assert _ledger(b, new_id) == facts

        # ── 6. B 续跑：放行 CP1 → resume → 完成，$SKILLS 落在 B 的 run 根 ─────────
        x0._release_cp2(work_b)
        assert b5._post(b.client, f"/api/v1/runs/{new_id}/resume")["accepted"] is True
        _await_status(b.client, new_id, b5._TERMINAL, "续跑未收尾")
        assert b5._run_view(b.client, new_id)["status"] == "completed", b5._node_facts(
            b.client, new_id
        )
        x0._assert_delivered(work_b, count=3)
        b5._assert_skills_under(work_b, str(definition))
        assert _read_json(work_b / "env.json") == a_env  # 历史产物不动：仍是 A 的路径
        assert _comparable_dist(work_b) == full_baseline
        # 完成后 B 的 HOME 仍空；settings、run 根、work_dir 里只有 env.json（A 的历史产物）提到 A 的路径
        assert not any(b.home.iterdir())
        assert (
            _files_mentioning([b.settings, b.runs_root, work_b], a_root, skip=("env.json",)) == []
        )

        # ── 7. B 回滚：同一 zip 再恢复到另一个 work_dir → 放行 → gen-branches 通过 → 暂停
        #       → HTTP 回滚 [cp1-hold, gen-branches] → 改设计 → 续跑 ─────────────────
        work_b2 = b.root / "data" / "projects" / "op-task-2"
        code, second = _restore_cli(b, bundle, work_b2)
        assert code == 0 and second["run_id"] != new_id, second
        second_id = second["run_id"]
        assert (second["parent_run_id"], second["status"]) == (run_id, "paused")
        x0._release_cp2(work_b2)
        assert b5._post(b.client, f"/api/v1/runs/{second_id}/resume")["accepted"] is True
        _await_node(b.client, second_id, "gen-branches", "passed", "gen-branches 未通过")
        assert b5._post(b.client, f"/api/v1/runs/{second_id}/pause")["status"] == "paused"
        _await_status(b.client, second_id, ("paused",), "未暂停")
        receipt = await _rollback_over_http(b, second_id)
        assert b5._receipt_facts(receipt) == {
            "phase": "succeeded",
            "targets": list(x0.ROLLBACK_TARGETS),
            "reset": [*x0.ROLLBACK_TARGETS, *x0._branch_nodes(2)],
            "discarded": {"gen-branches": x0._branch_nodes(3)},
            "new_gen": 1,
            "new_root_epoch": receipt["root_epoch_before"] + 1,
            "restored": {node: "retract_line" for node in x0.ROLLBACK_TARGETS},
        }, receipt
        _edit_branch_count(work_b2, 2)
        assert b5._post(b.client, f"/api/v1/runs/{second_id}/resume")["accepted"] is True
        _await_status(b.client, second_id, b5._TERMINAL, "回滚后续跑未收尾")
        assert b5._run_view(b.client, second_id)["status"] == "completed", b5._node_facts(
            b.client, second_id
        )
        x0._assert_delivered(work_b2, count=2)
        definition2 = b.runs_root / second_id / "definition"
        records = [_read_json(p) for p in sorted((work_b2 / "op" / "branches").glob("b*.json"))]
        assert [r["index"] for r in records] == [0, 1]  # 回滚后重跑的子图只剩 2 个分支
        assert _read_json(work_b2 / "op" / "build.json")["skills_root"] == str(definition2)
        assert all(r["skills_root"] == str(definition2) for r in records)
        # 代次：回滚目标 1；此前未跑过的 merge-branches … deliver 仍是 0（不是 +1）
        facts2 = b5._node_facts(b.client, second_id)
        assert {facts2[n][1] for n in x0.ROLLBACK_TARGETS} == {1}
        assert all(facts2[n][:2] == ("passed", 0) for n in x0.MAIN_NODES[5:]), facts2
        driver2 = b5._get(b.client, f"/api/v1/runs/{second_id}/state")["driver"]
        retired = {(r["id"], r["gen"]) for r in driver2["retired_instances"]}
        assert {("cp1-hold", 0), ("gen-branches", 0)} <= retired  # 旧代次归档（X0 的 cp1-hold#0）
        assert [n["id"] for s in driver2["subgraphs"] for n in s["nodes"] if n["gen"] == 1] == [
            "build-branch-b0",
            "build-branch-b1",
        ]
        # 与 X0 原地回滚的 dist/ 逐文件 sha256 相同（排除含绝对路径 / Python 版本的文件）
        assert _comparable_dist(work_b2) == rollback_baseline

        # ── 8. 负例（B，HTTP）：篡改 → 422（整个归档打不开 / 逐文件 sha256 不符）；改 format_version
        #       重打 tar → 422；脏 work_dir → 409、--reset 放行；拒绝的几次记录库零写入 ───────────
        runs_before = len(b5._get(b.client, "/api/v1/runs")["runs"])
        tables_before = _table_counts(b.db_path)
        state_tar = bundle / "state.tar.gz"
        rejected = b.root / "data" / "projects" / "rejected"  # 被拒尝试的落点，不应留下任何东西

        def expect_422(source: Path, detail_has: str) -> None:
            response = _restore_http(b, source, rejected)
            assert (response.status_code, detail_has in response.json()["detail"]) == (422, True), (
                response.text
            )

        # 篡改：解压后翻 state.tar.gz 的 gzip 魔数。确定性破坏：翻在 deflate 区的话，落点不同拒绝门随之为
        # "无法打开或解包" / "manifest.json 缺失或不可解析" / "归档文件集与清单不符" / "文件摘要不符" 之一
        # （X1 审查实测 11% / 43% / 33% / 13%），任一门皆 422 零写入。与 workflow.json 记的 sha256 不符（人可核对）
        tampered = inbox / "tampered"
        shutil.copytree(bundle, tampered)
        corrupted = bytearray(state_tar.read_bytes())
        corrupted[0] ^= 0xFF
        (tampered / state_tar.name).write_bytes(corrupted)
        assert hashlib.sha256(corrupted).hexdigest() != document["data"]["state"]["sha256"]
        expect_422(tampered, "无法打开或解包")
        # 归档内文件改一字节、清单不动 → 逐文件 sha256 不符
        altered = inbox / "altered"
        shutil.copytree(bundle, altered)
        entry_member = f"program/{x0.ENTRY.name}"
        _write_state(
            altered / state_tar.name,
            {**archive_files, entry_member: archive_files[entry_member] + b" "},
        )
        expect_422(altered, "文件摘要不符")
        # 版本门：改 manifest.format_version 后重打 tar（manifest 不在 files[] 里，重打后摘要自洽）
        versioned = inbox / "versioned"
        shutil.copytree(bundle, versioned)
        _write_state(
            versioned / state_tar.name,
            _with_manifest(archive_files, format_version="kernel-1/graph-1/ws-1"),
        )
        expect_422(versioned, "format_version")
        # 脏 work_dir：有未提交改动 → 409，树目录随拒绝清理
        dirty = b.root / "data" / "projects" / "dirty"
        dirty.mkdir(parents=True)
        (dirty / "notes.txt").write_text("user file\n", encoding="utf-8")
        response = _restore_http(b, bundle, dirty)
        assert (response.status_code, "未提交改动" in response.json()["detail"]) == (409, True), (
            response.text
        )
        assert not (dirty / ".workflow-controller").exists() and not rejected.exists()
        # 四次拒绝：run 列表与记录库各表行数都不变
        assert len(b5._get(b.client, "/api/v1/runs")["runs"]) == runs_before
        assert _table_counts(b.db_path) == tables_before
        # 显式 --reset 放行：目录被清成归档状态（未跟踪的 notes.txt 已删），根检出干净、无告警
        code, reset = _restore_cli(b, bundle, dirty, "--reset")
        assert code == 0 and reset["warnings"] == ["environment_unverified"], reset
        assert (reset["parent_run_id"], reset["status"]) == (run_id, "paused")
        reset_id = reset["run_id"]
        assert len(b5._get(b.client, "/api/v1/runs")["runs"]) == runs_before + 1
        assert not (dirty / "notes.txt").exists()

        # ── 8b. 恢复 → 回滚：reset 恢复出的 run 还在暂停态，对已集成的 write-design 请求回滚 → 受理。
        #       此前 notes.txt 留在根检出里，这一步被「根检出存在未提交变化」拒绝。回滚须在放行前做：
        #       放行后 cp1-hold 的集成会经父侧状态提交把根目录里的未跟踪文件扫进集成线（实测该提交里
        #       有 notes.txt），之后再回滚就看不出差别 ──────────────────────────────────────────────
        receipt = await _rollback_over_http(
            b, reset_id, targets=("write-design",), op_id=_RESET_PROBE_OP_ID
        )
        assert receipt["phase"] == "succeeded", receipt
        # 续跑：放行后重跑 write-design，cp1-hold 再次停到闸门上
        x0._release_cp2(dirty)
        assert b5._post(b.client, f"/api/v1/runs/{reset_id}/resume")["accepted"] is True
        _await_node(b.client, reset_id, "cp1-hold", "running", "cp1-hold 未回到闸门")
