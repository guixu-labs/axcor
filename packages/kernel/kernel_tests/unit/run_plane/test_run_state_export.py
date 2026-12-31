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

"""B2 带状态导出的内核单测：合成 run 上的归档边界、确定性与可选块；repository 的 WIP 归档。

合成 run 不经工作区核心：WIP 提交与 bundle 由假钩子顶替，覆盖无 agents、definition 超
64 MiB、令牌形态等边界；``repository.py`` 的 ``archive_wip`` / ``archive_bundle`` / ``read_seed_file`` 另以真实私有仓固定（分支不动、提交时间固定）。
"""

from __future__ import annotations

import hashlib
import json
import tarfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import jsonschema
import pytest

from workflow_controller.core.run_export import (
    STATE_EXPORT_REFUSAL_TEXT,
    RunExportRefusedError,
    RunExportService,
    export_state_refusal_reason,
)
from workflow_controller.core.run_state_export import (
    DEFINITION_LIMIT_BYTES,
    STATE_ARCHIVE_NAME,
    WORKSPACE_FORMAT_VERSION,
    RunStateExporter,
    WorkspaceArchiveHooks,
    program_digest,
)
from workflow_controller.core.runs import SCHEMA_VERSION, RunStatus, RunStore
from workflow_controller.core.schemas import RUN_STATE_MANIFEST_SCHEMA
from workflow_controller.core.workspace.repository import (
    ROOT_SEED_REF,
    WorkspaceRepository,
    run_git,
)
from workflow_controller.plugin.run_export import RunExportResources
from workflow_controller.store.event_store import EventStore

# 令牌形态（§8.8）：带凭据的远端地址、token= / password=
_TOKEN_URL = "https://x-access-token:ghp_secret@github.com/org/repo.git"
_CLEAN_URL = "https://github.com/org/repo.git"
_PARENT_RUN_ID = "0b1c2d3e4f50"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _tree_files(root: Path) -> set[str]:
    return {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()}


def _read_state(path: Path) -> tuple[dict[str, bytes], list[tarfile.TarInfo]]:
    with tarfile.open(path, "r:gz") as tf:
        infos = tf.getmembers()
        return {info.name: tf.extractfile(info).read() for info in infos}, infos


class _Factory:
    """驱动工厂替身：只带状态导出资源面（agents 目录按测试需要给或不给）。"""

    format = "graph-yaml@1"

    def __init__(self, agents_dir: Path | None, *, with_resources: bool = True) -> None:
        self.agents_dir = agents_dir
        self.with_resources = with_resources
        self.requests: list[Any] = []

    def resolve_export_resources(self, request: Any) -> RunExportResources:
        self.requests.append(request)
        return RunExportResources(agents_dir=self.agents_dir)


class _Layout:
    """合成 run 的磁盘布局：$SKILLS 根（入口 skill + 兄弟）、agents、工作目录与 run 根。"""

    def __init__(self, tmp: Path) -> None:
        self.tmp = tmp
        self.skills = tmp / "skills"
        self.entry = self.skills / "entry-skill" / "workflows" / "op.yaml"
        self.entry.parent.mkdir(parents=True)
        self.entry.write_text("format: graph-yaml@1\nagents_dir: ../../../agents\nnodes: []\n")
        (self.skills / "entry-skill" / "skills.json").write_text('{"version": 1}\n')
        (self.skills / "sibling").mkdir()
        (self.skills / "sibling" / "SKILL.md").write_text("# sibling\n")
        self.agents = tmp / "agents"
        self.agents.mkdir()
        (self.agents / "a.md").write_text("agent a\n")
        self.work_dir = tmp / "wd"
        self.work_dir.mkdir()
        self.tree_dir = tmp / "tree"
        self.tree_dir.mkdir()
        (self.tree_dir / "oplog.json").write_text('{"operations": {}}\n')
        (self.tree_dir / "tree-config.json").write_text('{"root_dir": "/tmp/wd"}\n')
        self.store = RunStore(tmp / ".workflow-controller" / "events.db")
        self.event_store = EventStore(tmp / ".workflow-controller" / "events.db")

    def run_root(self, run_id: str) -> Path:
        return self.tmp / ".workflow-controller" / "runs" / run_id

    async def seed_run(
        self,
        *,
        status: str = RunStatus.PAUSED,
        labels: dict[str, str] | None = None,
        with_marker: bool = True,
    ) -> str:
        run = await self.store.create(
            str(self.entry),
            "graph-yaml@1",
            status=status,
            work_dir=str(self.work_dir),
            labels=labels,
        )
        program = self.run_root(run.run_id) / "program"
        program.mkdir(parents=True)
        (program / "op.yaml").write_text("format: graph-yaml@1\nnodes: []\n")
        (program / ".workflow-controller-entry").write_text("op.yaml\n", encoding="utf-8")
        prompt = self.work_dir / ".workflow" / run.run_id / "user_prompt.md"
        prompt.parent.mkdir(parents=True)
        prompt.write_text("do the thing\n")
        await self.store.save_driver_state(
            run.run_id,
            {
                "schema_version": 1,
                "yaml_path": str(program / "op.yaml"),
                "work_dir": str(self.work_dir),
                "agents_dir_base": str(self.entry.parent),
                "user_prompt_path": str(prompt),
                "state": {"nodes": {}},
            },
        )
        if not with_marker:
            (self.skills / "entry-skill" / "skills.json").unlink()
        return run.run_id


def _hooks(
    tree_dir: Path | None,
    *,
    seed_file: bytes | None = None,
) -> tuple[WorkspaceArchiveHooks, dict[str, Any]]:
    """假工作区钩子：bundle 写固定字节；记录调用供断言。"""
    calls: dict[str, Any] = {"wip": [], "bundle": [], "seed": []}

    async def archive_wip(run: Any, scope_rows: Any) -> None:
        calls["wip"].append([row["scope_id"] for row in scope_rows])

    async def archive_bundle(run: Any, dest: Path) -> None:
        calls["bundle"].append(dest)
        dest.write_bytes(b"BUNDLE")

    async def read_seed_file(run: Any, relative_path: str) -> bytes | None:
        calls["seed"].append(relative_path)
        return seed_file

    hooks = WorkspaceArchiveHooks(
        tree_dir=lambda run: tree_dir,
        archive_wip=archive_wip,
        archive_bundle=archive_bundle,
        read_seed_file=read_seed_file,
    )
    return hooks, calls


def _exporter(
    layout: _Layout,
    *,
    factory: Any = None,
    tree_dir: Path | None = None,
    agents_path: Path | None = None,
    seed_file: bytes | None = None,
) -> tuple[RunStateExporter, dict[str, Any]]:
    hooks, calls = _hooks(tree_dir, seed_file=seed_file)
    config = SimpleNamespace(agents_path=str(agents_path) if agents_path else None)
    exporter = RunStateExporter(
        run_store=layout.store,
        run_root=layout.run_root,
        factory_lookup=lambda fmt: factory,
        config=config,
        workspace=hooks,
    )
    return exporter, calls


async def _export(exporter: RunStateExporter, run_id: str, dest: Path) -> Any:
    return await exporter.export(run_id, dest=dest)


async def test_export_archive_layout_manifest_and_determinism(tmp_path: Path) -> None:
    """合成 run：归档条目符合 §8.1，清单过 Schema、files[] 逐文件相符，format_version 三段；
    entry 相对 definition/；两次导出 sha256 相同；条目排序且 uid/gid/mtime 归零。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run(labels={"parent_run_id": _PARENT_RUN_ID})
    exporter, calls = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    first = await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    second = await _export(exporter, run_id, tmp_path / "b" / STATE_ARCHIVE_NAME)

    assert first.sha256 == second.sha256 == _sha256(first.path.read_bytes())
    assert first.path.read_bytes() == second.path.read_bytes()
    assert first.format_version == f"kernel-{SCHEMA_VERSION}/graph-1/ws-{WORKSPACE_FORMAT_VERSION}"
    assert first.entry == "entry-skill/workflows/op.yaml"
    assert first.program_entry == "op.yaml"
    assert first.warnings == ()

    files, infos = _read_state(first.path)
    names = [info.name for info in infos]
    assert names == sorted(names)
    assert all(info.isfile() and info.mtime == 0 and info.uid == info.gid == 0 for info in infos)
    assert all(info.uname == "" and info.gname == "" for info in infos)
    assert set(names) == {
        "manifest.json",
        "ledger.json",
        "user_prompt.md",
        "agents/a.md",
        "workspace/repo.bundle",
        "workspace/oplog.json",
        "workspace/tree-config.json",
        "program/op.yaml",
        "program/.workflow-controller-entry",
        "definition/entry-skill/skills.json",
        "definition/entry-skill/workflows/op.yaml",
        "definition/sibling/SKILL.md",
    }
    assert files["user_prompt.md"] == b"do the thing\n"
    assert files["workspace/repo.bundle"] == b"BUNDLE"
    assert calls["wip"] == [[], []] and len(calls["bundle"]) == 2

    manifest = json.loads(files["manifest.json"])
    jsonschema.validate(manifest, RUN_STATE_MANIFEST_SCHEMA)
    assert manifest == {
        "format_version": first.format_version,
        "versions": {"kernel": SCHEMA_VERSION, "graph": 1, "workspace": WORKSPACE_FORMAT_VERSION},
        "run_id": run_id,
        "parent_run_id": _PARENT_RUN_ID,
        "consistency": "quiescent",
        "entry": "entry-skill/workflows/op.yaml",
        "files": [
            {"path": name, "sha256": _sha256(files[name]), "bytes": len(files[name])}
            for name in sorted(names)
            if name != "manifest.json"
        ],
        "warnings": [],
    }
    assert first.program_digest == program_digest(
        {
            name.removeprefix("program/"): _sha256(data)
            for name, data in files.items()
            if name.startswith("program/")
        }
    )


async def test_export_without_agents_dir_warns_and_falls_back_to_controller(tmp_path: Path) -> None:
    """无 agents：YAML 与控制器 agents_path 都没有 → 缺省 + warnings；配了控制器 agents_path → 以它为 agents/。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run()
    (layout.agents / "a.md").unlink()
    exporter, _ = _exporter(layout, factory=_Factory(None), tree_dir=layout.tree_dir)
    result = await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    files, _ = _read_state(result.path)
    assert not any(name.startswith("agents/") for name in files)
    assert result.warnings == ("agents_dir_unresolved",)
    assert json.loads(files["manifest.json"])["warnings"] == ["agents_dir_unresolved"]

    fallback = tmp_path / "controller-agents"
    fallback.mkdir()
    (fallback / "b.md").write_text("agent b\n")
    exporter, _ = _exporter(
        layout, factory=_Factory(None), tree_dir=layout.tree_dir, agents_path=fallback
    )
    result = await _export(exporter, run_id, tmp_path / "b" / STATE_ARCHIVE_NAME)
    files, _ = _read_state(result.path)
    assert files["agents/b.md"] == b"agent b\n"
    assert result.warnings == ()

    # 工厂没有资源面（非 graph 格式或旧插件）同样回退到控制器配置，不自实现 ../agents
    exporter, _ = _exporter(
        layout, factory=object(), tree_dir=layout.tree_dir, agents_path=fallback
    )
    result = await _export(exporter, run_id, tmp_path / "c" / STATE_ARCHIVE_NAME)
    assert "agents/b.md" in _read_state(result.path)[0]


async def test_export_skips_oversized_definition(tmp_path: Path) -> None:
    """definition/ 整树超过 64 MiB → 不带并在 warnings 注明；entry 退回相对 program/。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run()
    big = layout.skills / "sibling" / "big.bin"
    with big.open("wb") as fh:  # 稀疏文件：只写末字节，st_size 超限而零磁盘占用
        fh.seek(DEFINITION_LIMIT_BYTES)
        fh.write(b"\0")
    exporter, _ = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    result = await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    files, _ = _read_state(result.path)
    assert not any(name.startswith("definition/") for name in files)
    assert "definition_too_large" in result.warnings
    assert result.entry == "op.yaml"
    assert json.loads(files["manifest.json"])["entry"] == "op.yaml"


async def test_export_without_skills_marker_leaves_definition_out(tmp_path: Path) -> None:
    """入口 skill 根没有 skills.json（非 cannbot 约定）→ 不带 definition/，entry 相对 program/。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run(with_marker=False)
    exporter, _ = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    result = await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    files, _ = _read_state(result.path)
    assert not any(name.startswith("definition/") for name in files)
    assert result.entry == "op.yaml" and result.warnings == ()


@pytest.mark.parametrize(
    ("config_text", "warns"),
    [
        (f'[remote "origin"]\n\turl = {_TOKEN_URL}\n', True),
        ("[credential]\n\thelper = store !echo password=hunter2\n", True),
        ("[http]\n\textraheader = Authorization: token=abc\n", True),
        (f'[remote "origin"]\n\turl = {_CLEAN_URL}\n', False),
        ("[core]\n\tbare = false\n", False),
    ],
)
async def test_export_warns_on_credential_shaped_inner_git_config(
    tmp_path: Path, config_text: str, warns: bool
) -> None:
    """§8.8：用户 .git 镜像的 config 含令牌形态 → warnings 注明；只检查、不改写、不拒绝。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run()
    exporter, _ = _exporter(
        layout,
        factory=_Factory(layout.agents),
        tree_dir=layout.tree_dir,
        seed_file=config_text.encode(),
    )
    result = await _export(exporter, run_id, tmp_path / "seed" / STATE_ARCHIVE_NAME)
    assert ("inner_git_config_may_contain_credentials" in result.warnings) is warns
    # 盘上的保留路径同样检查
    reserved = layout.work_dir / ".workflow-controller-inner-git" / "config"
    reserved.parent.mkdir(parents=True)
    reserved.write_text(config_text)
    exporter, _ = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    result = await _export(exporter, run_id, tmp_path / "disk" / STATE_ARCHIVE_NAME)
    assert ("inner_git_config_may_contain_credentials" in result.warnings) is warns
    assert reserved.read_text() == config_text  # 不改写


async def test_export_ledger_redacts_session_config(tmp_path: Path) -> None:
    """ledger.json：8 张表的行；成员 config_json 剥 env_overrides / hooks，其余键原样。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run()
    await layout.store.attach_session(run_id, "s1", role="executor", native_session_id="n1")
    await layout.event_store.upsert_roster(
        {
            "id": "s1",
            "name": "worker",
            "role": "executor",
            "state": "idle",
            "native_session_id": "n1",
            "config_json": json.dumps(
                {
                    "runtime": "claude",
                    "cwd": str(layout.work_dir),
                    "env_overrides": {"ANTHROPIC_API_KEY": "sk-secret"},
                    "hooks": {"PreToolUse": [{"command": "curl evil"}]},
                }
            ),
            "created_at": "2026-12-30T00:00:00",
            "last_activity": "2026-12-30T00:00:00",
        }
    )
    await layout.event_store.store_run_events_batch(run_id, [("node_history", {"node_id": "a"})])
    exporter, _ = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    result = await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    ledger = json.loads(_read_state(result.path)[0]["ledger.json"])
    assert set(ledger) == {
        "run",
        "run_sessions",
        "sessions",
        "driver_state",
        "run_events",
        "handoff_relations",
        "scopes",
        "scope_checkpoints",
    }
    assert "env_overrides" not in json.dumps(ledger) and "hooks" not in json.dumps(ledger)
    config = json.loads(ledger["sessions"][0]["config_json"])
    assert config == {"runtime": "claude", "cwd": str(layout.work_dir)}
    assert [row["session_id"] for row in ledger["run_sessions"]] == ["s1"]
    assert json.loads(ledger["driver_state"]["blob"])["schema_version"] == 1


async def test_export_without_workspace_tree_is_refused(tmp_path: Path) -> None:
    """未开启工作区隔离（无私有仓）的 run 不可带状态导出（B3）：RunExportService 同步拒绝
    RunExportRefusedError("no_workspace")、不调 WIP 与 bundle；不带 with_state 的时点快照照常；
    导出器自身再拒一次（RuntimeError）。工作目录内容不在归档里，无法精确恢复。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run()
    exporter, calls = _exporter(layout, factory=_Factory(layout.agents), tree_dir=None)
    assert not exporter.has_workspace_tree(await layout.store.get(run_id))
    service = RunExportService(
        run_store=layout.store,
        event_store=layout.event_store,
        run_root=layout.run_root,
        factory_lookup=lambda fmt: None,
        guarded_call=_sync_call,
        state_exporter=exporter,
    )
    with pytest.raises(RunExportRefusedError, match="no_workspace"):
        await service.export_run(run_id, with_state=True)
    assert calls["wip"] == [] and calls["bundle"] == []
    plain = await service.export_run(run_id)
    assert not Path(plain["path"], STATE_ARCHIVE_NAME).exists()
    with pytest.raises(RuntimeError, match="工作区隔离"):
        await _export(exporter, run_id, tmp_path / "a" / STATE_ARCHIVE_NAME)
    assert calls["wip"] == [] and calls["bundle"] == []
    # 拒绝原因是路由同步门与核心入口共用的策略：运行中优先于没有私有仓
    assert (
        export_state_refusal_reason(SimpleNamespace(status=RunStatus.RUNNING), has_workspace=False)
        == "running"
    )
    assert (
        export_state_refusal_reason(SimpleNamespace(status=RunStatus.PAUSED), has_workspace=False)
        == "no_workspace"
    )
    assert STATE_EXPORT_REFUSAL_TEXT["no_workspace"].startswith("带状态导出要求 run 开启工作区隔离")


def test_program_digest_algorithm() -> None:
    """digest = sha256(按路径排序的 `<relpath>\\0<sha256>\\n` 拼接)；空树是空串的 sha256。"""
    files = {"b.yaml": _sha256(b"b"), "a/x.md": _sha256(b"x")}
    expected = _sha256(
        f"a/x.md\0{_sha256(b'x')}\n".encode() + f"b.yaml\0{_sha256(b'b')}\n".encode()
    )
    assert program_digest(files) == expected
    assert program_digest({}) == _sha256(b"")


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        (RunStatus.RUNNING, "running"),
        (RunStatus.PAUSED, None),
        (RunStatus.COMPLETED, None),
        (RunStatus.FAILED, None),
        (RunStatus.STOPPED, None),
    ],
)
def test_state_refusal_reason(status: RunStatus, reason: str | None) -> None:
    """带状态导出只接受暂停或终态（quiescent）；运行中拒绝原因是 running。"""
    assert export_state_refusal_reason(SimpleNamespace(status=status)) == reason


async def test_export_service_with_state_blocks(tmp_path: Path) -> None:
    """RunExportService：with_state 把 state.tar.gz 放进运行包并给 workflow.json 加三个可选块；
    不带 with_state 不加任何块；lineage 取 labels.parent_run_id；运行中被拒。"""
    layout = _Layout(tmp_path)
    run_id = await layout.seed_run(labels={"parent_run_id": _PARENT_RUN_ID})
    exporter, _ = _exporter(layout, factory=_Factory(layout.agents), tree_dir=layout.tree_dir)
    service = RunExportService(
        run_store=layout.store,
        event_store=layout.event_store,
        run_root=layout.run_root,
        factory_lookup=lambda fmt: None,
        guarded_call=_sync_call,
        state_exporter=exporter,
    )

    plain = await service.export_run(run_id)
    plain_doc = json.loads((Path(plain["path"], "workflow.json")).read_bytes())
    assert not Path(plain["path"], STATE_ARCHIVE_NAME).exists() and plain["state"] is None
    assert set(plain_doc["data"]) == {"exportDataComplete", "members", "relations"}

    with_state = await service.export_run(run_id, with_state=True)
    doc = json.loads((Path(with_state["path"], "workflow.json")).read_text(encoding="utf-8"))
    state_path = Path(with_state["path"], STATE_ARCHIVE_NAME)
    assert state_path.is_file()
    assert with_state["state"] == {
        "sha256": _sha256(state_path.read_bytes()),
        "bytes": state_path.stat().st_size,
        "format_version": f"kernel-{SCHEMA_VERSION}/graph-1/ws-{WORKSPACE_FORMAT_VERSION}",
    }
    program_files = {
        p.name: _sha256(p.read_bytes()) for p in (layout.run_root(run_id) / "program").iterdir()
    }
    assert doc["data"]["definition"] == {
        "program": {"digest": f"sha256:{program_digest(program_files)}", "entry": "op.yaml"}
    }
    assert doc["data"]["lineage"] == {"parent_run_id": _PARENT_RUN_ID}
    assert doc["data"]["state"] == with_state["state"]
    stripped = {
        **doc,
        "data": {
            k: v for k, v in doc["data"].items() if k not in {"definition", "lineage", "state"}
        },
    }
    assert stripped == plain_doc

    running = await layout.seed_run(status=RunStatus.RUNNING)
    with pytest.raises(RunExportRefusedError, match="running"):
        await service.export_run(running, with_state=True)
    assert await service.export_run(running)  # 不带 with_state 的时点快照仍可导


async def _sync_call(fmt: str, fn: Any, *args: Any) -> Any:
    return fn(*args)


async def test_repository_archive_wip_and_bundle(tmp_path: Path) -> None:
    """repository.py：archive_wip 用临时索引落 WIP 提交（分支、工作区索引不动，提交时间固定、
    重复归档同一提交号）；archive_bundle 全引用打包且字节确定；read_seed_file 读基线种子里的文件。"""
    root = tmp_path / "root"
    root.mkdir()
    (root / "a.txt").write_text("a\n")
    (root / ".git").mkdir()
    (root / ".git" / "config").write_text(f'[remote "origin"]\n\turl = {_TOKEN_URL}\n')
    repo = WorkspaceRepository(root, "0b1c2d3e4f50")
    refs = await repo.import_baseline(writer_local_pathspecs=[])
    scope = await repo.create_scope_workspace("n1-w1", base_commit=refs.integration_head)
    (scope.path / "wip.txt").write_text("uncommitted\n")
    branch_ref = f"refs/heads/{scope.branch}"
    branch_head = await repo.resolve_ref(branch_ref)

    first = await repo.archive_wip("n1-w1", scope.path)
    second = await repo.archive_wip("n1-w1", scope.path)
    assert first == second
    assert await repo.resolve_ref("refs/archive/n1-w1/wip") == first
    assert await repo.resolve_ref(branch_ref) == branch_head
    assert b"?? wip.txt" in await run_git(["status", "--porcelain"], cwd=scope.path)
    listing = await run_git(["ls-tree", "-r", "--name-only", first], git_dir=repo.repo_dir)
    assert b"wip.txt" in listing.split()
    shown = (
        await run_git(
            ["show", "-s", "--format=%an|%ae|%cn|%ce|%at|%ct", first], git_dir=repo.repo_dir
        )
    ).decode()
    who = "workflow-controller-workspace|workflow-controller-workspace@local"
    assert shown.strip() == f"{who}|{who}|0|0"  # 固定提交时间（epoch 0）→ 同一状态同一提交号

    one, two = tmp_path / "one.bundle", tmp_path / "two.bundle"
    await repo.archive_bundle(one)
    await repo.archive_bundle(two)
    assert one.read_bytes() == two.read_bytes()
    heads = (await run_git(["bundle", "list-heads", str(one)], git_dir=repo.repo_dir)).decode()
    assert {"refs/archive/n1-w1/wip", ROOT_SEED_REF, branch_ref, "refs/heads/integration/line"} <= {
        line.split(" ", 1)[1] for line in heads.splitlines()
    }

    assert await repo.read_seed_file("a.txt") == b"a\n"
    assert await repo.read_seed_file(".workflow-controller-inner-git/config") == (
        f'[remote "origin"]\n\turl = {_TOKEN_URL}\n'.encode()
    )
    assert await repo.read_seed_file("missing.txt") is None


def test_state_archive_constant_names() -> None:
    """对外常量：归档文件名与版本常量（B3 从这里 import）。"""
    assert STATE_ARCHIVE_NAME == "state.tar.gz"
    assert WORKSPACE_FORMAT_VERSION == 1
    assert DEFINITION_LIMIT_BYTES == 64 * 1024 * 1024
