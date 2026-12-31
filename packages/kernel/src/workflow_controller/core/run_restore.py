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

"""运行状态归档恢复服务——在目标实例新建一个暂停的 run（设计稿 §8.3 五步）。

校验（清单过 Schema、逐文件 sha256、tar 条目只允许相对路径的普通文件、复合版本门相等、
bundle 在一次性空仓里校验；任一不符 ``RestoreIncompatibleError``、零写入）→ 定工作目录
（脏目录与被活动 run 占用都拒绝，显式 ``reset`` 才放行：覆盖与集成线不符的内容并删掉未跟踪且未被
忽略的文件，永不碰用户 ``.git``）→ 铸新身份
（成员会话冲突拒绝）→ 重定位并物化（§8.4 八处路径映射、驱动快照经 ``rebase_snapshot`` 钩子
改写、私有仓从 bundle 重建、根检出、``status.json`` 三键重写并落账、作用域 worktree 与 WIP）
→ 记录单事务导入并复用 boot 恢复链重建驱动。步 2 之后失败即回滚本次写入，工作目录本身不删；
``<runs_root>/.restore-journal.jsonl`` 以归档 sha256 记每次尝试，重试先清理上次失败留下的目录。
工作区核心与 git 子进程只经协调器注入的私有仓动作面触达，本模块不 import ``core.workspace``。
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import json
import logging
import shutil
import tarfile
import uuid
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import jsonschema

from workflow_controller.core.run_state_export import (
    LEDGER_NAME,
    MANIFEST_NAME,
    STATE_ARCHIVE_NAME,
    WORKSPACE_FORMAT_VERSION,
)
from workflow_controller.core.runs import (
    SCHEMA_VERSION,
    LedgerSlice,
    RestoreConflictError,
    RunNotFoundError,
)
from workflow_controller.core.schemas import RUN_STATE_MANIFEST_SCHEMA
from workflow_controller.core.status_maps import TERMINAL_STATUSES
from workflow_controller.plugin.run_driver import remap_path

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from workflow_controller.core.runs import RunStore

logger = logging.getLogger(__name__)

JOURNAL_NAME = ".restore-journal.jsonl"
# 回执的固定声明：runner 版本、工具链、全局 skills、凭据都不在核对范围（设计稿 §8.8）
W_ENVIRONMENT_UNVERIFIED = "environment_unverified"
W_ROOT_NOT_CLEAN = "root_checkout_not_clean"

_STAGING_DIR = ".restore-staging"
_BUNDLE = "workspace/repo.bundle"
_TREE_CONFIG = "workspace/tree-config.json"
_TREE_OPLOG = "workspace/oplog.json"
_RUN_ROOT_TREES = ("program", "definition", "agents")
_LIVE_SCOPE_STATES = frozenset({"active", "awaiting_integration"})
_RUN_ID_FOR_ROOT = "0" * 12  # 借 run 根函数取 runs 根的占位标识
_RESTORE_COMMIT_MESSAGE = "restore: rebind workflow status"
# §8.4 第 7、8 处：工作区里不在记录的两个文件，由本服务重写并落账；与集成线比对时略过
_STATUS_FILE = Path(".workflow") / "status.json"
_STATUS_KEYS = ("workflow", "work_dir", "user_prompt")
_REBIND_EXCLUDES = (":(exclude).workflow/status.json", ":(exclude,glob).workflow/*/user_prompt.md")
_UNPACK_CHUNK = 1024 * 1024  # 解包的读写块：成员按块落盘，不整体进内存


class RestoreIncompatibleError(ValueError):
    """归档与本 controller 不兼容或已损坏（版本门、Schema、摘要、tar 条目、bundle）：零写入；
    步 5 的驱动无法重建（本机没有该格式的驱动工厂等）同类拒绝，但回滚本次写入。"""


class RestoreWorkdirError(RuntimeError):
    """工作目录不可用：相对集成线有未提交改动（显式 reset 才放行）或已被其他活动 run 占用。"""


@dataclass(frozen=True)
class RestoreResult:
    """一次恢复的产物事实（端点 201 的响应体）。"""

    run_id: str
    parent_run_id: str
    work_dir: str
    warnings: tuple[str, ...]


class RestoreWorkspace(Protocol):
    """一棵作用域树的私有仓在恢复时的动作面（实现住 repository.py；git 子进程只在那里）。"""

    tree_dir: Path

    @staticmethod
    async def verify_bundle(bundle: Path, scratch_dir: Path) -> None: ...
    async def init_from_bundle(self, bundle: Path) -> None: ...
    async def checkout_root(self) -> None: ...
    async def clean_untracked(self) -> None: ...
    async def root_matches_line(
        self, exclude_pathspecs: Sequence[str] = (), *, missing_ok: bool = False
    ) -> bool: ...
    async def rebuild_worktrees(self, specs: Sequence[tuple[str, Path, str]]) -> None: ...
    async def commit_root_files(self, paths: Sequence[Path], message: str) -> str: ...


@dataclass(frozen=True)
class _Plan:
    """一次恢复的重定位事实：新身份、落点、路径映射（旧 → 新）、status 三键新值与要重建的 worktree。"""

    new_run_id: str
    run_root: Path
    work_root: Path
    old_run_root: Path
    prompt_path: Path | None  # 新 user_prompt.md（归档带了提示或快照带路径才有）
    stale_prompt: Path | None  # 旧 user_prompt.md 在新根目录里的落点（检出后删除并落账）
    status_values: dict[str, str]
    path_map: dict[str, str]
    worktrees: tuple[tuple[str, Path, str], ...]


@dataclass(frozen=True)
class _Attempt:
    """journal 的一行：一次尝试留下的身份与目录。"""

    archive_sha256: str
    new_run_id: str
    run_root: str
    work_dir: str
    at: str


def _prune_empty(path: Path, stop: Path) -> None:
    """删掉 path 起向上直到 stop（不含）的空目录：零写入不留空壳目录。"""
    while path != stop and path.is_dir() and not any(path.iterdir()):
        path.rmdir()
        path = path.parent


def _journal_entries(path: Path) -> list[_Attempt]:
    """读 journal；文件不在返回空，损坏行跳过（不阻断恢复）。"""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    entries = []
    for line in lines:
        try:
            entries.append(_Attempt(**json.loads(line)))
        except (TypeError, ValueError):
            continue
    return entries


def _journal_append(path: Path, plan: _Plan, digest: str) -> None:
    """记一次尝试（物化之前写：中途崩溃后重试据此清理）。"""
    entry = _Attempt(
        archive_sha256=digest,
        new_run_id=plan.new_run_id,
        run_root=str(plan.run_root),
        work_dir=str(plan.work_root),
        at=datetime.now(tz=UTC).isoformat(),
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(dataclasses.asdict(entry)) + "\n")


def _journal_discard(dead: Sequence[_Attempt]) -> None:
    """清掉同一归档的死尝试（run 已不在记录库：失败回滚或崩溃于导入前）留下的 run 根、树目录
    与提示目录——工作目录本身不删（可能是用户的）。成功的尝试留在 journal 里审计。"""
    for entry in dead:
        work = Path(entry.work_dir)
        shutil.rmtree(entry.run_root, ignore_errors=True)
        RunRestoreService._discard_dirs(
            work / ".workflow-controller" / "scopes" / entry.new_run_id,
            work / ".workflow" / entry.new_run_id,
            work,
        )


class RunRestoreService:
    """恢复编排：五步顺序推进；步 2 之后任何一步失败都回滚本次写入。"""

    def __init__(
        self,
        *,
        run_store: RunStore,
        run_root_fn: Callable[[str], Path],
        coordinator: Any,
        factory_lookup: Callable[[str], Any],
        guarded_call: Callable[..., Awaitable[Any]],
        workspace_for: Callable[[Path, str], RestoreWorkspace],
        workspace_error: type[Exception],
    ) -> None:
        self._run_store = run_store
        self._run_root_fn = run_root_fn
        self._coordinator = coordinator
        self._factory_lookup = factory_lookup
        self._guarded_call = guarded_call
        self._workspace_for = workspace_for
        self._workspace_error = workspace_error

    async def restore(
        self, source_dir: Path, *, work_dir: str | None = None, reset: bool = False
    ) -> RestoreResult:
        """把运行包目录（或 state.tar.gz 本身）恢复为暂停态的新 run。"""
        archive = _state_archive(Path(source_dir))
        digest = await asyncio.to_thread(_file_sha256, archive)
        staging = self._runs_root() / _STAGING_DIR / uuid.uuid4().hex
        staging.mkdir(parents=True)
        try:
            unpacked = staging / "files"
            files = await asyncio.to_thread(_unpack_archive, archive, unpacked)
            # 步 1 校验：清单、摘要、条目、版本门（归档自洽 + 本机工厂的快照版本）、bundle 真取一遍；
            # 逐文件 sha256 与 Schema 校验是 CPU 段，大归档不放事件循环上
            manifest, ledger, blob = await asyncio.to_thread(_validate_files, unpacked, files)
            self._assert_snapshot_version(ledger, blob)
            # 步 2 / 步 3 的零写入检查：目录落点、目录被活动 run 占用、成员会话冲突
            work_root = self._resolve_work_root(ledger, work_dir)
            await self._assert_workdir_free(work_root)
            await self._assert_sessions_free(ledger)
            new_run_id = uuid.uuid4().hex[:12]
            plan = _plan(
                ledger,
                blob,
                manifest,
                unpacked,
                new_run_id=new_run_id,
                run_root=self._run_root_fn(new_run_id),
                work_root=work_root,
            )
            workspace = self._workspace_for(work_root, new_run_id)
            await self._repo(workspace.verify_bundle, unpacked / _BUNDLE, staging / "verify.git")
            # journal 先于任何落盘：此后任何一步失败都回滚；崩溃留下的目录由重试按 journal 清理
            journal = self._runs_root() / JOURNAL_NAME
            dead = []
            for prior in await asyncio.to_thread(_journal_entries, journal):
                if prior.archive_sha256 == digest and not await self._run_exists(prior.new_run_id):
                    dead.append(prior)
            await asyncio.to_thread(_journal_discard, dead)
            await asyncio.to_thread(_journal_append, journal, plan, digest)
            warnings = [*(manifest["warnings"]), W_ENVIRONMENT_UNVERIFIED]
            try:
                # 步 4：私有仓从 bundle 重建后才能与集成线比对（脏目录 409）
                await self._repo(workspace.init_from_bundle, unpacked / _BUNDLE)
                if not reset and not await self._repo(
                    workspace.root_matches_line, _REBIND_EXCLUDES, missing_ok=True
                ):
                    raise RestoreWorkdirError(
                        f"工作目录相对集成线有未提交改动，显式 reset 才放行：{work_root}"
                    )
                # 物化：根检出（reset 时再清未跟踪文件）→ run 根与树目录文件 → 提示与 status.json 落账
                # → worktree 与 WIP
                await self._repo(workspace.checkout_root)
                if reset:
                    # reset = 让目录等于归档状态：read-tree 只覆盖集成线上的文件，未跟踪的留在原地，
                    # 回滚受理前的根检出干净检查（git status）会把它们算脏
                    await self._repo(workspace.clean_untracked)
                touched = await asyncio.to_thread(
                    _materialize_files, unpacked, plan, workspace.tree_dir
                )
                await self._repo(workspace.commit_root_files, touched, _RESTORE_COMMIT_MESSAGE)
                await self._repo(workspace.rebuild_worktrees, plan.worktrees)
                # 步 5：记录单事务导入，复用 boot 恢复链重建驱动（停在暂停态）
                await self._import(ledger, blob, plan, digest)
                try:
                    await self._coordinator.recover_run(new_run_id)
                except RuntimeError as e:
                    # 本机没有该格式的驱动工厂 / 无快照可恢复 / 工厂 restore 失败：归档与本 controller
                    # 不配套，按不兼容拒绝（端点 422），由外层回滚本次写入
                    raise RestoreIncompatibleError(f"驱动无法重建：{e}") from e
                if plan.prompt_path is not None and plan.prompt_path.is_file():
                    # 归档没带提示文件时驱动重建会补建，同样落账
                    await self._repo(
                        workspace.commit_root_files, [plan.prompt_path], _RESTORE_COMMIT_MESSAGE
                    )
                # clean 之后仍与集成线不符就告警（例如保留下来的嵌套 git 仓）；与回滚受理前的
                # git status 同语义
                if not await self._repo(workspace.root_matches_line):
                    warnings.append(W_ROOT_NOT_CLEAN)
            except BaseException:
                await self._rollback(plan, workspace)
                raise
            logger.info("恢复 run %s（来源 %s）", new_run_id, manifest["run_id"])
            return RestoreResult(
                run_id=plan.new_run_id,
                parent_run_id=str(manifest["run_id"]),
                work_dir=str(work_root),
                warnings=tuple(warnings),
            )
        finally:
            await asyncio.to_thread(shutil.rmtree, staging, ignore_errors=True)

    async def _repo(self, call: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        """步 1 / 步 4 的私有仓动作：失败一律按"归档不可用"拒绝（端点 → 422）。私有仓的错误
        类型住工作区核心、由协调器注入，本模块不 import 它。"""
        try:
            return await call(*args, **kwargs)
        except self._workspace_error as e:
            raise RestoreIncompatibleError(f"私有仓操作失败：{e}") from e

    def _assert_snapshot_version(self, ledger: LedgerSlice, blob: Mapping[str, Any]) -> None:
        """版本门的 graph 段对本机工厂：工厂声明了 ``snapshot_schema_version``
        （SDK ``RunDriverSnapshotVersion``）时，归档快照的 ``schema_version`` 必须相等；归档
        自身三段一致已在步 1 核过，没有声明的工厂也只核那一步。"""
        fmt = str(ledger.run.get("format") or "")
        local = getattr(self._factory_lookup(fmt), "snapshot_schema_version", None) if fmt else None
        archive_version = blob.get("schema_version") or 0
        if local is not None and local != archive_version:
            raise RestoreIncompatibleError(
                f"驱动快照版本不匹配：归档 graph-{archive_version}，本机 {fmt} 驱动 graph-{local}"
            )

    def _runs_root(self) -> Path:
        return self._run_root_fn(_RUN_ID_FOR_ROOT).parent

    async def _run_exists(self, run_id: str) -> bool:
        try:
            await self._run_store.get(run_id)
        except RunNotFoundError:
            return False
        return True

    def _resolve_work_root(self, ledger: LedgerSlice, work_dir: str | None) -> Path:
        """工作目录落点：显式给定优先，否则记录里的原路径（只在原机器有意义）。"""
        raw = work_dir or ledger.run.get("work_dir")
        if not raw:
            raise RestoreWorkdirError("归档没有工作目录，须显式给 work_dir")
        root = Path(str(raw)).expanduser().resolve()
        if root.exists() and not root.is_dir():
            raise RestoreWorkdirError(f"工作目录不是目录：{root}")
        return root

    async def _assert_workdir_free(self, work_root: Path) -> None:
        """同目录已有其他活动 run（非终态）→ 409。"""
        for run in await self._run_store.list_runs(include_implicit=True):
            same = run.work_dir and Path(run.work_dir).expanduser().resolve() == work_root
            if same and run.status not in TERMINAL_STATUSES:
                raise RestoreWorkdirError(f"工作目录已被活动 run {run.run_id} 占用：{work_root}")

    async def _assert_sessions_free(self, ledger: LedgerSlice) -> None:
        """成员会话 id 已在本库 → 409（记录导入事务里另有一道权威检查）。"""
        ids = {r["session_id"] for r in ledger.run_sessions} | {r["id"] for r in ledger.sessions}
        taken = {row.session_id for row in await self._run_store.list_run_affiliations()}
        hit = sorted(ids & taken)
        if hit:
            raise RestoreConflictError(
                f"成员会话 {hit[0]} 已存在于本库：同一份归档只能恢复一次（会话 id 不重铸）"
            )

    async def _import(self, ledger: LedgerSlice, blob: dict[str, Any], plan: _Plan, digest: str):
        """步 5 的记录段：驱动快照经钩子改写后随切片单事务导入（非终态落 paused）。"""
        fmt = str(ledger.run.get("format") or "")
        rebaser = getattr(self._factory_lookup(fmt), "rebase_snapshot", None) if fmt else None
        rebased = dict(blob)
        if blob and callable(rebaser):  # 工厂实现了 RunDriverRebaser 才改写快照
            result = await self._guarded_call(fmt, rebaser, blob, plan.path_map)
            rebased = dict(result) if isinstance(result, dict) else dict(blob)
        restore_paths = {
            key: value
            for key, value in (
                ("work_dir", ledger.run.get("work_dir")),
                ("program_ref", ledger.run.get("program_ref")),
                ("run_root", str(plan.old_run_root)),
            )
            if value
        }
        await self._run_store.import_ledger_slice(
            dataclasses.replace(
                ledger, driver_state={**ledger.driver_state, "blob": json.dumps(rebased)}
            ),
            new_run_id=plan.new_run_id,
            path_map=plan.path_map,
            status_override="paused",
            labels={
                "parent_state_id": digest,
                "restore_paths": json.dumps(restore_paths, sort_keys=True),
            },
        )

    async def _rollback(self, plan: _Plan, workspace: RestoreWorkspace) -> None:
        """失败回滚：记录已写则连 run 根一并删除（delete_run），再保险地清 run 根、树目录与提示目录；
        工作目录本身不删。"""
        with contextlib.suppress(Exception):
            await self._coordinator.delete_run(plan.new_run_id)
        await asyncio.to_thread(shutil.rmtree, plan.run_root, ignore_errors=True)
        await asyncio.to_thread(
            self._discard_dirs,
            workspace.tree_dir,
            plan.work_root / ".workflow" / plan.new_run_id,
            plan.work_root,
        )

    @staticmethod
    def _discard_dirs(tree_dir: Path, prompt_dir: Path | None, work_root: Path) -> None:
        """删树目录与提示目录并修剪空父目录（工作目录本身不动）。"""
        for path in (tree_dir, prompt_dir):
            if path is not None:
                shutil.rmtree(path, ignore_errors=True)
                _prune_empty(path.parent, work_root)


# ── 纯函数：解包、校验、重定位、物化 ──────────────────────────────────────


def _state_archive(source: Path) -> Path:
    """运行包目录里的 state.tar.gz，或直接给的就是它；不在即不兼容（端点的"无状态"）。"""
    candidate = source / STATE_ARCHIVE_NAME if source.is_dir() else source
    if not candidate.is_file():
        raise RestoreIncompatibleError(f"找不到 {STATE_ARCHIVE_NAME}：{source}")
    return candidate


def _file_sha256(path: Path) -> str:
    """流式算归档的 sha256：真实项目的状态包远大于夹具，不整体读进内存。"""
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _unpack_archive(archive: Path, dest: Path) -> dict[str, tuple[int, str]]:
    """逐条目解包到 dest 并返回 {相对路径: (字节数, sha256)}——边落盘边算，成员内容不进内存。
    条目安全：相对路径、不含 ..、只允许普通文件与目录（软链、硬链、设备等一律拒绝——归档器只写
    普通文件，树拷贝时文件软链取的是内容）。"""
    dest.mkdir(parents=True)
    files: dict[str, tuple[int, str]] = {}
    try:
        with tarfile.open(archive, "r:gz") as tf:
            for member in tf:
                name = member.name
                if name.startswith("/") or Path(name).is_absolute():
                    raise RestoreIncompatibleError(f"tar 条目是绝对路径：{name}")
                if ".." in Path(name).parts:
                    raise RestoreIncompatibleError(f"tar 条目含 ..：{name}")
                if not (member.isfile() or member.isdir()):
                    kind = "链接" if member.issym() or member.islnk() else "非常规文件"
                    raise RestoreIncompatibleError(f"tar 条目是{kind}：{name}")
                if not member.isfile():
                    continue  # 目录随首个文件创建
                stream = tf.extractfile(member)
                if stream is None:  # isfile 已保证；只为类型检查
                    continue
                target = dest / name
                target.parent.mkdir(parents=True, exist_ok=True)
                hasher, size = hashlib.sha256(), 0
                with target.open("wb") as out:
                    while chunk := stream.read(_UNPACK_CHUNK):
                        out.write(chunk)
                        hasher.update(chunk)
                        size += len(chunk)
                files[name] = (size, hasher.hexdigest())
    except (tarfile.TarError, OSError, EOFError, zlib.error) as e:
        # zlib.error 不是 OSError：deflate 流坏在文件内容区时 tarfile 原样抛出（坏在头部时它才包成
        # ReadError），以前逃到端点成 500；gzip.BadGzipFile 是 OSError 子类，已在列
        raise RestoreIncompatibleError(f"{STATE_ARCHIVE_NAME} 无法打开或解包：{e}") from e
    return files


def _validate_files(
    unpacked: Path, files: Mapping[str, tuple[int, str]]
) -> tuple[dict[str, Any], LedgerSlice, dict[str, Any]]:
    """步 1：清单过 Schema、文件集与摘要相符（字节数与 sha256 取自解包时的统计，不读回文件内容）、
    复合版本门相等、记录切片可读且与清单一致。只从 unpacked/ 读 manifest.json 与 ledger.json：
    后者是 8 张表的全部行，须整体进内存构造 LedgerSlice 再单事务导入。"""

    def read(name: str) -> bytes:
        return (unpacked / name).read_bytes()

    try:
        manifest = json.loads(read(MANIFEST_NAME))
    except (OSError, ValueError) as e:
        raise RestoreIncompatibleError(f"{MANIFEST_NAME} 缺失或不可解析") from e
    try:
        jsonschema.validate(manifest, RUN_STATE_MANIFEST_SCHEMA)
    except jsonschema.ValidationError as e:
        raise RestoreIncompatibleError(f"{MANIFEST_NAME} 不过 Schema：{e.message}") from e
    listed = {entry["path"]: entry for entry in manifest["files"]}
    if set(listed) != set(files) - {MANIFEST_NAME}:
        raise RestoreIncompatibleError("归档文件集与清单不符")
    for path, entry in listed.items():
        size, sha256 = files[path]
        if size != entry["bytes"] or sha256 != entry["sha256"]:
            raise RestoreIncompatibleError(f"文件摘要不符：{path}")
    for required in (LEDGER_NAME, _BUNDLE, _TREE_CONFIG):
        if required not in files:
            raise RestoreIncompatibleError(f"归档缺 {required}：无法精确恢复")
    try:
        ledger = LedgerSlice(**json.loads(read(LEDGER_NAME)))
        blob = json.loads(ledger.driver_state["blob"]) if ledger.driver_state.get("blob") else {}
    except (TypeError, ValueError, KeyError, AttributeError) as e:
        raise RestoreIncompatibleError(f"{LEDGER_NAME} 不是记录切片") from e
    if not isinstance(blob, dict) or ledger.run.get("run_id") != manifest["run_id"]:
        raise RestoreIncompatibleError("清单 run_id 与记录切片不符")
    expected = f"kernel-{SCHEMA_VERSION}/graph-{blob.get('schema_version') or 0}/ws-{WORKSPACE_FORMAT_VERSION}"
    versions = {
        "kernel": SCHEMA_VERSION,
        "graph": blob.get("schema_version") or 0,
        "workspace": WORKSPACE_FORMAT_VERSION,
    }
    if manifest["format_version"] != expected or manifest["versions"] != versions:
        raise RestoreIncompatibleError(
            f"format_version 不匹配：归档 {manifest['format_version']}，本 controller {expected}"
        )
    # yaml_path / agents_dir_base / user_prompt_path 是 graph 快照的约定字段（恢复时经工厂的
    # rebase_snapshot 钩子改写，见 _plan）；内核只认 yaml_path——run 根 program/ 下冻结副本的绝对路径，
    # 旧 run 根与程序定位都由它推出。相对路径在这里就拒，不留到步 5 驱动重建才失败
    yaml_path = Path(str(blob.get("yaml_path") or ""))
    if not manifest["entry"] or not yaml_path.is_absolute() or yaml_path.parent.name != "program":
        raise RestoreIncompatibleError("记录切片没有 run 根 program/ 下的入口程序（须为绝对路径）")
    return manifest, ledger, blob


def _plan(
    ledger: LedgerSlice,
    blob: Mapping[str, Any],
    manifest: Mapping[str, Any],
    unpacked: Path,
    *,
    new_run_id: str,
    run_root: Path,
    work_root: Path,
) -> _Plan:
    """§8.4 八处的旧 → 新映射。有 definition/ 时 program_ref 指进去，$SKILLS 才落在包内；
    agents_dir_base 随 program_ref 的目录走（它是相对 agents_dir 的解析基准，不是 agents 目录）。"""
    # blob 的 yaml_path / work_dir / agents_dir_base / user_prompt_path 是 graph 快照的约定字段
    # （设计稿 §8.4 第 2 处）：这里只为路径映射取旧值，改写由工厂的 rebase_snapshot 钩子完成
    run = ledger.run
    program_ref = run_root / ("definition" if (unpacked / "definition").is_dir() else "program")
    program_ref /= str(manifest["entry"])
    old_run_root = Path(str(blob["yaml_path"])).parents[1]
    old_work = str(run.get("work_dir") or "")
    blob_work = str(blob.get("work_dir") or "")
    old_prompt = str(blob.get("user_prompt_path") or "")
    new_work = str(work_root)
    prompt_path: Path | None = work_root / ".workflow" / new_run_id / "user_prompt.md"
    if not ((unpacked / "user_prompt.md").is_file() or old_prompt):
        prompt_path = None
    # 驱动的工作目录不在记录的工作目录之下时另起一条映射（常规情形被前缀规则覆盖）
    blob_elsewhere = "" if not blob_work or blob_work.startswith(old_work + "/") else blob_work
    # 旧树目录取归档里的原值字符串（子作用域 workspace_ref 的前缀），不在本机 resolve：A 侧
    # work_dir 含软链时两台机器的解析结果可能不同，键对不上整段映射就落空
    old_tree_dir = next(
        (
            Path(str(row["workspace_ref"]).rpartition("|")[0]).parents[1]
            for row in ledger.scopes
            if row.get("scope_kind") != "root"
            and "/workspaces/" in str(row.get("workspace_ref") or "")
        ),
        Path(blob_work or old_work) / ".workflow-controller" / "scopes" / str(run["run_id"]),
    )
    pairs = (
        (old_work, new_work),
        (str(Path(old_work).resolve()) if old_work else "", new_work),
        (blob_elsewhere, new_work),
        (str(old_tree_dir), str(work_root / ".workflow-controller" / "scopes" / new_run_id)),
        (str(old_run_root), str(run_root)),
        (str(run.get("program_ref") or ""), str(program_ref)),
        (str(blob.get("agents_dir_base") or ""), str(program_ref.parent)),
        (old_prompt, str(prompt_path) if prompt_path else ""),
    )
    path_map = {old: new for old, new in pairs if old and new}
    stale_prompt = None
    for base in filter(
        None, dict.fromkeys((str(Path(old_work).resolve()) if old_work else "", old_work))
    ):
        if old_prompt.startswith(base + "/"):  # 旧提示在旧工作目录之下 → 检出后在新根目录里删除
            stale_prompt = work_root / old_prompt[len(base) + 1 :]
            break
    status_values = {
        "workflow": str(program_ref),
        "work_dir": remap_path(blob_work, path_map) or new_work,
        **({"user_prompt": str(prompt_path)} if prompt_path else {}),
    }
    worktrees = []
    for row in ledger.scopes:
        if row.get("scope_kind") == "root" or row.get("state") not in _LIVE_SCOPE_STATES:
            continue
        path, _, branch = str(remap_path(str(row.get("workspace_ref") or ""), path_map)).rpartition(
            "|"
        )
        if path and branch:
            worktrees.append((str(row["scope_id"]), Path(path), branch))
    return _Plan(
        new_run_id=new_run_id,
        run_root=run_root,
        work_root=work_root,
        old_run_root=old_run_root,
        prompt_path=prompt_path,
        stale_prompt=stale_prompt,
        status_values=status_values,
        path_map=path_map,
        worktrees=tuple(worktrees),
    )


def _materialize_files(unpacked: Path, plan: _Plan, tree_dir: Path) -> list[Path]:
    """run 根三个目录、树目录簿记（root_dir 改写）、新提示文件、旧提示删除、status.json 三键
    重写；返回触及的根目录文件（提交到集成线用）。小文件从 unpacked/ 读盘，其余按文件复制，不经内存。"""
    for name in _RUN_ROOT_TREES:
        if (unpacked / name).is_dir():
            shutil.copytree(unpacked / name, plan.run_root / name, dirs_exist_ok=True)
    tree_dir.mkdir(parents=True, exist_ok=True)
    config = json.loads((unpacked / _TREE_CONFIG).read_text(encoding="utf-8"))
    config["root_dir"] = remap_path(config.get("root_dir"), plan.path_map) or str(plan.work_root)
    (tree_dir / Path(_TREE_CONFIG).name).write_text(
        json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    if (unpacked / _TREE_OPLOG).is_file():
        shutil.copyfile(unpacked / _TREE_OPLOG, tree_dir / Path(_TREE_OPLOG).name)
    touched: list[Path] = []
    if plan.prompt_path is not None:
        plan.prompt_path.parent.mkdir(parents=True, exist_ok=True)
        if (unpacked / "user_prompt.md").is_file():
            shutil.copyfile(unpacked / "user_prompt.md", plan.prompt_path)
            touched.append(plan.prompt_path)
    if plan.stale_prompt is not None and plan.stale_prompt.is_file():
        plan.stale_prompt.unlink()
        with contextlib.suppress(OSError):
            plan.stale_prompt.parent.rmdir()  # 空目录（目录名嵌旧 run_id）一并清掉
        touched.append(plan.stale_prompt)
    if _rewrite_status(plan.work_root / _STATUS_FILE, plan.status_values):
        touched.append(plan.work_root / _STATUS_FILE)
    return touched


def _rewrite_status(path: Path, values: Mapping[str, str]) -> bool:
    """重写 status.json 三键为新值（只改文件里已有的键）；文件不在、损坏或没有这三键时不写。"""
    try:
        existing = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None
    except ValueError:
        return False
    if not isinstance(existing, dict) or not any(key in existing for key in _STATUS_KEYS):
        return False
    existing.update({key: values[key] for key in _STATUS_KEYS if key in existing and key in values})
    path.write_text(json.dumps(existing, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return True
