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

"""运行状态归档导出器——state.tar.gz 的确定性装配（设计稿 §8.1 / §8.2）。

一个暂停或终态 run 的精确状态打成**一个** ``state.tar.gz``：清单、记录切片（B1）、冻结程序、
可选的 ``$SKILLS`` 根、用户提示、agents、工作区私有仓 bundle 与树目录簿记；
同一 run 同一状态两次导出字节相同。不碰工作区核心（WIP、bundle 与种子读取由协调器注入），
不出现 git 子进程；agents 目录经驱动工厂的可选资源面复用运行时翻译，核心不自实现回退。
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import gzip
import hashlib
import io
import json
import os
import re
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.core.runs import SCHEMA_VERSION
from workflow_controller.plugin.run_export import RunExportRequest

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence

    from workflow_controller.core.runs import RunRecord, RunStore

    _Source = bytes | Path

WORKSPACE_FORMAT_VERSION = 1
STATE_ARCHIVE_NAME = "state.tar.gz"
MANIFEST_NAME = "manifest.json"
LEDGER_NAME = "ledger.json"
# definition/（$SKILLS 根整树）的体量上限：超过则不带并在 warnings 注明
DEFINITION_LIMIT_BYTES = 64 * 1024 * 1024
CONSISTENCY = "quiescent"
# 树拷贝不带的目录：版本库内部（不是程序资产，且可能含凭据）与字节码缓存（跨机器必然漂移）
_SKIP_DIRS = frozenset({".git", "__pycache__"})
_FROZEN_ENTRY_MARKER = ".workflow-controller-entry"
_INNER_GIT_CONFIG = ".workflow-controller-inner-git/config"
_TREE_FILES = ("oplog.json", "tree-config.json")
# §8.8 令牌形态：带凭据的远端地址、token= / password=
_CREDENTIAL_PATTERNS = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (r"https?://[^/@\s]+@", r"\btoken\s*=", r"\bpassword\s*=")
)
W_AGENTS_UNRESOLVED = "agents_dir_unresolved"
W_DEFINITION_TOO_LARGE = "definition_too_large"
W_CREDENTIALS = "inner_git_config_may_contain_credentials"


def program_digest(files: Mapping[str, str]) -> str:
    """冻结程序摘要：``program/`` 下 (相对路径, sha256) 按路径排序后的 ``<relpath>\\0<sha256>\\n`` 拼接再取 sha256。"""
    joined = "".join(f"{rel}\0{sha}\n" for rel, sha in sorted(files.items()))
    return hashlib.sha256(joined.encode()).hexdigest()


def credential_warning(*texts: str | bytes | None) -> bool:
    """任一文本含令牌形态即为真（只检查、不改写、不拒绝）。"""
    decoded = [t.decode("utf-8", "replace") if isinstance(t, bytes) else t for t in texts if t]
    return any(p.search(text) for text in decoded for p in _CREDENTIAL_PATTERNS)


@dataclass(frozen=True)
class WorkspaceArchiveHooks:
    """协调器注入的工作区归档动作（实现住 repository.py）：``tree_dir`` 为 None 表示无私有仓
    （未开启工作区隔离）；其余依次为打 WIP 提交、全引用打包到给定路径、读基线种子树里的文件。"""

    tree_dir: Callable[[RunRecord], Path | None]
    archive_wip: Callable[[RunRecord, Sequence[Mapping[str, Any]]], Awaitable[None]]
    archive_bundle: Callable[[RunRecord, Path], Awaitable[None]]
    read_seed_file: Callable[[RunRecord, str], Awaitable[bytes | None]]


@dataclass(frozen=True)
class StateExport:
    """一次状态导出的产物事实。``entry`` 有 definition/ 时相对它（$SKILLS 根），否则相对 program/。"""

    path: Path
    sha256: str
    bytes: int
    format_version: str
    entry: str | None
    program_entry: str | None
    program_digest: str | None
    warnings: tuple[str, ...]


class RunStateExporter:
    """装配 state.tar.gz：取切片、收集磁盘原件、协调 WIP 与 bundle、确定性写包。"""

    def __init__(
        self,
        *,
        run_store: RunStore,
        run_root: Callable[[str], Path],
        factory_lookup: Callable[[str], Any],
        config: Any,
        workspace: WorkspaceArchiveHooks,
    ) -> None:
        self._run_store = run_store
        self._run_root = run_root
        self._factory_lookup = factory_lookup
        self._config = config
        self._workspace = workspace

    def has_workspace_tree(self, run: RunRecord) -> bool:
        """run 有私有仓（开启了工作区隔离）：带状态导出的前提，没有的 run 由调用方先拒绝。"""
        return self._workspace.tree_dir(run) is not None

    async def export(self, run_id: str, *, dest: Path) -> StateExport:
        """导出 run 的状态到 ``dest``（quiescent：调用方保证 run 已暂停或终态，且有私有仓）。"""
        run = await self._run_store.get(run_id)
        ledger = await self._run_store.export_ledger_slice(run_id)
        raw_blob = (ledger.driver_state or {}).get("blob")
        blob = json.loads(raw_blob) if raw_blob else {}
        warnings: list[str] = []
        sources: dict[str, _Source] = {LEDGER_NAME: _json_bytes(dataclasses.asdict(ledger))}
        program_dir = self._run_root(run_id) / "program"
        program_entry = _read_text(program_dir / _FROZEN_ENTRY_MARKER, strip=True)
        if program_dir.is_dir():
            _add_tree(sources, "program", program_dir)
        entry = program_entry
        definition_root = _definition_root(run)
        if definition_root is not None:
            if sum(p.stat().st_size for p in _walk_files(definition_root)) > DEFINITION_LIMIT_BYTES:
                warnings.append(W_DEFINITION_TOO_LARGE)
            else:
                _add_tree(sources, "definition", definition_root)
                entry = Path(run.program_ref).relative_to(definition_root).as_posix()
        prompt = blob.get("user_prompt_path")
        if prompt and Path(str(prompt)).is_file():
            sources["user_prompt.md"] = Path(str(prompt))
        agents_dir = await self._agents_dir(run, blob, program_dir)
        if agents_dir is None:
            warnings.append(W_AGENTS_UNRESOLVED)
        else:
            _add_tree(sources, "agents", agents_dir)
        seed_config: bytes | None = None
        with contextlib.ExitStack() as stack:
            tree_dir = self._workspace.tree_dir(run)
            if tree_dir is None:  # 调用方（RunExportService）已按 no_workspace 拒绝，这里再拒一次
                raise RuntimeError(
                    f"run {run_id} 没有私有仓（未开启工作区隔离）：工作目录内容不在归档里，无法精确恢复"
                )
            await self._workspace.archive_wip(run, ledger.scopes)
            staging = stack.enter_context(tempfile.TemporaryDirectory(prefix="state-archive-"))
            bundle = Path(staging) / "repo.bundle"
            await self._workspace.archive_bundle(run, bundle)
            sources["workspace/repo.bundle"] = bundle
            for name in _TREE_FILES:
                if (tree_dir / name).is_file():
                    sources[f"workspace/{name}"] = tree_dir / name
            seed_config = await self._workspace.read_seed_file(run, _INNER_GIT_CONFIG)
            reserved = Path(run.work_dir) / _INNER_GIT_CONFIG if run.work_dir else None
            if credential_warning(_read_text(reserved), seed_config):
                warnings.append(W_CREDENTIALS)
            # 复合版本门：kernel 记录库档位 / 驱动快照版本 / 工作区格式版本（恢复只认相等）
            graph_version = blob.get("schema_version") or 0
            format_version = (
                f"kernel-{SCHEMA_VERSION}/graph-{graph_version}/ws-{WORKSPACE_FORMAT_VERSION}"
            )
            manifest = {
                "format_version": format_version,
                "versions": {
                    "kernel": SCHEMA_VERSION,
                    "graph": graph_version,
                    "workspace": WORKSPACE_FORMAT_VERSION,
                },
                "run_id": run.run_id,
                "parent_run_id": run.labels.get("parent_run_id"),
                "consistency": CONSISTENCY,
                "entry": entry,
                "warnings": warnings,
            }
            files, sha256, size = await asyncio.to_thread(_write_archive, dest, sources, manifest)
        program_files = {
            f["path"][8:]: f["sha256"] for f in files if f["path"].startswith("program/")
        }
        return StateExport(
            path=dest,
            sha256=sha256,
            bytes=size,
            format_version=format_version,
            entry=entry,
            program_entry=program_entry,
            program_digest=program_digest(program_files) if program_files else None,
            warnings=tuple(warnings),
        )

    async def _agents_dir(
        self, run: RunRecord, blob: Mapping[str, Any], program_dir: Path
    ) -> Path | None:
        """agents 目录：驱动工厂按运行时翻译解析 → 控制器全局 agents_path → 都没有则 None。"""
        factory = self._factory_lookup(run.format) if run.format else None
        resolver = getattr(factory, "resolve_export_resources", None)
        if resolver is not None:
            # RunExportRequest 位置参数：run, members, roster, events, driver_snapshot, driver_projection, program_dir
            request = RunExportRequest(run, (), {}, (), dict(blob) or None, None, program_dir)
            if (agents_dir := resolver(request).agents_dir) is not None:
                return Path(agents_dir)
        return _existing_dir(getattr(self._config, "agents_path", None))


def _existing_dir(raw: str | None) -> Path | None:
    path = Path(raw).expanduser() if raw else None
    return path if path is not None and path.is_dir() else None


def _read_text(path: Path | None, *, strip: bool = False) -> str | None:
    """读文本文件（不存在返回 None）；strip 时去首尾空白。"""
    text = path.read_text(encoding="utf-8") if path is not None and path.is_file() else None
    return text.strip() if strip and text else text


def _definition_root(run: RunRecord) -> Path | None:
    """registry 布局约定标记：入口 skill 根有 skills.json → 带 program_ref.parents[2]（$SKILLS 根）。"""
    if not run.program_ref or len(Path(run.program_ref).parents) < 3:
        return None
    program_ref = Path(run.program_ref)
    marked = (program_ref.parent.parent / "skills.json").is_file()
    return program_ref.parents[2] if marked and program_ref.parents[2].is_dir() else None


def _walk_files(root: Path) -> list[Path]:
    """root 下全部常规文件（不跟进目录软链、跳过 _SKIP_DIRS；文件软链取其内容）。"""
    files: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(d for d in dirnames if d not in _SKIP_DIRS)
        files += [p for name in sorted(filenames) if (p := Path(dirpath, name)).is_file()]
    return files


def _add_tree(sources: dict[str, _Source], prefix: str, root: Path) -> None:
    for path in _walk_files(root):
        sources[f"{prefix}/{path.relative_to(root).as_posix()}"] = path


def _json_bytes(payload: Any) -> bytes:
    return (json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode(
        "utf-8"
    )


def _digest(source: _Source) -> tuple[str, int]:
    if isinstance(source, bytes):
        return hashlib.sha256(source).hexdigest(), len(source)
    with source.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest(), source.stat().st_size


def _tar_info(name: str, size: int, mode: int) -> tarfile.TarInfo:
    """归零的条目元信息：mtime=0、uid/gid=0、无 uname/gname；可执行位归一为 0755 / 0644。"""
    info = tarfile.TarInfo(name)
    info.size, info.mode, info.mtime = size, mode, 0
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def _write_archive(
    dest: Path, sources: Mapping[str, _Source], manifest: dict[str, Any]
) -> tuple[list[dict[str, Any]], str, int]:
    """补齐清单 files[] 后写 tar.gz（先写 .tmp 再换名）：条目按路径排序、gzip 头无时间与文件名。"""
    files = [
        {"path": path, "sha256": sha256, "bytes": size}
        for path, (sha256, size) in ((p, _digest(s)) for p, s in sorted(sources.items()))
    ]
    manifest["files"] = files
    payload = {MANIFEST_NAME: _json_bytes(manifest), **sources}
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".tmp")
    with (
        open(tmp, "wb") as raw,
        gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=6) as gz,
        tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tf,
    ):
        for name in sorted(payload):
            source = payload[name]
            stat = source.stat() if isinstance(source, Path) else None
            mode = 0o755 if stat and stat.st_mode & 0o111 else 0o644
            with source.open("rb") if stat else io.BytesIO(source) as fh:
                tf.addfile(_tar_info(name, stat.st_size if stat else len(source), mode), fh)
    tmp.replace(dest)
    sha256, size = _digest(dest)
    return files, sha256, size
