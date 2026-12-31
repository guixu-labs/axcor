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

"""私有仓：作用域树的 git 文件态基座。

私有仓住 ``<root>/.workflow-controller/scopes/<tree_id>/repo.git``，对象库与
refs 完全独立于用户仓；根检出以 ``GIT_DIR``/``GIT_WORK_TREE`` 分离操作，根目录
不出现任何内核 git 元数据，用户仓自身零改动。基线导入捕获工作树实际状态
（脏文件、未跟踪文件、用户 ``.git`` 的保留路径镜像），产出根双引用：seed 为
全量不可变基线，集成线头只含 merge 路径状态。首层作用域自集成头检出、从
seed 物化 writer_local 路径后提交建区基线。

git 子进程的公共封装（环境、公共参数、启动与收尾）只在本模块定义一份，
另一个出口 ``integration.py`` 引用它。
"""

from __future__ import annotations

__all__ = [
    "INNER_GIT_RESERVED_PATH",
    "ROOT_INTEGRATION_REF",
    "ROOT_SEED_REF",
    "RootRefs",
    "ScopeWorkspace",
    "WorkspaceRepository",
    "WorkspaceRepositoryError",
    "run_git",
    "start_git",
]

import asyncio
import functools
import os
import shutil
import string
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

# 用户 .git 在基线树中的保留路径：避开 git 保留名，恢复端可按需还原
INNER_GIT_RESERVED_PATH = ".workflow-controller-inner-git"

# 根双引用：seed = 原目录完整初始状态（不可变）；integration = merge 路径集成线
ROOT_SEED_REF = "refs/checkpoints/root-seed"
ROOT_INTEGRATION_REF = "refs/heads/integration/line"

# 基线主趟的固定排除：用户仓（另走保留路径镜像）与私有仓所在目录（防递归）
_BASELINE_EXCLUDE_PATHSPECS = (
    ":(exclude).git",
    ":(exclude).workflow-controller",
)

# 作用域分支前缀，作用域工作区与检查点提交一律落该命名空间
_SCOPE_BRANCH_PREFIX = "scope/"

# 作用域键进入分支名/目录名时原样保留的字符；其余字符（含 % 自身）按 UTF-8 逐字节 %XX 编码
_SCOPE_KEY_SAFE_CHARS = frozenset(string.ascii_letters + string.digits + "_-")

# 每次 checkout 传入的路径数上限，避免超长命令行
_CHECKOUT_PATH_CHUNK = 200

# 基线含 gitlink 时错误里最多点名的路径数
_GITLINK_REPORT_LIMIT = 10

# 私有仓统一提交身份（经环境变量注入，不落任何全局配置）
_GIT_IDENTITY_ENV = {
    "GIT_AUTHOR_NAME": "workflow-controller-workspace",
    "GIT_AUTHOR_EMAIL": "workflow-controller-workspace@local",
    "GIT_COMMITTER_NAME": "workflow-controller-workspace",
    "GIT_COMMITTER_EMAIL": "workflow-controller-workspace@local",
}

# 全部 git 调用共带的开关：禁自动整理（压实耗时高、不宜异步路径内触发）与签名
_GIT_COMMON_ARGS = (
    "-c",
    "gc.auto=0",
    "-c",
    "maintenance.auto=false",
    "-c",
    "commit.gpgsign=false",
)

# 需要显式管控的分离环境变量（先剥掉环境残留再按需注入）
_SEPARATED_GIT_VARS = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")

# WIP 归档提交的固定时间：同一作用域同一状态重复归档得到同一提交号，归档 bundle 字节可重现
_WIP_DATE_ENV = {
    "GIT_AUTHOR_DATE": "1970-01-01T00:00:00+00:00",
    "GIT_COMMITTER_DATE": "1970-01-01T00:00:00+00:00",
}


def _escape_scope_key(scope_key: str) -> str:
    """作用域键转义为合法且互不冲突的分支名/目录名组件。"""
    escaped: list[str] = []
    for char in scope_key:
        if char in _SCOPE_KEY_SAFE_CHARS:
            escaped.append(char)
        else:
            escaped.append(
                "".join(f"%{byte:02X}" for byte in char.encode("utf-8", "surrogatepass"))
            )
    return "".join(escaped)


def _git_env(
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """git 子进程环境：剥掉分离变量残留后按需注入，并带统一提交身份；extra_env 最后覆盖。"""
    env = dict(os.environ)
    for var in _SEPARATED_GIT_VARS:
        env.pop(var, None)
    if git_dir is not None:
        env["GIT_DIR"] = str(git_dir)
    if work_tree is not None:
        env["GIT_WORK_TREE"] = str(work_tree)
    if index_file is not None:
        env["GIT_INDEX_FILE"] = str(index_file)
    env.update(_GIT_IDENTITY_ENV)
    env.update(extra_env or {})
    return env


class WorkspaceRepositoryError(RuntimeError):
    """私有仓操作失败：一律显式失败，不自动降级；git 子进程失败时 returncode 为其退出码。"""

    def __init__(self, message: str, *, returncode: int | None = None) -> None:
        super().__init__(message)
        self.returncode = returncode


def _gitlink_rejection(gitlinks: Sequence[str]) -> str:
    """基线含 gitlink 时的拒绝理由：点名路径，并说明可行的处置。"""
    listed = ", ".join(gitlinks[:_GITLINK_REPORT_LIMIT])
    if len(gitlinks) > _GITLINK_REPORT_LIMIT:
        listed += f" …（共 {len(gitlinks)} 处）"
    return (
        "基线含嵌套 git 仓或子模块（gitlink），其内容在作用域工作区里只是空目录，"
        f"拒绝建树：{listed}。请移除嵌套仓的 .git、将其移出根目录，或不开启工作区隔离"
    )


async def start_git(
    args: Sequence[str],
    *,
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
    cwd: Path | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> asyncio.subprocess.Process:
    """按分离环境约定启动 git 子进程（带公共开关，三条标准流接管道）；git 缺失显式抛错。"""
    # git 取调用时的绝对路径（G.EDV.05）：PATH 可能在导入后变化，不在导入时缓存
    git_bin = shutil.which("git")
    if git_bin is None:
        raise WorkspaceRepositoryError("git 不可用")
    try:
        return await asyncio.create_subprocess_exec(
            git_bin,
            *_GIT_COMMON_ARGS,
            *args,
            cwd=str(cwd) if cwd is not None else None,
            env=_git_env(git_dir, work_tree, index_file, extra_env),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise WorkspaceRepositoryError("git 不可用") from exc


async def run_git(
    args: Sequence[str],
    *,
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
    cwd: Path | None = None,
    input_bytes: bytes | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> bytes:
    """启动 git 子进程并等待结束：成功返回 stdout 原始字节，非零退出显式抛错（带退出码与 stderr 尾部）。"""
    proc = await start_git(
        args,
        git_dir=git_dir,
        work_tree=work_tree,
        index_file=index_file,
        cwd=cwd,
        extra_env=extra_env,
    )
    stdout_bytes, stderr_bytes = await proc.communicate(input_bytes)
    if proc.returncode != 0:
        # stderr 仅供诊断，替换非法字节即可
        stderr = stderr_bytes.decode("utf-8", "replace")
        raise WorkspaceRepositoryError(
            f"git {' '.join(args)} 失败（rc={proc.returncode}）：{stderr.strip()[-500:]}",
            returncode=proc.returncode,
        )
    return stdout_bytes


@dataclass(frozen=True)
class RootRefs:
    """根双引用：seed 检查点与集成线头。"""

    seed_checkpoint: str
    integration_head: str


@dataclass(frozen=True)
class ScopeWorkspace:
    """作用域工作区建区结果。"""

    scope_key: str
    path: Path
    branch: str
    base_commit: str


def _chunked(items: Sequence[str], size: int) -> Iterator[Sequence[str]]:
    """按块切分序列，避免超长命令行。"""
    for start in range(0, len(items), size):
        end = start + size
        yield items[start:end]


class WorkspaceRepository:
    """一棵作用域树的私有仓。"""

    def __init__(self, root_dir: Path, tree_id: str) -> None:
        """绑定根目录与树标识（run_id 或 session_id），派生私有仓布局。"""
        if not tree_id:
            raise WorkspaceRepositoryError("tree_id 不能为空")
        self.root_dir = Path(root_dir).expanduser().resolve()
        self.tree_id = tree_id
        self.tree_dir = self.root_dir / ".workflow-controller" / "scopes" / tree_id
        self.repo_dir = self.tree_dir / "repo.git"
        self.workspaces_dir = self.tree_dir / "workspaces"

    @staticmethod
    def scope_branch_for(scope_key: str) -> str:
        """作用域键对应的作用域分支名（建区与建区意图落账共用同一映射）。"""
        return f"{_SCOPE_BRANCH_PREFIX}{_escape_scope_key(scope_key)}"

    @staticmethod
    async def _run_git(
        args: Sequence[str],
        *,
        git_dir: Path | None = None,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
        stdin_text: str | None = None,
        extra_env: Mapping[str, str] | None = None,
    ) -> str:
        """执行 git 子进程并返回 stdout 文本。"""
        stdin_bytes = (
            stdin_text.encode("utf-8", "surrogateescape") if stdin_text is not None else None
        )
        stdout_bytes = await run_git(
            args,
            git_dir=git_dir,
            work_tree=work_tree,
            index_file=index_file,
            cwd=cwd,
            input_bytes=stdin_bytes,
            extra_env=extra_env,
        )
        # stdout 可能再经 stdin 交给 git（ls-files 输出进 update-index/checkout）：
        # surrogateescape 保证非 UTF-8 路径字节可往返
        return stdout_bytes.decode("utf-8", "surrogateescape")

    def workspace_dir_for(self, scope_key: str) -> Path:
        """作用域键的默认工作区目录：新名把转义字节写作 ~XX（免被 CLI 按 URL 解码）。

        结果依赖文件系统当前状态（升级前的 %XX 旧目录存在且新目录未建时沿用旧名），
        同一键可随目录出现/消失解析出不同路径：调用方须每次重新求值，不得跨
        创建/释放周期缓存；Git 分支名仍用 %XX 转义。
        """
        escaped = _escape_scope_key(scope_key)
        legacy = self.workspaces_dir / escaped
        if "%" not in escaped:
            return legacy
        safe = self.workspaces_dir / escaped.replace("%", "~")
        # 既有工作区与中断建区的残留保持原落点
        return legacy if legacy.exists() and not safe.exists() else safe

    async def import_baseline(self, *, writer_local_pathspecs: Sequence[str]) -> RootRefs:
        """导入基线并建立根双引用；私有仓已存在、git 缺失或基线含 gitlink 时拒绝。"""
        if shutil.which("git") is None:
            raise WorkspaceRepositoryError("git 不可用")
        if self.repo_dir.exists():
            raise WorkspaceRepositoryError(f"私有仓已存在：{self.repo_dir}")
        if not self.root_dir.is_dir():
            raise WorkspaceRepositoryError(f"根目录不存在：{self.root_dir}")
        self.repo_dir.mkdir(parents=True)
        await self._init_bare_repo()
        await self._add_root_worktree_state()
        gitlinks = await self._list_gitlinks()
        if gitlinks:
            # 校验失败不留半成品私有仓：同 run 的重试须再次走到本检查，而不是落到恢复路径
            await asyncio.to_thread(shutil.rmtree, self.repo_dir, ignore_errors=True)
            raise WorkspaceRepositoryError(_gitlink_rejection(gitlinks))
        staging_dir = await asyncio.to_thread(self._stage_inner_git_mirror)
        try:
            if staging_dir is not None:
                await self._add_staged_mirror(staging_dir)
            seed = await self._commit_on_integration_line("workspace baseline seed")
            await self._run_repo_git(["update-ref", ROOT_SEED_REF, seed])
            integration_head = await self._strip_integration_line(seed, writer_local_pathspecs)
        finally:
            if staging_dir is not None:
                await asyncio.to_thread(shutil.rmtree, staging_dir, ignore_errors=True)
        return RootRefs(seed_checkpoint=seed, integration_head=integration_head)

    async def create_scope_workspace(
        self,
        scope_key: str,
        *,
        base_commit: str,
        materialize_from: str | None = None,
        materialize_pathspecs: Sequence[str] = (),
        workspace_dir: Path | None = None,
    ) -> ScopeWorkspace:
        """建作用域工作区：自 base_commit 检出、按需物化路径后提交建区基线。

        workspace_dir 显式指定落点（默认 ``workspaces/<转义作用域键>``）；
        分支名与默认目录名均取转义作用域键——单会话主写者的固定
        ``root/`` 落点用它保住建区代次命名的分支空间。
        """
        if not scope_key or "/" in scope_key:
            raise WorkspaceRepositoryError(f"非法 scope_key：{scope_key!r}")
        branch = self.scope_branch_for(scope_key)
        workspace_path = (
            workspace_dir if workspace_dir is not None else self.workspace_dir_for(scope_key)
        )
        if workspace_path.exists():
            raise WorkspaceRepositoryError(f"作用域工作区已存在：{workspace_path}")
        await self._run_repo_git(
            ["worktree", "add", "--quiet", "-b", branch, str(workspace_path), base_commit]
        )
        if materialize_from is not None:
            paths = await self._enumerate_commit_paths(materialize_from, materialize_pathspecs)
            for chunk in _chunked(paths, _CHECKOUT_PATH_CHUNK):
                await self._run_workspace_git(
                    workspace_path, ["checkout", "--quiet", materialize_from, "--", *chunk]
                )
        base_commit_after_materialize = await self.commit_workspace_state(
            workspace_path, f"scope {scope_key} base"
        )
        return ScopeWorkspace(
            scope_key=scope_key,
            path=workspace_path,
            branch=branch,
            base_commit=base_commit_after_materialize,
        )

    async def commit_workspace_state(self, workspace_path: Path, message: str) -> str:
        """全量暂存并提交工作区当前状态，返回提交号。"""
        await self._run_workspace_git(workspace_path, ["add", "-A", "--force"])
        await self._run_workspace_git(
            workspace_path, ["commit", "--quiet", "--allow-empty", "--message", message]
        )
        return (await self._run_workspace_git(workspace_path, ["rev-parse", "HEAD"])).strip()

    async def resolve_ref(self, ref: str) -> str | None:
        """解析完整引用名到提交号；引用不存在返回 None。"""
        if not ref.startswith("refs/"):
            raise WorkspaceRepositoryError(f"须传完整引用名：{ref!r}")
        try:
            return (await self._run_repo_git(["rev-parse", "--verify", "--quiet", ref])).strip()
        except WorkspaceRepositoryError as exc:
            # rev-parse --verify --quiet 仅在引用缺席时退出 1；其余退出码（如仓损坏 128）是真实故障
            if exc.returncode == 1:
                return None
            raise

    async def delete_scope_branch(self, scope_key: str) -> None:
        """删除作用域键对应的那一条分支；旧代次分支是回退重放的事实源，不在删除面。"""
        branch = self.scope_branch_for(scope_key)
        if await self.resolve_ref(f"refs/heads/{branch}") is not None:
            await self._run_repo_git(["branch", "-D", branch])

    async def archive_wip(self, scope_key: str, workspace_path: Path) -> str:
        """把作用域工作区的当前状态（含未提交改动）落成 WIP 提交，写到 ``refs/archive/<作用域键>/wip``。

        经临时索引 ``add -A --force`` → ``write-tree`` → ``commit-tree -p HEAD``：不动作用域
        分支、工作区索引与工作区文件。提交时间固定（``_WIP_DATE_ENV``），同一状态重复归档
        得到同一提交号——状态归档确定性的一部分。返回 WIP 提交号。
        """
        temp_index = self.repo_dir / f"index.wip-{uuid.uuid4().hex}"
        try:
            await self._run_git(["add", "-A", "--force"], cwd=workspace_path, index_file=temp_index)
            wip_tree = (
                await self._run_git(["write-tree"], cwd=workspace_path, index_file=temp_index)
            ).strip()
        finally:
            temp_index.unlink(missing_ok=True)
        commit = (
            await self._run_git(
                ["commit-tree", wip_tree, "-p", "HEAD", "-m", f"wip {scope_key}"],
                cwd=workspace_path,
                extra_env=_WIP_DATE_ENV,
            )
        ).strip()
        await self._run_repo_git(
            ["update-ref", f"refs/archive/{_escape_scope_key(scope_key)}/wip", commit]
        )
        return commit

    async def archive_bundle(self, bundle_path: Path) -> None:
        """私有仓全引用打包（``git bundle create --all``）：基线、集成线、作用域分支、检查点与 WIP 引用。"""
        await self._run_repo_git(["bundle", "create", str(bundle_path), "--all"])

    async def read_seed_file(self, relative_path: str) -> bytes | None:
        """读基线种子树里单个文件的字节（归档前检查用）；文件不在种子里返回 None。"""
        try:
            return await run_git(
                ["show", f"{ROOT_SEED_REF}:{relative_path}"], git_dir=self.repo_dir
            )
        except WorkspaceRepositoryError as exc:
            if exc.returncode == 128:  # 路径不在该树里（fatal），其余失败原样抛
                return None
            raise

    # ── 状态归档恢复：私有仓从 bundle 重建 ─────────────────────────────

    @staticmethod
    async def verify_bundle(bundle_path: Path, scratch_dir: Path) -> None:
        """在一次性空仓里把 bundle 真取一遍（``fetch`` 触发 index-pack：坏 pack 在这里失败；
        ``git bundle verify`` 只核包头与引用清单，翻一字节的 pack 照样"okay"）。成败都不留仓。"""
        try:
            await run_git(["init", "--quiet", "--bare", str(scratch_dir)])
            await run_git(
                ["fetch", "--quiet", str(bundle_path.resolve()), "refs/*:refs/*"],
                git_dir=scratch_dir,
            )
        finally:
            await asyncio.to_thread(shutil.rmtree, scratch_dir, ignore_errors=True)

    async def init_from_bundle(self, bundle_path: Path) -> None:
        """从归档 bundle 重建私有仓：建空仓 → 校验 → ``fetch <bundle> refs/*:refs/*``。

        不用 clone：clone 只取 ``refs/heads/*``，会丢 ``refs/checkpoints/root-seed`` 与
        ``refs/archive/*``。私有仓已存在即拒绝（同树的另一次恢复须先清理）。
        """
        if shutil.which("git") is None:
            raise WorkspaceRepositoryError("git 不可用")
        if self.repo_dir.exists():
            raise WorkspaceRepositoryError(f"私有仓已存在：{self.repo_dir}")
        self.repo_dir.mkdir(parents=True)
        await self._init_bare_repo()
        await self._run_repo_git(["bundle", "verify", str(bundle_path)])
        await self._run_repo_git(["fetch", "--quiet", str(bundle_path), "refs/*:refs/*"])

    async def checkout_root(self) -> None:
        """按集成线检出根目录（``read-tree -u --reset``：落点上的同名文件被覆盖；用户 ``.git`` 不在树里）。"""
        await self._run_repo_git(
            ["read-tree", "-u", "--reset", ROOT_INTEGRATION_REF],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )

    async def clean_untracked(self) -> None:
        """删除根目录里未跟踪且未被忽略的文件与目录（``git clean -fd``，紧随 ``checkout_root``）：
        reset 恢复时让目录等于归档状态。``read-tree`` 只覆盖集成线上的文件，未跟踪的原样留下，
        回滚受理前的根检出干净检查（``git status``）会把它们算脏。未跟踪以集成线为准：用户仓自己
        跟踪但不在集成线上的文件同样删除；被忽略以检出后的 ``.gitignore`` 为准。

        不带 ``-x``：被 ``.gitignore`` 忽略的文件（``node_modules``、``.venv``、构建产物）保留；
        不带 ``-ff``：嵌套 git 仓（含 ``.git`` 的目录，无提交的也一样）保留，git 只打一行
        ``Skipping repository``；
        ``-e .workflow-controller``：私有仓住根目录之内、不在集成线树上，不排除会被一并删掉；
        用户 ``.git`` 是 git 的特殊路径，``git status`` 从不把它列为未跟踪，``git clean`` 也不删
        （分离环境、用户仓另有 HEAD 时也如此）。
        """
        await self._run_repo_git(
            ["clean", "-fd", "-e", ".workflow-controller"],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )

    async def root_matches_line(
        self, exclude_pathspecs: Sequence[str] = (), *, missing_ok: bool = False
    ) -> bool:
        """根目录现有内容是否恰等于集成线（临时索引比对，不碰共享索引与工作区文件）。

        临时索引先装集成线（``read-tree``）再用 ``add -A`` 更新成工作区现状（不带 ``--force``：
        与回滚受理前的 ``git status --porcelain`` 同语义；用户 ``.git``、托管目录与排除规格略过的
        路径保持集成线版本），再与集成线比：集成线上有的文件照常比对（含被忽略但在树上的），
        不在树上又被忽略的文件跳过，不在树上且未被忽略的算新增；修改 / 类型变化一律算改动；
        集成线上有而目录里没有的文件在 ``missing_ok`` 下不算（全新检出会补齐）。git 无法把目录
        现状装进索引（如仅 init 无提交的嵌套仓，``add`` 报 does not have a commit checked out）
        也视为不符。目录不存在视为相等。
        """
        if not self.root_dir.is_dir():
            return True
        temp_index = self.repo_dir / f"index.match-{uuid.uuid4().hex}"
        git = functools.partial(
            self._run_repo_git, work_tree=self.root_dir, cwd=self.root_dir, index_file=temp_index
        )
        try:
            await git(["read-tree", ROOT_INTEGRATION_REF])
            try:
                await git(
                    ["add", "-A", "--", ".", *_BASELINE_EXCLUDE_PATHSPECS, *exclude_pathspecs]
                )
            except WorkspaceRepositoryError:
                return False
            status = await git(["diff", "--cached", "--name-status", ROOT_INTEGRATION_REF])
        finally:
            temp_index.unlink(missing_ok=True)
        changes = [line[0] for line in status.splitlines() if line]
        return all(code == "D" for code in changes) if missing_ok else not changes

    async def rebuild_worktrees(self, specs: Sequence[tuple[str, Path, str]]) -> None:
        """按 (作用域键, 落点, 分支) 重建作用域 worktree 并应用 WIP（留作未提交改动）。

        ``worktree add`` 后：工作区文件取 WIP 归档树（``refs/archive/<作用域键>/wip``），
        索引回到分支头——与导出时"WIP 不动作用域分支"互为逆操作。无 WIP 引用的作用域只建 worktree。
        """
        for scope_key, path, branch in specs:
            if path.exists():
                raise WorkspaceRepositoryError(f"作用域工作区已存在：{path}")
            path.parent.mkdir(parents=True, exist_ok=True)
            await self._run_repo_git(["worktree", "add", "--quiet", str(path), branch])
            wip = f"refs/archive/{_escape_scope_key(scope_key)}/wip"
            if await self.resolve_ref(wip) is not None:
                await self._run_workspace_git(path, ["read-tree", "-u", "--reset", wip])
                await self._run_workspace_git(path, ["reset", "--quiet"])

    async def commit_root_files(self, paths: Sequence[Path], message: str) -> str:
        """把根目录里指定文件的状态（含删除）提交到集成线，返回头；无可提交变化时返回当前头。"""
        if not paths:  # 空路径集不得落成无路径的 add -A（那是整棵工作目录）
            return (await self._run_repo_git(["rev-parse", "HEAD"])).strip()
        relatives = [Path(p).relative_to(self.root_dir).as_posix() for p in paths]
        git = functools.partial(self._run_repo_git, work_tree=self.root_dir, cwd=self.root_dir)
        await git(["add", "-A", "--force", "--", *relatives])
        if await git(["diff", "--cached", "--name-only", "-z"]):
            await git(["commit", "--quiet", "--message", message])
        return (await self._run_repo_git(["rev-parse", "HEAD"])).strip()

    async def _init_bare_repo(self) -> None:
        """初始化裸私有仓：禁 hooks、关换行归一、HEAD 指向集成线。"""
        await self._run_git(["init", "--quiet", "--bare", str(self.repo_dir)])
        await self._run_repo_git(["config", "core.hooksPath", ""])
        await self._run_repo_git(["config", "core.autocrlf", "false"])
        info_dir = self.repo_dir / "info"
        info_dir.mkdir(parents=True, exist_ok=True)
        # 基线必须逐字节一致：置空 text/filter 属性，压制树内 .gitattributes 的
        # 换行归一与外部 clean 过滤（LFS 等）
        (info_dir / "attributes").write_text("* -text -filter\n", encoding="utf-8")
        await self._run_repo_git(["symbolic-ref", "HEAD", ROOT_INTEGRATION_REF])

    async def _add_root_worktree_state(self) -> None:
        """主趟导入根目录全量状态（含脏文件与未跟踪文件）。"""
        await self._run_repo_git(
            ["add", "-A", "--force", "--", ".", *_BASELINE_EXCLUDE_PATHSPECS],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )

    def _stage_inner_git_mirror(self) -> Path | None:
        """把用户 .git 复制到根检出之外的暂存目录（保留路径名）。"""
        user_git_dir = self.root_dir / ".git"
        # .git 为文件（linked worktree 的 gitdir 指针）时不可镜像，基线不含内部 git 状态
        if not user_git_dir.is_dir():
            return None
        staging_dir = self.tree_dir / "baseline-stage"
        shutil.rmtree(staging_dir, ignore_errors=True)
        shutil.copytree(user_git_dir, staging_dir / INNER_GIT_RESERVED_PATH, symlinks=True)
        return staging_dir

    async def _list_gitlinks(self) -> list[str]:
        """索引里成为 gitlink 的路径（嵌套 git 仓 / 子模块在基线里只是空目录引用）。"""
        out = await self._run_repo_git(
            ["ls-files", "--stage", "-z"], work_tree=self.root_dir, cwd=self.root_dir
        )
        return [
            record.partition("\t")[2] for record in out.split("\0") if record.startswith("160000 ")
        ]

    async def _add_staged_mirror(self, staging_dir: Path) -> None:
        """独立趟把保留路径镜像加进索引（不受主趟排除约束）。"""
        await self._run_repo_git(
            ["add", "--force", "--", INNER_GIT_RESERVED_PATH],
            work_tree=staging_dir,
            cwd=staging_dir,
        )

    async def _commit_on_integration_line(self, message: str) -> str:
        """把当前索引提交到集成线（HEAD 符号引用），返回提交号。"""
        await self._run_repo_git(
            ["commit", "--quiet", "--allow-empty", "--message", message],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )
        return (await self._run_repo_git(["rev-parse", "HEAD"])).strip()

    async def _strip_integration_line(
        self, seed: str, writer_local_pathspecs: Sequence[str]
    ) -> str:
        """自 seed 剥除 writer_local 路径与保留路径后提交集成线头。"""
        strip_paths = await self._list_index_paths(
            [*writer_local_pathspecs, INNER_GIT_RESERVED_PATH]
        )
        if not strip_paths:
            return seed
        payload = "\0".join(strip_paths) + "\0"
        await self._run_repo_git(
            ["update-index", "-z", "--force-remove", "--stdin"],
            work_tree=self.root_dir,
            cwd=self.root_dir,
            stdin_text=payload,
        )
        return await self._commit_on_integration_line("workspace integration line init")

    async def _list_index_paths(self, pathspecs: Sequence[str]) -> list[str]:
        """按路径规格列出当前索引中的文件。"""
        if not pathspecs:
            return []
        out = await self._run_repo_git(
            ["ls-files", "-z", "--", *pathspecs],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )
        return [path for path in out.split("\0") if path]

    async def _enumerate_commit_paths(self, commit: str, pathspecs: Sequence[str]) -> list[str]:
        """枚举某提交中命中路径规格的文件（临时索引，不动共享索引）。"""
        if not pathspecs:
            return []
        temp_index = self.repo_dir / f"index.enumerate-{uuid.uuid4().hex}"
        try:
            await self._run_repo_git(["read-tree", commit], index_file=temp_index)
            out = await self._run_repo_git(
                ["ls-files", "-z", "--", *pathspecs],
                work_tree=self.root_dir,
                cwd=self.root_dir,
                index_file=temp_index,
            )
        finally:
            temp_index.unlink(missing_ok=True)
        return [path for path in out.split("\0") if path]

    async def _run_repo_git(
        self,
        args: Sequence[str],
        *,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
        stdin_text: str | None = None,
    ) -> str:
        """私有仓级 git 调用（GIT_DIR 固定指向 repo.git）。"""
        return await self._run_git(
            args,
            git_dir=self.repo_dir,
            work_tree=work_tree,
            index_file=index_file,
            cwd=cwd,
            stdin_text=stdin_text,
        )

    async def _run_workspace_git(self, workspace_path: Path, args: Sequence[str]) -> str:
        """作用域工作区内 git 调用（环境不带分离变量，由 .git 指针解析）。"""
        return await self._run_git(args, cwd=workspace_path)
