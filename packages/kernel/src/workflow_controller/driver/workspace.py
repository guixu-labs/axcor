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

"""驱动负责项目内的技能与子代理定义目录以及工作流预备命令。"""

from __future__ import annotations

import logging
import shlex
import shutil
from pathlib import Path

from workflow_controller.driver.factory import canonical_driver_id

logger = logging.getLogger(__name__)


def copy_overlay(src: Path, dst: Path) -> int:
    """Overlay-copy every file under ``src`` into ``dst``.

    Semantics:
    - Same-named files in ``dst`` are **overwritten** by ``src`` versions.
    - Files in ``dst`` that don't exist in ``src`` are **preserved**.
    - Sub-directories are created as needed in ``dst``.

    Returns the count of files copied. Raises ``FileNotFoundError`` if
    ``src`` doesn't exist.

    Use case: user has a curated ``<skills_path>/`` and wants to sync it
    into the target project's ``.claude/skills/`` without nuking any local
    edits the worker made (e.g. memory files generated mid-run).
    """
    if not src.exists():
        raise FileNotFoundError(f"source dir not found: {src}")
    if not src.is_dir():
        raise NotADirectoryError(f"source is not a directory: {src}")

    dst.mkdir(parents=True, exist_ok=True)
    count = 0
    for src_file in src.rglob("*"):
        if not src_file.is_file():
            continue
        rel = src_file.relative_to(src)
        out = dst / rel
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_file, out)
        count += 1
    return count


# worker runtime → 其原生 skill/agent 发现目录名（CC 扫 <cwd>/.claude/、opencode 扫 <cwd>/.opencode/）。
# session 启动时按此把配置的 skills_path/agents_path overlay-sync 进去，字段才真正生效。
_RUNTIME_DISCOVERY_ROOT: dict[str, str] = {
    "claude_sdk": ".claude",
    "claude_cli": ".claude",
    "opencode": ".opencode",
}


def sync_worker_discovery_dirs(
    *,
    project_dir: Path,
    runtime: str,
    skills_path: str = "",
    agents_path: str = "",
) -> dict[str, int]:
    """把配置的 skills/agents 源 overlay-sync 进 worker runtime 的原生发现目录。

    两个 runtime 都按**目录约定**发现 skill/agent（CC 扫 ``<cwd>/.claude/{skills,agents}/``、
    opencode 扫 ``<cwd>/.opencode/{skills,agents}/``），源 ``.md``（YAML frontmatter + body）两边
    直接 drop-in——所以是纯 overlay 拷贝（复用 :func:`copy_overlay`：保留 dst-only 文件、同名覆盖）。
    空路径或源不存在 → 静默跳过；未知 runtime → no-op + warning。

    Returns ``{dst_dir: files_copied}``（只含真正跑了的同步），便于测试与日志。
    """
    root_name = _RUNTIME_DISCOVERY_ROOT.get(canonical_driver_id(runtime))
    if root_name is None:
        logger.warning(
            "sync_worker_discovery_dirs: unknown runtime %r, skipping skill/agent sync",
            runtime,
        )
        return {}

    synced: dict[str, int] = {}
    root = Path(project_dir) / root_name
    for src_path, sub in ((skills_path, "skills"), (agents_path, "agents")):
        if not src_path:
            continue
        src_dir = Path(src_path)
        if not src_dir.exists():
            logger.warning(
                "sync_worker_discovery_dirs: %s source %s not found, skipping",
                sub,
                src_path,
            )
            continue
        dst = root / sub
        count = copy_overlay(src_dir, dst)
        synced[str(dst)] = count
        logger.info(
            "synced %d %s file(s): %s → %s (runtime=%s)",
            count,
            sub,
            src_path,
            dst,
            runtime,
        )
    return synced


def list_agent_types(project_dir: str, driver_id: str | None = None) -> list[str]:
    """会话查询只列出对应驱动的定义，项目级查询合并本地可发现的定义。"""
    roots = set(_RUNTIME_DISCOVERY_ROOT.values())
    if driver_id:
        root = _RUNTIME_DISCOVERY_ROOT.get(canonical_driver_id(driver_id))
        roots = {root} if root else set()
    return sorted(
        {
            p.stem
            for name in roots
            for p in (Path(project_dir) / name / "agents").glob("*.md")
            if p.is_file()
        }
    )


def agents_link_command(agents_dir: Path, runtime: str) -> str | None:
    """由工作流宿主在建区前执行链接命令，保留已有的真实目录。"""
    root = _RUNTIME_DISCOVERY_ROOT.get(canonical_driver_id(runtime))
    if root is None:
        return None
    target = shlex.quote(str(agents_dir))
    link = f"{root}/agents"
    return (
        f"mkdir -p {root} && "
        f"if [ -L {link} ]; then "
        f'if [ "$(readlink {link})" != {target} ]; then '
        f"rm {link} && ln -s {target} {link}; fi; "
        f"elif [ ! -e {link} ]; then ln -s {target} {link}; fi"
    )
