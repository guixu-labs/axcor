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

"""工作区与检查点核心的唯一执行手门禁：只经 RunCoordinator。

RunCoordinator 是 run 平面的唯一 I/O 手：建区、终态提交、集成、废弃、
集成线回退与检查点落账都由它驱动工作区核心执行；其余内核模块只产出
动作或读投影，不得直接导入工作区核心与检查点记录。允许的引用方只有
执行手本体、表结构迁移登记、检查点记录本体与核心簇内部互引；内置插件
不得导入 core 已由依赖矩阵覆盖。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from tests.architecture.layout import source_roots
from tests.architecture.scanner import scan_imports

if TYPE_CHECKING:
    from pathlib import Path

    from tests.architecture.scanner import ImportRecord

# 核心簇模块前缀：工作区核心与检查点记录
_CORE_MODULE_PREFIXES = (
    "workflow_controller.core.workspace",
    "workflow_controller.core.checkpoints",
)
# from workflow_controller.core import <子模块> 形态下的核心簇子模块名
_CORE_PACKAGE_SYMBOLS = frozenset({"workspace", "checkpoints"})
# 允许引用核心簇的内核模块（相对内核包根）：唯一执行手、表结构迁移登记与检查点记录本体
_ALLOWED_IMPORTERS = frozenset({"core/run_coordinator.py", "core/runs.py", "core/checkpoints.py"})
# 核心簇自身目录
_CORE_CLUSTER_DIR = "core/workspace/"


def _core_cluster_target(record: ImportRecord) -> str | None:
    """导入记录指向的核心簇模块全名（含 from core 包 import 子模块）；不指向核心簇返回 None。"""
    if record.target_module.startswith(_CORE_MODULE_PREFIXES):
        return record.target_module
    if (
        record.target_module == "workflow_controller.core"
        and record.symbol in _CORE_PACKAGE_SYMBOLS
    ):
        return f"{record.target_module}.{record.symbol}"
    return None


def _offending_importers(source_root: Path) -> list[str]:
    """扫描内核源码根，返回越界引用（模块:行号 -> 目标）；允许清单与核心簇目录豁免。"""
    offenders: list[str] = []
    for path in sorted(source_root.rglob("*.py")):
        relative = path.relative_to(source_root / "workflow_controller").as_posix()
        if relative in _ALLOWED_IMPORTERS or relative.startswith(_CORE_CLUSTER_DIR):
            continue
        for record in scan_imports(path, source_root):
            target = _core_cluster_target(record)
            if target is not None:
                offenders.append(f"{relative}:{record.line} -> {target}")
    return offenders


def test_workspace_core_imports_confined_to_run_coordinator() -> None:
    """内核里工作区核心与检查点记录只允许执行手、迁移登记与核心簇自身引用。"""
    offenders = _offending_importers(source_roots()[0])
    assert not offenders, (
        "工作区 / 检查点核心被 RunCoordinator 之外的模块引用"
        f"（建区、提交、集成、废弃与检查点落账须经 RunCoordinator 执行）: {offenders}"
    )


def test_gate_recognizes_import_forms(tmp_path: Path) -> None:
    """越界形态可被识别：绝对导入、from 包 import 子模块、相对导入；允许方与纯 TYPE_CHECKING 分支豁免。"""
    source_root = tmp_path / "src"
    package = source_root / "workflow_controller"
    core = package / "core"
    (package / "api").mkdir(parents=True)
    (core / "workspace").mkdir(parents=True)
    (package / "api" / "offender.py").write_text(
        "from workflow_controller.core.workspace import WorkspaceManager\n"
        "from workflow_controller.core import checkpoints\n"
        "import workflow_controller.core.checkpoints\n"
        "if TYPE_CHECKING:\n"
        "    from workflow_controller.core.checkpoints import ScopeCheckpoint\n"
        "from workflow_controller.core.runs import RunStore\n",
        encoding="utf-8",
    )
    (core / "export.py").write_text("from .checkpoints import CheckpointStore\n", encoding="utf-8")
    (core / "runs.py").write_text(
        "from workflow_controller.core.checkpoints import SCOPE_CHECKPOINTS_DDL\n",
        encoding="utf-8",
    )
    (core / "run_coordinator.py").write_text(
        "from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime\n",
        encoding="utf-8",
    )
    (core / "checkpoints.py").write_text(
        "from workflow_controller.core.workspace.scope_tree import ScopeKind\n", encoding="utf-8"
    )
    (core / "workspace" / "manager.py").write_text(
        "from workflow_controller.core.checkpoints import CheckpointTrigger\n", encoding="utf-8"
    )

    assert _offending_importers(source_root) == [
        "api/offender.py:1 -> workflow_controller.core.workspace",
        "api/offender.py:2 -> workflow_controller.core.checkpoints",
        "api/offender.py:3 -> workflow_controller.core.checkpoints",
        "core/export.py:1 -> workflow_controller.core.checkpoints",
    ]
