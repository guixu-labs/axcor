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

"""限制生产代码对 runtime 解析器的引用。"""

from __future__ import annotations

import ast
from collections import defaultdict

from tests.architecture.layout import (
    hookserver_package_root,
    normalized_source_exists,
    normalized_virtual_path,
    source_roots,
)

_RESOLVER_NAMES = {"resolve_runtime", "runtime_resolver"}
_PACKAGE = "src/workflow_controller/"
_REPLAY = "plugins/agent_traceback/traceback_runner.py"

# 工厂、配置查询和回放入口。
# registry.py 的 `_driver_factories` 条目计的是端口接线行
# `"runtime_resolver": resolve_runtime`——引用的是 registry 自身定义的本地包装
# 函数，而非 driver/factory.py 的 resolve_runtime 本体；扫描器按名字匹配、
# 不区分被引用者，对本不变量是保守正确的。
_ALLOWED = {
    ("driver/factory.py", "create_driver"): 1,
    ("api/session_api.py", "SessionAPI.effective_runtime"): 2,
    ("plugin/context.py", "PluginServices.resolve_runtime"): 2,
    ("plugin/registry.py", "_driver_factories"): 1,
    ("plugin/registry.py", "_driver_factories.resolve_runtime"): 1,
    (_REPLAY, "TracebackRunner._resolve_replay_runtime"): 1,
}

# 迁移时删除对应条目，现有引用次数只减不增。
_EXISTING = {
    ("api/session_api.py", "SessionAPI._default_runtime_snapshot"): 1,
    ("core/auth_rotator/__init__.py", "AuthRotator.validate_candidate"): 1,
    ("core/auth_rotator/__init__.py", "AuthRotator._build_api_env"): 1,
    ("core/auth_rotator/__init__.py", "AuthRotator._provider_fingerprint"): 1,
    ("core/orchestrator.py", "Orchestrator.make_driver_hooks"): 1,
    ("core/orchestrator.py", "Orchestrator._ensure_session_snapshots"): 1,
    ("core/orchestrator.py", "Orchestrator._validate_session_provider_bindings"): 1,
    ("session/session.py", "resolve_query_model"): 2,
    ("session/session.py", "Session._apply_resolved_provider"): 1,
}


class _ResolverReferences(ast.NodeVisitor):
    """记录每个作用域下的解析器引用。"""

    def __init__(self, tree: ast.Module) -> None:
        self.names = _RESOLVER_NAMES | {
            alias.asname
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
            if alias.name in _RESOLVER_NAMES and alias.asname is not None
        }
        self.scope: list[str] = []
        self.lines: dict[str, list[int]] = defaultdict(list)
        self.visit(tree)

    def generic_visit(self, node: ast.AST) -> None:
        """跟踪类、函数和嵌套函数的完整名称。"""
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            self.scope.append(node.name)
            super().generic_visit(node)
            self.scope.pop()
            return
        if (
            isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in self.names
        ) or (
            isinstance(node, ast.Attribute)
            and isinstance(node.ctx, ast.Load)
            and node.attr in _RESOLVER_NAMES
        ):
            self.lines[".".join(self.scope) or "<module>"].append(node.lineno)
        super().generic_visit(node)


def test_resolve_runtime_references_stay_at_approved_sites() -> None:
    """禁止新增越界引用，并要求删除已不再使用的基线条目。"""
    roots = source_roots()
    if (hookserver := hookserver_package_root()) is not None:
        roots.append(hookserver.parent)
    actual = {}
    for root in roots:
        for path in sorted(root.rglob("*.py")):
            file = normalized_virtual_path(path, root)
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for scope, lines in _ResolverReferences(tree).lines.items():
                actual[file, scope] = lines

    expected = {
        (_PACKAGE + file, scope): count
        for (file, scope), count in (_ALLOWED | _EXISTING).items()
        if normalized_source_exists(_PACKAGE + file)
    }
    failures = []
    for file, scope in sorted(actual.keys() | expected.keys()):
        lines = actual.get((file, scope), [])
        limit = expected.get((file, scope), 0)
        if len(lines) != limit:
            failures.append(f"{file} [{scope}] 预期 {limit} 处，实际行号 {lines}")
    assert not failures, (
        "runtime 解析器引用超出约定或基线需要更新。执行行为请通过 Driver 接口。\n"
        + "\n".join(failures)
    )


def test_scanner_finds_direct_aliased_and_indirect_references() -> None:
    """覆盖直接调用、别名调用和变量/回调转发的引用。

    已知边界（信息性，非 bug）：import 别名按整个文件收集，同文件内与别名
    同名的无关局部变量也会被计入——只会误报不会漏报，出现时新增基线条目即可；
    变量转发只在绑定处计数（`resolve = factory.resolve_runtime` 计入，之后的
    裸调用 `resolve(...)` 不计），不变量仍成立，因为创建该绑定的文件已被计入；
    以普通参数形式接收解析器（参数名不是 `resolve_runtime` / `runtime_resolver`）
    的代码不会被名字匹配检测到——这是本方法的固有限制，与仓内其他 AST 门禁一致。
    """
    tree = ast.parse(
        "from workflow_controller.driver.factory import resolve_runtime as choose\n"
        "class Service:\n"
        "    async def run(self):\n"
        "        resolve_runtime(None)\n"
        "        choose(None)\n"
        "        resolve = factory.resolve_runtime\n"
        "        return use(self._services.resolve_runtime, resolve)\n"
        "callback = service.runtime_resolver\n"
    )

    assert _ResolverReferences(tree).lines == {"Service.run": [4, 5, 6, 7], "<module>": [8]}
