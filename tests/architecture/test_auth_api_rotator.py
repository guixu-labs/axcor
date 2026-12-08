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

"""约束 AuthAPI 的轮换器访问入口。"""

from __future__ import annotations

import ast

from tests.architecture.layout import kernel_package_root


def _accesses_auth_rotator(node: ast.AST) -> bool:
    """识别直接访问属性和通过 getattr 读取轮换器的语法。"""
    match node:
        case ast.Attribute(attr="auth_rotator"):
            return True
        case ast.Call(
            func=ast.Name(id="getattr")
            | ast.Attribute(value=ast.Name(id="builtins"), attr="getattr"),
            args=[_, ast.Constant(value="auth_rotator"), *_],
        ):
            return True
    return False


def test_auth_api_accesses_rotator_only_through_require_rotator() -> None:
    """AuthAPI 的认证轮换器访问统一经过 _require_rotator。"""
    source = kernel_package_root() / "api" / "auth_api.py"
    module = ast.parse(source.read_text(encoding="utf-8"))
    auth_api = next(
        node for node in module.body if isinstance(node, ast.ClassDef) and node.name == "AuthAPI"
    )
    violations = [
        f"{source.name}:{node.lineno}"
        for member in auth_api.body
        if not (
            isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef))
            and member.name == "_require_rotator"
        )
        for node in ast.walk(member)
        if _accesses_auth_rotator(node)
    ]
    assert not violations, "AuthAPI 请通过 self._require_rotator() 获取轮换器：\n" + "\n".join(
        violations
    )
