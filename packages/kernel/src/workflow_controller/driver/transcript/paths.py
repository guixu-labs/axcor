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

"""重放副本中原生消息、工具参数和文本路径的重写。"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

# 路径字段白名单：值是绝对路径，做 resolve + prefix-match 替换为 fork_cwd/rel。
# schema 漂移时新增字段名进白名单即可。
_PATH_FIELDS: frozenset[str] = frozenset(
    {
        "filePath",
        "filepath",
        "path",
        "directory",
        "cwd",
        "absPath",
        "workdir",
    }
)


def rewrite_paths(obj: Any, origin_cwd: str, fork_cwd: str) -> None:
    """递归 walk JSON 树，按字段类别重写路径。

    - dict：路径字段（``_PATH_FIELDS``）→ ``_rewrite_one``（resolve + prefix-match）；
      其他 **所有** 字符串值 → ``rewrite_content_string``（path-prefix-aware 替换，
      不限字段名——覆盖 ``prompt`` / ``description`` / ``text`` 等所有未知字段）；
      其余递归。
    - list：逐元素递归。
    - 标量：不动（路径重写只在字段名上下文里做）。
    """
    if not origin_cwd or origin_cwd == fork_cwd:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in _PATH_FIELDS and isinstance(v, str):
                obj[k] = _rewrite_one(v, origin_cwd, fork_cwd)
            elif isinstance(v, str):
                obj[k] = rewrite_content_string(v, origin_cwd, fork_cwd)
            else:
                rewrite_paths(v, origin_cwd, fork_cwd)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            if isinstance(v, str):
                obj[i] = rewrite_content_string(v, origin_cwd, fork_cwd)
            else:
                rewrite_paths(v, origin_cwd, fork_cwd)


def _rewrite_one(p: Any, origin_cwd: str, fork_cwd: str) -> Any:
    """路径字段重写：``Path.resolve`` + ``is_relative_to(origin_cwd_resolved)`` prefix 比对。

    对 ``p`` 与 ``origin_cwd`` 都做 resolve 做规范化比对（处理 ``..`` / symlink——
    macOS ``/var`` → ``/private/var`` 展开后两侧一致），命中则用 ``fork_cwd`` 字符串
    拼接 rel。``fork_cwd`` 应由调用方传 resolve 后的形式（与 opencode project
    worktree 保持一致），不额外 resolve 以保留调用方形式。
    消除 ``str.replace`` 的子串误伤（``/foo/bar`` 不再匹配 ``/foo/bar-baz``）。
    非 origin_cwd 绝对路径**显式不重写**（结合 fs 隔离，worker 即便读到旧路径也访问不到）。
    """
    if not isinstance(p, str) or not p:
        return p
    try:
        rp = Path(p).expanduser()
        if not rp.is_absolute():
            return p  # 相对路径沿用分支工作目录
        rp = rp.resolve(strict=False)
        origin_resolved = Path(origin_cwd).expanduser().resolve(strict=False)
        if rp.is_relative_to(origin_resolved):
            rel = rp.relative_to(origin_resolved)
            # 用原始 fork_cwd 字符串拼接（不 resolve），保留调用方 directory 形式
            return str(Path(fork_cwd) / rel)
    except (ValueError, OSError):
        return p
    return p


def rewrite_content_string(s: str, origin_cwd: str, fork_cwd: str) -> str:
    """内容字段重写：path-prefix-aware 字符串替换。

    替换 ``origin_cwd`` 后跟**非路径段字符**（负向先行断言 ``(?![a-zA-Z0-9_.-])``）
    的 occurrence——即后跟 ``/`` / ``\\`` / 空格 / 中文标点 / 末尾等皆命中，而
    ``origin_cwd-foo`` / ``origin_cwd_extra`` 等合法文件名字符衔接不命中（消除
    ``/foo/bar-baz`` 子串误伤）。用**原始** origin_cwd 字符串做 pattern（opencode
    写入的是原始形式，含 symlink 未展开），用 fork_cwd 字符串替换（调用方应传
    resolve 后的 fork_cwd，与 opencode project worktree 一致）。
    """
    if not s or not origin_cwd or origin_cwd == fork_cwd:
        return s
    pattern = re.escape(origin_cwd) + r"(?![a-zA-Z0-9_.-])"
    return re.sub(pattern, lambda _: fork_cwd, s)
