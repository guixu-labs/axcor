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

"""Bootstrap config generation — pure functions, no UI / no click.

Used by:
- ``workflow-controller init`` CLI (legacy, will be removed once SetupWizardScreen lands)
- ``SetupWizardScreen`` Save handler (Phase 3)
- Any other entry point that needs to drop a starting ``workflow-controller.yaml`` + ``.env``

Design choices:
- ``ConfigFields`` and ``EnvFields`` are dataclasses with sensible defaults so
  callers only fill the fields they actually have.
- ``write_yaml`` emits via ``yaml.dump(dict)`` rather than string templating —
  keeps output schema-compliant with ``AppConfig`` and avoids quoting/escaping
  bugs on paths with backslashes (Windows).
- All file ops raise ``FileExistsError`` unless ``overwrite=True``. Caller
  decides whether to clobber.
- Files are always written ``encoding="utf-8"`` (matches the rest of the codebase
  and the TODO #13 fix for HookConfigGenerator).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import yaml

from workflow_controller.driver.defaults import DEFAULT_REVIEW_MODEL, provider_environment
from workflow_controller.driver.workspace import copy_overlay as copy_overlay
from workflow_controller.driver.workspace import (
    sync_worker_discovery_dirs as sync_worker_discovery_dirs,
)

if TYPE_CHECKING:
    from pathlib import Path

DEFAULT_TASK_GOAL = """\
完成既定任务：按目标在工作目录中生成/补全代码与产物，
并确保可验证。
在任务全部完成前永远不要选"结束本轮/输出报告/收尾"类选项；
优先选"继续/推进下一步"。"""

DEFAULT_STARTING_PROMPT = "请阅读工作目录中的项目说明与目标，按既定计划推进任务。"


@dataclass
class ConfigFields:
    """All knobs that go into ``workflow-controller.yaml``. Every field is optional."""

    # ── Paths ──────────────────────────────────────────────────────────
    project_dir: str = "."
    skills_path: str = ""
    agents_path: str = ""

    # ── Reviewer ──────────────────────────────────────────────────────
    reviewer_enabled: bool = True
    reviewer_model: str = DEFAULT_REVIEW_MODEL
    reviewer_task_goal: str = DEFAULT_TASK_GOAL

    # ── Hook server ───────────────────────────────────────────────────
    hook_server_enabled: bool = True

    # ── Starting prompt ───────────────────────────────────────────────
    starting_prompt: str = DEFAULT_STARTING_PROMPT


@dataclass
class EnvFields:
    """API keys that go into ``.env`` (not yaml)."""

    deepseek_api_key: str = ""
    anthropic_api_key: str = ""


def build_yaml_dict(fields: ConfigFields) -> dict[str, Any]:
    """Serialize ``ConfigFields`` into a dict ready for ``yaml.dump``.

    Kept separate from ``write_yaml`` so callers (e.g. a preview pane) can
    inspect the rendered structure without writing to disk.
    """
    out: dict[str, Any] = {
        "project_dir": fields.project_dir,
    }
    if fields.skills_path:
        out["skills_path"] = fields.skills_path
    if fields.agents_path:
        out["agents_path"] = fields.agents_path
    if fields.starting_prompt:
        out["starting_prompt"] = fields.starting_prompt

    out["reviewer"] = {
        "enabled": fields.reviewer_enabled,
        "model": fields.reviewer_model,
        "task_goal": fields.reviewer_task_goal,
    }

    out["hook_server"] = {
        "enabled": fields.hook_server_enabled,
    }

    return out


def write_yaml(
    path: Path,
    fields: ConfigFields,
    *,
    overwrite: bool = False,
) -> Path:
    """Render fields into yaml and write to ``path``.

    Raises ``FileExistsError`` if path exists and ``overwrite=False``.
    Always UTF-8.
    """
    if path.exists() and not overwrite:
        raise FileExistsError(
            f"{path} already exists; pass overwrite=True to replace",
        )

    path.parent.mkdir(parents=True, exist_ok=True)
    data = build_yaml_dict(fields)
    serialized = yaml.dump(
        data,
        default_flow_style=False,
        sort_keys=False,
        allow_unicode=True,
    )
    path.write_text(serialized, encoding="utf-8")
    return path


def write_env(
    path: Path,
    fields: EnvFields,
    *,
    overwrite: bool = False,
    merge: bool = False,
) -> Path:
    """Write ``.env`` with API keys.

    Args:
        merge: If True and ``path`` exists, preserve existing keys; only
            override with non-empty new values. Useful when re-running the
            setup wizard so user-added custom keys aren't wiped.
    """
    if path.exists() and not overwrite and not merge:
        raise FileExistsError(
            f"{path} already exists; pass overwrite=True or merge=True",
        )

    existing: dict[str, str] = {}
    if merge and path.exists():
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            existing[k.strip()] = v.strip()

    new_values = provider_environment(fields.deepseek_api_key, fields.anthropic_api_key)

    out_keys: dict[str, str] = dict(existing)
    for k, v in new_values.items():
        if merge:
            if v:
                out_keys[k] = v
            elif k not in out_keys:
                out_keys[k] = ""
        else:
            out_keys[k] = v

    path.parent.mkdir(parents=True, exist_ok=True)
    body = "\n".join(f"{k}={v}" for k, v in out_keys.items()) + "\n"
    path.write_text(body, encoding="utf-8")
    return path


def write_initial_config(
    target_dir: Path,
    config_fields: ConfigFields | None = None,
    env_fields: EnvFields | None = None,
    *,
    overwrite: bool = False,
    config_filename: str = "workflow-controller-config.yaml",
    env_filename: str = ".env",
) -> tuple[Path, Path]:
    """Drop a starting ``workflow-controller.yaml`` + ``.env`` into ``target_dir``.

    Returns ``(yaml_path, env_path)``.
    """
    target_dir.mkdir(parents=True, exist_ok=True)

    yaml_path = write_yaml(
        target_dir / config_filename,
        config_fields or ConfigFields(),
        overwrite=overwrite,
    )
    env_path = write_env(
        target_dir / env_filename,
        env_fields or EnvFields(),
        overwrite=overwrite,
    )
    return yaml_path, env_path
