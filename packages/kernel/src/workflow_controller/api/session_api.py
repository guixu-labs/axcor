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

"""Session API — 会话状态查询与控制。

所有方法返回纯数据结构，不依赖 Web 框架。
"""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.config.reviewer import resolve_reviewer_thinking
from workflow_controller.config.settings import AppConfig, SessionConfig, SessionReviewerConfig
from workflow_controller.core.runs import RunKind, RunNotFoundError
from workflow_controller.driver import models
from workflow_controller.driver.factory import canonical_driver_id
from workflow_controller.driver.transcript import TranscriptReader, scan_user_homes_enabled
from workflow_controller.session.events import Event, EventType, outcome_kind_for_reason
from workflow_controller.session.history import import_events
from workflow_controller.session.session import Session

logger = logging.getLogger(__name__)


class WorkflowSessionOperationError(ValueError):
    """workflow 成员的操作拒绝直通（run 平面是唯一写者，须经 run 平面操作）。"""

    def __init__(self, session_id: str, run_id: str) -> None:
        super().__init__(
            f"session {session_id} 是 workflow run {run_id} 的成员，"
            f"操作请经 /api/v1/runs/{run_id}/sessions/{session_id}/*"
        )


@dataclass
class ReviewerStartOverrides:
    """start session 时 reviewer 相关的覆盖项；None 表示跟随项目/全局配置。"""

    model: str | None = None
    task_goal: str | None = None
    provider_index: int | None = None
    enabled: bool | None = None
    thinking_mode: str | None = None
    thinking_budget_tokens: int | None = None
    max_tokens: int | None = None


if TYPE_CHECKING:
    from workflow_controller.core.orchestrator import Orchestrator
    from workflow_controller.driver.transcript import Transcript, TranscriptMeta


def _history_item(meta: TranscriptMeta) -> dict[str, Any]:
    """将驱动提供的会话摘要映射到现有的列表响应。"""
    usage = meta.cumulative_usage
    return {
        "id": meta.native_id,
        "title": meta.title or "Untitled",
        "created": meta.created_ms or 0,
        "updated": meta.updated_ms or 0,
        "tokens": {
            "input": (usage.input or 0) if usage else 0,
            "output": (usage.output or 0) if usage else 0,
        },
        "cost": (usage.cost or 0.0) if usage else 0.0,
        "agent": meta.agent or "default",
        "model": meta.model or "unknown",
        "directory": meta.directory or ".",
    }


def _native_metadata(session: Any) -> TranscriptMeta | None:
    """从已绑定驱动补全本地展示字段，保持没有原生记录的会话可读。"""
    native_id = getattr(session, "native_session_id", None)
    if not native_id:
        return None
    config = getattr(session, "config", None)
    driver_id = getattr(session, "bound_driver_id", None) or getattr(config, "runtime", None)
    if not isinstance(driver_id, str):
        return None
    return TranscriptReader(driver_id, env=getattr(config, "env_overrides", None)).display_metadata(
        native_id
    )


def _is_design_md_compliant_name(name: str) -> bool:
    """Check if session name follows handoff/continuation naming pattern.

    Pattern: {hex_id}-handoff-{n} or {hex_id}-continue-{n}
    Example: 76c3c040-handoff-4, 76c3c040-continue-2
    """
    import re

    pattern = r"^[a-f0-9]+-(handoff|continue)-\d+$"
    return bool(re.match(pattern, name))


def _stage_artifact_entries(stage: dict[str, Any]) -> list[Any]:
    """stage 的产物条目列表：``artifacts``（复数）优先，兼容旧单数 ``artifact``。

    每个 entry 是 ``{artifact: <path>, gate: ...}``（格式见
    workflow_controller.plugin.stages 的 normalize_artifacts）。
    """
    entries = stage.get("artifacts") or []
    if not entries and stage.get("artifact"):
        entries = [{"artifact": stage["artifact"]}]
    return entries


def _remove_artifact(base: Path, artifact: str) -> str | None:
    """删除单个 stage 产物；逃出 cwd/解析失败/删除失败返回 None（best-effort）。"""
    try:
        target = (base / artifact.rstrip("/")).resolve()
        target.relative_to(base)  # ValueError → 逃出 cwd，跳过
        if target == base:
            raise ValueError  # `.` / `docs/..` 解析回 cwd 本身，不得整删
    except (OSError, ValueError):
        logger.warning("delete: skip out-of-cwd or invalid artifact %r", artifact)
        return None
    if target.is_dir():
        shutil.rmtree(target, ignore_errors=True)
        return str(target)
    if not target.exists():
        return None
    try:
        target.unlink()
    except OSError:
        return None
    return str(target)


def _clean_stage_artifacts(cwd: str, stages: list[dict[str, Any]]) -> list[str]:
    """删除 session 声明的 stage 产物（delete session 时清残留，让重跑从干净态开始）。

    只删 ``stages`` 里声明的 ``artifact`` 路径——用户在项目 workflow-controller.yaml 声明 stages 即
    opt-in，这些就是门禁查的产物（worker 生成的、可重生成），不是用户源码。路径必须落在
    ``cwd`` 内（防 ``..`` 逃逸删到 cwd 外）；逃逸或解析失败的跳过。文件/目录都删，best-effort
    （不存在 / 删失败静默跳过）。返回实际删掉的绝对路径列表（供日志/测试）。
    """
    try:
        base = Path(cwd).resolve()
    except (OSError, ValueError):
        return []
    removed: list[str] = []
    for stage in stages or []:
        if not isinstance(stage, dict):
            continue
        for entry in _stage_artifact_entries(stage):
            if not isinstance(entry, dict):
                continue
            artifact = entry.get("artifact")
            if not artifact or not isinstance(artifact, str):
                continue
            gone = _remove_artifact(base, artifact)
            if gone:
                removed.append(gone)
    return removed


def _session_elapsed_seconds(session: object) -> float:
    """会话已进行时长：running 从创建起算，其余状态从最近活动（缺省当前时间）起算。"""
    import time

    elapsed = 0.0
    if session.created_at:  # type: ignore[attr-defined]
        if session.state and session.state.value == "running":  # type: ignore[attr-defined]
            elapsed = time.time() - session.created_at.timestamp()  # type: ignore[attr-defined]
        else:
            la = getattr(session, "last_activity", None)
            elapsed = (
                (la.timestamp() if la else time.time()) - session.created_at.timestamp()  # type: ignore[attr-defined]
            )
    return elapsed


def _session_loop_progress(session: object, iterations: int, max_iter: int) -> float:
    """loop 进度：running/completed 按迭代数与上限之比，其余状态为 0。"""
    if session.state and session.state.value in ("running", "completed"):  # type: ignore[attr-defined]
        return min(1.0, iterations / max(max_iter, 1))
    return 0.0


def _recent_activity(events: list[Any]) -> list[dict[str, Any]]:
    """事件尾部（至多 5 条）的活动摘要：类型/迭代/时间戳 + 文本摘要。"""
    activity: list[dict[str, Any]] = []
    for e in reversed(events[-5:]):
        act = {
            "event_type": e.event_type.value
            if hasattr(e.event_type, "value")
            else str(e.event_type),
            "iteration": e.iteration,
            "timestamp": e.timestamp.isoformat()
            if hasattr(e.timestamp, "isoformat")
            else str(e.timestamp),
        }
        data = getattr(e, "data", {})
        if isinstance(data, dict):
            act["summary"] = str(
                data.get("action") or data.get("message") or data.get("content") or ""
            )[:80]
        activity.append(act)
    return activity


@dataclass
class SessionInfo:
    """会话纯数据结构，Web/Headless 共用。"""

    id: str
    name: str
    role: str
    state: str
    loop_status: str
    stop_reason: str | None
    loop_hold: str | None
    current_iteration: int
    max_iterations: int
    progress: float
    elapsed_seconds: float
    created_at_iso: str
    error: str | None
    last_activity: list[dict[str, Any]] = field(default_factory=list)
    birth_handoff_doc: str | None = None
    result: str | None = None
    predecessor: dict[str, str] | None = None
    successors: list[dict[str, str]] = field(default_factory=list)
    native_session_id: str | None = None
    model: str = ""
    project_dir: str = ""
    run_id: str | None = None  # run 归属投影（账面真相在 run_sessions，此为冗余读面）
    plugin_metadata: dict[str, Any] = field(default_factory=dict)
    reviewer_mode: str = "auto"
    waiting_for_auto_reply_fallback: bool = False
    # 会话自身 reviewer 开关（None=未配置，回落全局 config.reviewer.enabled）。
    # 前端输入门控/回复模式按钮据此按会话区分，而非一律套全局配置。
    reviewer_enabled: bool | None = None
    # 会话当前生效的 reviewer 任务目标（启动时取自项目配置，会话内可更新）；None=旧快照缺字段。
    reviewer_task_goal: str | None = None
    provider_index: int | None = None
    reviewer_provider_index: int | None = None
    context_threshold_pct: float | None = None
    subagent_context_threshold_pct: float | None = None
    context_window: int | None = None

    @classmethod
    def from_session(
        cls,
        session: object,
        events: list[Any] | None = None,
        *,
        default_reviewer_mode: str = "auto",
    ) -> SessionInfo:
        """从 Session 对象构建 SessionInfo。"""
        s = session
        config = getattr(s, "config", None)
        elapsed = _session_elapsed_seconds(s)

        iterations = getattr(s, "current_iteration", 0) or 0
        loop_config = getattr(config, "loop", None)
        max_iter = getattr(loop_config, "max_iterations", 10)
        progress = _session_loop_progress(s, iterations, max_iter)

        activity = _recent_activity(events) if events else []

        native_session_id = getattr(s, "native_session_id", None)
        model = getattr(config, "model", "") or ""
        if not model or model.startswith("{"):
            meta = _native_metadata(s)
            if meta and meta.model:
                model = meta.model
        reviewer = getattr(config, "reviewer", None) if config else None
        reply_fallback = getattr(s, "waiting_for_auto_reply_fallback", False) is True
        reviewer_mode = getattr(reviewer, "mode", None)
        if reviewer_mode not in ("auto", "manual"):
            reviewer_mode = default_reviewer_mode
        return cls(
            id=s.id,  # type: ignore[attr-defined]
            name=s.name,  # type: ignore[attr-defined]
            role=s.role,  # type: ignore[attr-defined]
            state=s.state.value if s.state else "unknown",  # type: ignore[attr-defined]
            loop_status=getattr(s, "loop_status", "yes"),
            stop_reason=getattr(s, "stop_reason", None),
            loop_hold=getattr(s, "loop_hold", None),
            current_iteration=iterations,
            max_iterations=max_iter,
            progress=progress,
            elapsed_seconds=elapsed,
            created_at_iso=s.created_at.isoformat() if s.created_at else "",  # type: ignore[attr-defined]
            error=getattr(s, "last_error", None) or getattr(s, "_error", None),
            birth_handoff_doc=getattr(s, "birth_handoff_doc", None),
            result=getattr(s, "result", None),
            native_session_id=native_session_id,
            model=model,
            project_dir=getattr(config, "cwd", "") if config else "",
            run_id=getattr(config, "run_id", None) if config else None,
            last_activity=activity,
            plugin_metadata=getattr(s, "plugin_metadata", {}) or {},
            reviewer_mode="manual" if reply_fallback else reviewer_mode,
            waiting_for_auto_reply_fallback=reply_fallback,
            reviewer_enabled=getattr(reviewer, "enabled", None) if reviewer else None,
            reviewer_task_goal=getattr(reviewer, "task_goal", None),
            provider_index=getattr(config, "provider_index", None) if config else None,
            reviewer_provider_index=getattr(reviewer, "provider_index", None),
            context_threshold_pct=getattr(config, "context_threshold_pct", None),
            subagent_context_threshold_pct=getattr(config, "subagent_context_threshold_pct", None),
            context_window=getattr(config, "context_window", None),
        )


def _prepare_start_workspace(orch: Orchestrator, project_dir: str, runtime: str) -> None:
    """start 前置写入：worker hooks.json 与 workspace.json（同一 project_dir 保留历史数据）。"""
    # Write the worker hook config (hooks.json) into the project so the
    # worker session's PreToolUse / Stop callbacks reach the hook server.
    try:
        orch.generate_hook_config(Path(project_dir), runtime=runtime)
    except Exception as exc:
        logger.warning("Hook config not written (%s); loop may need more iterations", exc)

    # 同一 project_dir 保留历史数据;换项目则清空事件库
    ws_dir = Path(orch.config.project_dir) / ".workflow-controller"
    ws_file = ws_dir / "workspace.json"
    ws_dir.mkdir(parents=True, exist_ok=True)
    same_project = False
    if ws_file.exists():
        try:
            prev = json.loads(ws_file.read_text(encoding="utf-8"))
            same_project = prev.get("project_dir") == project_dir
        except Exception as exc:
            logger.warning("failed to read workspace.json: %s", exc)
    if not same_project:
        ws_file.write_text(
            json.dumps({"project_dir": project_dir}, ensure_ascii=False),
            encoding="utf-8",
        )


def _start_config_source(orch: Orchestrator, project_dir: str) -> AppConfig:
    """start 的配置源：选了 project_dir 后优先用该目录的 workflow-controller.yaml
    （runtime/loop/system_prompt/starting_prompt/reviewer.task_goal 全部跟随该目录 yaml）；
    无 yaml 或加载失败则维持 web 启动时的全局 config。
    """
    src = orch.config
    proj_yaml = Path(project_dir) / "workflow-controller.yaml"
    if proj_yaml.exists():
        try:
            src = AppConfig.from_yaml(proj_yaml)
        except Exception as exc:
            logger.warning("failed to load %s, falling back to global config: %s", proj_yaml, exc)
    return src


def _sync_start_discovery_dirs(project_dir: str, src: AppConfig, runtime: str) -> None:
    """根据本次启动选中的驱动同步技能和代理，失败不阻断启动。"""
    try:
        from workflow_controller.driver.workspace import sync_worker_discovery_dirs

        sync_worker_discovery_dirs(
            project_dir=Path(project_dir),
            runtime=runtime,
            skills_path=src.skills_path or "",
            agents_path=src.agents_path or "",
        )
    except Exception as exc:
        logger.warning("skill/agent sync failed (%s); worker may lack custom skills/agents", exc)


def _start_loop_config(src: AppConfig, evaluator: str | None, max_iterations: int | None) -> Any:
    """loop 配置副本：前端传入的 evaluator/max_iterations 覆盖 yaml 内存值（不写回 yaml）。"""
    from copy import deepcopy

    loop = deepcopy(src.loop)
    if evaluator:
        loop.evaluator = evaluator
    if max_iterations is not None:
        loop.max_iterations = max_iterations
    return loop


def _start_model_pinned(
    orch: Orchestrator, effective_model: str, effective_provider_index: int | None
) -> bool:
    """模型是否为用户显式指定：与该 provider 下标当前模型不同即视为固定选择。"""
    if not effective_model:
        return False
    rotator = getattr(orch, "auth_rotator", None)
    if rotator is None:
        return False
    return effective_model != (rotator.get_provider(effective_provider_index).model or "")


def _start_session_config(
    *,
    project_dir: str,
    prompt: str | None,
    system_prompt: str | None,
    runtime: str,
    cli_wrapper: str,
    model: str,
    provider_index: int | None,
    model_pinned: bool,
    src: AppConfig,
    reviewer: SessionReviewerConfig,
    loop: Any,
    task_goal: str,
) -> SessionConfig:
    """组装 start 的 SessionConfig（含临时会话名生成）。"""
    from datetime import UTC, datetime
    from uuid import uuid4

    _timestamp = datetime.now(tz=UTC).astimezone().strftime("%m-%d %H:%M:%S")
    return SessionConfig(
        name=f"session {_timestamp} {uuid4().hex[:4]}",
        role="worker",
        cwd=project_dir,
        initial_prompt=prompt if prompt else src.starting_prompt,
        model=model,
        provider_index=provider_index,
        model_pinned=model_pinned,
        reviewer=reviewer,
        loop=loop,
        criteria={"task_goal": task_goal},
        system_prompt=system_prompt or src.system_prompt,
        runtime=runtime,
        cli_wrapper=cli_wrapper,
        skills_path=src.skills_path,
        agents_path=src.agents_path,
        stages=src.stages,
        handoff_prompt_path=src.handoff_prompt_path,
        continuation_prompt_path=src.continuation_prompt_path,
        group_handoff_prompt_path=src.group_handoff_prompt_path,
        context_threshold_pct=src.context_threshold_pct,
        subagent_context_threshold_pct=src.subagent_context_threshold_pct,
        context_window=src.context_window,
    )


class SessionAPI:
    """会话状态查询与控制。

    封装 Orchestrator.pool 和 session 操作方法。
    """

    def __init__(self, orchestrator: Orchestrator, config_path: Path | None = None) -> None:
        self._orch = orchestrator
        self._config_path = config_path

    @staticmethod
    def list_opencode_sessions(directory: str = "") -> list[dict[str, Any]]:
        """列出可导入的 OpenCode 会话。"""
        return [
            _history_item(meta)
            for meta in TranscriptReader.opencode_import().list_sessions(directory)
        ]

    @staticmethod
    def _loads_recent_events(s: object) -> bool:
        """非终态 session 才查最近事件：running/paused/waiting_retry 与
        用户暂停断点的 idle（终态及自然歇息的 idle 不查，压列表查询量）。
        """
        state = getattr(s, "state", None)
        if not state:
            return False
        value = state.value
        if value in ("running", "paused", "waiting_retry"):
            return True
        return value == "idle" and getattr(s, "stop_reason", None) == "user_pause"

    def list_sessions(self) -> list[SessionInfo]:
        sessions = self._orch.pool.list_sessions()
        result = []
        for s in sessions:
            events = None
            if self._loads_recent_events(s):
                try:
                    events = self._orch.event_router.get_recent_events_sync(s.id, 10)
                except Exception:
                    logger.debug("failed to load events for session %s", s.id, exc_info=True)
                    events = []
            info = SessionInfo.from_session(
                s, events, default_reviewer_mode=self._orch.reviewer_mode
            )
            info.name = self._resolve_session_name(s.id)
            self._populate_chain(info, s.id)
            result.append(info)
        return result

    def running_loop_sessions(self) -> list[dict[str, str]]:
        """各 loop 运行时当前监视中的 session 概要（SSE loop_update 数据源）。"""
        return self._orch.running_loop_sessions()

    def get_session(self, session_id: str) -> SessionInfo | None:
        s = self._orch.pool.get(session_id)
        restored = False
        if s is None:
            s = self._orch.pool.restore_from_store(session_id)
            if s is None:
                return None
            restored = True
        self._sync_session_name(session_id)
        info = SessionInfo.from_session(s, default_reviewer_mode=self._orch.reviewer_mode)
        info.name = self._resolve_session_name(session_id)
        self._populate_chain(info, session_id)
        if restored:
            # 按需恢复读后即弃：详情读不改变池驻留，反复查看旧终态
            # 详情不会把内存池涨回去（抵消 DiscardSession 的省内存意图）
            self._orch.pool.discard(session_id)
        return info

    def effective_runtime(self, session_id: str | None, *, requested: str | None = None) -> str:
        """优先沿用内存或持久化的驱动绑定，未绑定时才解析环境和会话默认值。"""
        from workflow_controller.driver.factory import resolve_runtime

        session = self._orch.pool.get(session_id) if session_id else None
        if session is None:
            row = self._orch.event_router.get_session_sync(session_id) if session_id else None
            if row is None:
                return canonical_driver_id(resolve_runtime(requested or self._orch.config.runtime))
            config = json.loads(row["config_json"] or "{}")
            if not isinstance(config, dict):
                raise ValueError("Invalid stored session configuration")
            session_runtime = config.get("runtime")
            bound = config.get("driver_id")
            if bound is not None and (not isinstance(bound, str) or not bound):
                raise ValueError("Invalid session driver_id")
            if bound is None and row.get("native_session_id"):
                bound = session_runtime
        else:
            bound = getattr(session, "bound_driver_id", None)
            session_runtime = getattr(getattr(session, "config", None), "runtime", None)
        if isinstance(bound, str) and bound:
            return canonical_driver_id(bound)
        return canonical_driver_id(resolve_runtime(session_runtime or self._orch.config.runtime))

    def transcript_context(self, session_id: str) -> dict[str, Any] | None:
        """读取内存或持久会话的转录定位字段，不恢复池驻留。"""
        session = self._orch.pool.get(session_id)
        if session is None:
            row = self._orch.event_router.get_session_sync(session_id)
            if row is None:
                return None
            native_session_id = row["native_session_id"]
            config = json.loads(row["config_json"] or "{}")
            if not isinstance(config, dict):
                raise ValueError("Invalid stored session configuration")
            name = config.get("name") or row["name"]
        else:
            native_session_id = session.native_session_id
            cfg = session.config
            config = cfg.model_dump()
            config["driver_id"] = session.bound_driver_id
            name = cfg.name
        return {
            "native_session_id": native_session_id,
            "name": name or session_id,
            **TranscriptReader.session_context(config),
        }

    def _history_reader(self, session_id: str) -> tuple[TranscriptReader, str]:
        """读取绑定，不恢复运行中的 Session 或启动执行进程。"""
        context = self.transcript_context(session_id)
        if context is None:
            raise ValueError("Session not found")
        native_id = context["native_session_id"]
        if not native_id:
            raise ValueError("Session has no native session ID")
        return TranscriptReader.from_context(
            context["runtime"] or self.effective_runtime(session_id),
            context,
            scan_user_homes=self.claude_scan_user_homes(),
        ), native_id

    def read_transcript(self, session_id: str) -> Transcript:
        """返回原生会话的归一化历史，可在 Driver 退出后使用。"""
        reader, native_id = self._history_reader(session_id)
        return reader.read_session(native_id)

    def locate_transcript_source(self, session_id: str) -> dict[str, Any]:
        """兼容原生路径查询端点，只向调用者转交驱动的定位结果。"""
        try:
            reader, native_id = self._history_reader(session_id)
            source = reader.locate(native_id)
        except (TypeError, ValueError, OSError) as exc:
            return {"ok": False, "error": str(exc)}
        return {
            "ok": True,
            "source": source.kind,
            "sessionId": native_id,
            "filePath": str(source.path.absolute()),
        }

    def providers_snapshot(self) -> dict[str, Any]:
        """返回可选供应商和当前模型。"""
        providers, default_model = models.list_providers()
        current_model = self._orch.config.model or ""
        return {
            "providers": providers,
            "current_model": current_model or default_model or "",
        }

    async def test_model(self, model: str) -> dict[str, Any]:
        """按模型目录配置测试连通性。"""
        return await models.probe_model(model)

    def health_snapshot(self) -> dict[str, Any]:
        """health 端点数据源：hook server 存活与 session 计数。"""
        return {
            "hook_server": self._orch.hook_server_active,
            "sessions": len(self._orch.pool.list_sessions()),
        }

    async def start(
        self,
        project_dir: str,
        prompt: str | None = None,
        runtime: str | None = None,
        model: str | None = None,
        cli_wrapper: str | None = None,
        system_prompt: str | None = None,
        evaluator: str | None = None,
        max_iterations: int | None = None,
        provider_index: int | None = None,
        reviewer: ReviewerStartOverrides | None = None,
    ) -> dict[str, object]:
        """创建并启动一个 worker session,在 project_dir 下推进既定任务。

        同一 project_dir 重启时保留历史 events/logs。

        Args:
            project_dir: 项目目录路径
            prompt: 可选的初始 prompt，覆盖 workflow-controller.yaml 中的 starting_prompt

        Returns {"session_id": str}
        """
        src = _start_config_source(self._orch, project_dir)
        selected = self.effective_runtime(None, requested=runtime or src.runtime)
        _prepare_start_workspace(self._orch, project_dir, selected)
        _sync_start_discovery_dirs(project_dir, src, selected)

        # 前端传入的值覆盖 yaml 内存值，不写回 yaml 文件
        reviewer = reviewer or ReviewerStartOverrides()
        _task_goal = reviewer.task_goal if reviewer.task_goal else src.reviewer.task_goal
        _loop = _start_loop_config(src, evaluator, max_iterations)
        config = self._build_start_config(
            project_dir=project_dir,
            prompt=prompt,
            runtime=runtime,
            model=model,
            cli_wrapper=cli_wrapper,
            system_prompt=system_prompt,
            provider_index=provider_index,
            reviewer=reviewer,
            loop=_loop,
            task_goal=_task_goal,
            src=src,
        )
        session = await self._orch.start_session_with_config(config)
        return {"session_id": session.id}

    async def stop(self, session_id: str) -> None:
        await self._assert_session_writable(session_id)
        await self._orch.stop_session(session_id)

    async def stop_all(self) -> None:
        """批量停止：逐会话归属校验后停止；任一失败时聚合全部失败信息抛出。"""
        sessions = self.list_sessions()
        results = await asyncio.gather(*(self.stop(s.id) for s in sessions), return_exceptions=True)
        failures = [result for result in results if isinstance(result, BaseException)]
        if failures:
            raise BaseExceptionGroup("stop_all: 部分会话停止失败", failures)

    async def pause(self, session_id: str) -> None:
        await self._assert_session_writable(session_id)
        await self._orch.pause_session(session_id)

    async def play(self, session_id: str) -> None:
        await self._assert_session_writable(session_id)
        await self._orch.play_session(session_id)

    async def resume(self, session_id: str) -> None:
        await self._assert_session_writable(session_id)
        await self._orch.resume_session(session_id)

    async def set_session_reviewer_mode(self, session_id: str, mode: str) -> None:
        await self._orch.set_session_reviewer_mode(session_id, mode)

    async def set_session_reviewer_task_goal(self, session_id: str, task_goal: str) -> str:
        """更新会话当前生效的 reviewer 任务目标，返回保存后的值。"""
        return await self._orch.set_session_reviewer_task_goal(session_id, task_goal)

    async def restart(self, session_id: str) -> None:
        await self._assert_session_writable(session_id)
        await self._orch.restart_session(session_id)

    async def emit_outcome_for_reason(self, session_id: str, reason: str | None) -> None:
        """终态改判后按停止意图补发一条 session_outcome（同 session 多结局=阶段事实）。"""
        session = self._orch.pool.get(session_id)
        if session is None:
            return
        await session.emit_outcome(outcome_kind_for_reason(reason))

    async def cancel_handoff_session(self, session_id: str) -> dict[str, Any]:
        """取消 handoff 会话：停运行时、改判 fail、落名册并补发结局事件。"""
        session = self._orch.pool.get(session_id)
        if not session:
            return {"ok": False, "error": "Session not found"}
        if session.role != "handoff_agent":
            return {"ok": False, "error": "Not a handoff session"}

        # 先脱离 loop 再停止，避免 stop 异常被 loop 捕获
        await self._orch.deactivate_session(session, pause=False)
        await self._orch.pool.stop(session_id)

        session.result = "fail"
        session.loop_status = "no"
        session.stop_reason = "user_cancel"
        await self._orch.pool.persist(session)

        # pool.stop 已发过 stopped（user_pause）结局；改判 user_cancel+fail 是新的阶段事实，须再发一条
        await self.emit_outcome_for_reason(session_id, session.stop_reason)
        return {"ok": True}

    async def delete(
        self,
        session_id: str,
        *,
        clean_reconstruct: str | None = None,
    ) -> dict[str, Any]:
        """删除 session：stop( reap worker) → 清声明的 stage 产物 → 移出 pool → 清 events。

        workflow 成员（归属 RunKind.WORKFLOW 的 run）在停止/清理前被拒绝，抛
        ``WorkflowSessionOperationError`` 并保留会话、事件与产物；整 Run 删除请经
        ``RunAPI.delete()`` 级联处理。

        stop 走完整路径 ``orchestrator.stop_session``（= engine.request_stop + pool.stop +
        driver.kill），**不是**直接 ``pool.stop``——后者不设 loop engine 的 ``_stop_event``，
        worker 子进程在当前 query 被杀后会被下一轮 iteration 重新拉起，表现为 delete 后面板
        仍一直有输出（停按钮走 stop_session 所以管用，delete 绕过它所以不管用）。先 stop 再
        清产物：worker 已死才删它的文件，避免它就地重建（曾出现 delete 后 worker 把被删的产物
        又做出来、一路跑到 let_exit）。

        清 stage 产物是该 session 在 workflow-controller.yaml 声明的 artifact(= 门禁查的那批文件/
        目录)。没声明 stages 的 session 这步空操作。这让 delete→start 从干净态重跑——
        旧产物不会把进度顶到完成态、也不会让新 session 秒完成跳过真实门禁/reviewer 循环。
        未声明的文件(用户自己的源码等)不动;逃出 cwd 的 artifact 路径跳过(``_clean_stage_artifacts``)。

        Args:
            clean_reconstruct: 重建 session 磁盘清理范围。
                ``"workflow_controller"`` = 清 .workflow-controller，以及仅当重建创建时的 .opencode/.git；
                ``"all"`` = rmtree 整个 target_cwd（前端须二次确认）；
                ``None`` = 不清。recent_dirs.json 同步不受此影响。非法值抛 ValueError。

        Returns: ``{"ok": bool, "deleted_session_ids": [session_id]}``。
        """
        if clean_reconstruct is not None and clean_reconstruct not in (
            "workflow_controller",
            "all",
        ):
            raise ValueError(
                f"clean_reconstruct must be 'workflow_controller', 'all', or None; got {clean_reconstruct!r}"
            )
        await self._assert_session_writable(session_id)
        deleted: list[str] = []
        await self._delete_one(
            session_id,
            clean_reconstruct=clean_reconstruct,
            deleted=deleted,
        )
        return {"ok": True, "deleted_session_ids": deleted}

    async def import_opencode_session(self, opencode_session_id: str) -> str:
        """导入 OpenCode 历史，保留续跑绑定。"""
        return await self._import_history(TranscriptReader.opencode_import(), opencode_session_id)

    def claude_scan_user_homes(self) -> bool:
        """Claude 配置目录跨用户主目录扫描开关（AppConfig 字段的 API 暴露）。

        Web 侧定位转录源时经 CoreAPI 读此标志。
        """
        orch = getattr(self, "_orch", None)
        config = getattr(orch, "config", None)
        return scan_user_homes_enabled(config)

    def list_claude_sessions(self, directory: str = "") -> list[dict[str, Any]]:
        """列出可导入的 Claude 会话。"""
        reader = TranscriptReader.claude_import(scan_user_homes=self.claude_scan_user_homes())
        return [_history_item(meta) for meta in reader.list_sessions(directory)]

    async def import_claude_session(self, claude_session_id: str, directory: str = "") -> str:
        """导入 Claude 历史，保持原有 SDK 续接语义。"""
        reader = TranscriptReader.claude_import(
            directory=directory, scan_user_homes=self.claude_scan_user_homes()
        )
        return await self._import_history(reader, claude_session_id)

    async def _import_history(self, reader: TranscriptReader, native_id: str) -> str:
        """先解析完整历史，成功后创建本地会话并批量写入事件。"""
        history = await asyncio.to_thread(reader.read_session, native_id)
        meta = history.meta
        driver_id = canonical_driver_id(reader.driver_id)
        provider_index, reviewer = self._default_runtime_snapshot(driver_id=driver_id)
        config = SessionConfig(
            name=meta.title or "Imported Session",
            cwd=meta.directory or reader.cwd,
            model=meta.model or None,
            runtime=reader.driver_id,
            provider_index=provider_index,
            reviewer=reviewer,
        )
        session = Session(name=config.name, role=config.role, config=config)
        session.native_session_id = meta.native_id
        session.driver_id = driver_id
        session.loop_status = "no"
        session.stop_reason = "imported"
        events = import_events(history, session.id, config.name)
        await self._orch.pool.save_imported(session, events)
        return session.id

    async def inject_prompt(self, session_id: str, text: str) -> None:
        """注入手动 prompt，同时记录 LOG_MANUAL 事件。"""
        await self._assert_session_writable(session_id)
        await self._orch.inject_prompt(session_id, text)

    async def send_message(self, session_id: str, text: str) -> bool:
        """中断活动查询后注入用户消息，并在原会话上恢复。"""
        await self._assert_session_writable(session_id)
        session = self._orch.pool.get(session_id)
        if session is None:
            # 同步 SQLite 读不上事件循环：经 Orchestrator 缝隙走线程池
            await asyncio.to_thread(
                self._orch.restore_session_from_store,
                session_id,
            )
            session = self._orch.pool.get(session_id)
        if session is None:
            raise ValueError(f"session not found: {session_id}")
        async with session.manual_prompt_guard():
            was_running = session.is_query_active
            # 运行中但没有活动查询的循环可能在等人工输入，只注入、不重启；
            # 只有已暂停会话挂着的 task 才是排空超时留下的残留。
            leftover_runtime = session.state.value == "idle" and self._orch.has_running_runtime(
                session_id
            )
            if was_running or leftover_runtime:
                drained = await self._orch.pause_session(session_id)
                if not drained:
                    raise RuntimeError(
                        f"session {session_id} did not drain; prompt was not delivered"
                    )
            await self._orch.inject_prompt(session_id, text)
            if was_running or session.state.value == "idle":
                await self._orch.resume_session(session_id)
                return True
            return False

    async def register_subagent_hint(
        self,
        session_id: str,
        subagent_type: str,
        hint: str,
    ) -> None:
        self._orch.register_subagent_hint(session_id, subagent_type, hint)
        await self._orch.bus.emit(
            Event.create(
                session_id,
                0,
                EventType.PROMPT_OVERLAY_REGISTERED,
                {"scope": "per_subagent_type", "target": subagent_type, "content": hint},
            )
        )

    async def clear_subagent_hint(
        self,
        session_id: str,
        subagent_type: str | None = None,
        hint_index: int | None = None,
    ) -> dict[str, Any]:
        cleared = self._orch.clear_subagent_hint(session_id, subagent_type, hint_index)
        data: dict[str, Any] = {
            "scope": "per_subagent_type",
            "index": hint_index,
            "cleared": cleared,
        }
        if subagent_type is not None:
            data["target"] = subagent_type
        await self._orch.bus.emit(
            Event.create(
                session_id,
                0,
                EventType.PROMPT_OVERLAY_CLEARED,
                data,
            )
        )
        return {"cleared": cleared}

    def get_subagent_hints(self, session_id: str) -> dict[str, list[str]]:
        return self._orch.get_subagent_hints(session_id)

    def list_subagent_types(self, session_id: str) -> list[str]:
        """Subagent types with an on-disk def for this session's project."""
        session = self._orch.pool.get(session_id)
        if session is None:
            return []
        from workflow_controller.driver.workspace import list_agent_types

        return list_agent_types(session.config.cwd, self.effective_runtime(session_id))

    def register_project_hint(
        self,
        project_dir: str,
        subagent_type: str,
        hint: str,
    ) -> None:
        self._orch.register_project_hint(project_dir, subagent_type, hint)

    def clear_project_hint(
        self,
        project_dir: str,
        subagent_type: str | None = None,
        hint_index: int | None = None,
    ) -> int:
        return self._orch.clear_project_hint(project_dir, subagent_type, hint_index)

    # ── subagent system-prompt hint (opencode overlay) ──────────────────

    def get_project_hints(self, project_dir: str) -> dict[str, list[str]]:
        return self._orch.get_project_hints(project_dir)

    def list_project_agent_types(self, project_dir: str) -> list[str]:
        return self._orch.list_project_agent_types(project_dir)

    async def register_session_instruction(
        self,
        session_id: str,
        instruction: str,
    ) -> None:
        self._orch.register_session_instruction(session_id, instruction)
        await self._orch.bus.emit(
            Event.create(
                session_id,
                0,
                EventType.PROMPT_OVERLAY_REGISTERED,
                {"scope": "global", "content": instruction},
            )
        )

    async def clear_session_instruction(
        self,
        session_id: str,
        instruction_index: int | None = None,
    ) -> dict[str, Any]:
        cleared = self._orch.clear_session_instruction(session_id, instruction_index)
        await self._orch.bus.emit(
            Event.create(
                session_id,
                0,
                EventType.PROMPT_OVERLAY_CLEARED,
                {"scope": "global", "index": instruction_index, "cleared": cleared},
            )
        )
        return {"cleared": cleared}

    # ── project-dir-keyed hints (pre-session, main Dashboard) ────────────
    # Operate on the project directory directly so hints can be registered
    # before any session exists; transferred into the session on start.

    def get_session_instructions(self, session_id: str) -> list[str]:
        return self._orch.get_session_instructions(session_id)

    def register_project_instruction(
        self,
        project_dir: str,
        instruction: str,
    ) -> None:
        self._orch.register_project_instruction(project_dir, instruction)

    def clear_project_instruction(
        self,
        project_dir: str,
        instruction_index: int | None = None,
    ) -> int:
        return self._orch.clear_project_instruction(project_dir, instruction_index)

    def get_project_instructions(self, project_dir: str) -> list[str]:
        return self._orch.get_project_instructions(project_dir)

    # ── global session instructions (opencode `instructions` overlay) ────
    # Register/clear/get global instructions appended to ALL agents' system
    # prompts (worker + every subagent) via the opencode `instructions` config
    # section. Multiple instructions accumulate; build_config_content combines
    # them into one temp file referenced by OPENCODE_CONFIG_CONTENT on the next
    # query() (iteration boundary). Non-invasive (disk .md untouched),
    # reversible, session-scoped. Complementary to per-type subagent hints.

    def set_reviewer_mode(self, mode: str) -> None:
        self._orch.set_reviewer_mode(mode)

    def _default_runtime_snapshot(
        self,
        runtime: str | None = None,
        *,
        driver_id: str | None = None,
    ) -> tuple[int | None, SessionReviewerConfig]:
        from workflow_controller.driver.factory import resolve_runtime
        from workflow_controller.driver.providers import default_worker_index

        rotator = getattr(self._orch, "auth_rotator", None)
        resolved_runtime = driver_id or resolve_runtime(runtime or self._orch.config.runtime)
        provider_index = default_worker_index(resolved_runtime, rotator)
        reviewer_provider_index = (
            rotator.get_default_provider_index(capability="reviewer")
            if rotator is not None
            else None
        )
        reviewer_config = self._orch.config.reviewer
        mode = getattr(self._orch, "reviewer_mode", "auto")
        if mode not in ("auto", "manual"):
            mode = "auto"
        reviewer = SessionReviewerConfig(
            enabled=reviewer_config.enabled,
            mode=mode,
            model=reviewer_config.model,
            provider_index=reviewer_provider_index,
            timeout_seconds=reviewer_config.timeout_seconds,
            thinking_budget_tokens=reviewer_config.thinking_budget_tokens,
            max_tokens=reviewer_config.max_tokens,
            thinking_mode=reviewer_config.thinking_mode,
            task_goal=reviewer_config.task_goal,
        )
        return provider_index, reviewer

    def _start_reviewer_snapshot(
        self,
        project_dir: str,
        src: AppConfig,
        reviewer: ReviewerStartOverrides,
        default_reviewer: SessionReviewerConfig,
        task_goal: str,
    ) -> SessionReviewerConfig:
        """start 实际生效的 reviewer 配置：启动页覆盖优先，缺项回落项目/全局值。"""
        effective_reviewer_model = reviewer.model or src.reviewer.model
        if reviewer.thinking_mode not in (
            None,
            "",
            "disabled",
            "enabled",
            "adaptive",
            "omitted",
        ):
            raise ValueError(f"Unsupported reviewer thinking mode: {reviewer.thinking_mode!r}")
        thinking = resolve_reviewer_thinking(
            project_dir,
            self._orch.config.reviewer,
            budget_override=reviewer.thinking_budget_tokens,
            max_tokens_override=reviewer.max_tokens,
            mode_override=reviewer.thinking_mode,
        )
        reviewer_mode = getattr(self._orch, "reviewer_mode", "auto")
        if reviewer_mode not in ("auto", "manual"):
            reviewer_mode = "auto"
        return SessionReviewerConfig(
            enabled=reviewer.enabled if reviewer.enabled is not None else src.reviewer.enabled,
            mode=reviewer_mode,
            model=effective_reviewer_model,
            provider_index=(
                reviewer.provider_index
                if reviewer.provider_index is not None
                else default_reviewer.provider_index
            ),
            timeout_seconds=src.reviewer.timeout_seconds,
            thinking_mode=thinking.mode,
            thinking_budget_tokens=thinking.budget_tokens,
            max_tokens=thinking.max_tokens,
            task_goal=task_goal,
        )

    def _build_start_config(
        self,
        *,
        project_dir: str,
        prompt: str | None,
        runtime: str | None,
        model: str | None,
        cli_wrapper: str | None,
        system_prompt: str | None,
        provider_index: int | None,
        reviewer: ReviewerStartOverrides,
        loop: Any,
        task_goal: str,
        src: AppConfig,
    ) -> SessionConfig:
        """解析 start 的有效值（runtime/wrapper/model/provider/reviewer 快照）并组装配置。"""
        effective_runtime = runtime or src.runtime
        effective_cli_wrapper = src.cli_wrapper if cli_wrapper is None else cli_wrapper
        if effective_cli_wrapper not in ("", "cpx"):
            raise ValueError(f"Unsupported CLI wrapper: {effective_cli_wrapper!r}")
        default_provider_index, default_reviewer = self._default_runtime_snapshot(effective_runtime)
        reviewer_snapshot = self._start_reviewer_snapshot(
            project_dir, src, reviewer, default_reviewer, task_goal
        )
        effective_model = model or src.model
        effective_provider_index = (
            provider_index if provider_index is not None else default_provider_index
        )
        model_pinned = _start_model_pinned(self._orch, effective_model, effective_provider_index)
        return _start_session_config(
            project_dir=project_dir,
            prompt=prompt,
            system_prompt=system_prompt,
            runtime=effective_runtime,
            cli_wrapper=effective_cli_wrapper,
            model=effective_model,
            provider_index=effective_provider_index,
            model_pinned=model_pinned,
            src=src,
            reviewer=reviewer_snapshot,
            loop=loop,
            task_goal=task_goal,
        )

    def _resolve_session_name(self, session_id: str) -> str:
        s = self._orch.pool.get(session_id)
        if s is None:
            return session_id[:12]
        name = s.name
        if _is_design_md_compliant_name(name):
            return name
        meta = _native_metadata(s)
        title = meta.title if meta else None
        return title if title else name

    # ── project-dir-keyed global instructions (pre-session, Dashboard) ────
    # Operate on the project directory directly so instructions can be
    # registered before any session exists; transferred into the session on
    # start.

    def _sync_session_name(self, session_id: str) -> None:
        """补全 Agent 生成的会话标题，保留结构化交接名称。"""
        s = self._orch.pool.get(session_id)
        if s is None:
            return
        name = s.name
        if _is_design_md_compliant_name(name):
            return  # Keep structured names as-is
        meta = _native_metadata(s)
        title = meta.title if meta else None
        if title and title != name:
            try:
                self._orch.event_router.update_session_name_sync(session_id, title)
                s.name = title
            except Exception:
                logger.debug("failed to sync session name for %s", session_id, exc_info=True)

    def _populate_chain(self, info: SessionInfo, session_id: str) -> None:
        pred = self._orch.event_router.get_predecessor_sync(session_id)
        if pred:
            info.predecessor = {
                "id": pred["from_session_id"],
                "name": self._resolve_session_name(pred["from_session_id"]),
            }
        succs = self._orch.event_router.get_successors_sync(session_id)
        info.successors = [
            {"id": succ["to_session_id"], "name": self._resolve_session_name(succ["to_session_id"])}
            for succ in succs
        ]

    async def _assert_session_writable(self, session_id: str) -> None:
        """单一写者守卫：workflow 成员拒绝直通并指路 run 面；其余成员零改动放行。"""
        aff = self._orch.affiliation.resolve(session_id)
        if aff is None:
            return
        try:
            run = await self._orch.run_store.get(aff.run_id)
        except RunNotFoundError:
            return  # 记录已无此 run：无 run 平面可指路，按无归属直通
        if run.kind == RunKind.WORKFLOW:
            raise WorkflowSessionOperationError(session_id, aff.run_id)

    def _session_birth_traceback(
        self, session_id: str, session: object | None
    ) -> dict[str, Any] | None:
        """删除时取 birth_traceback：pool 命中直接取；否则扫 sessions 表预解析
        （须在 delete_session 删行前完成；读失败仅记日志，不阻断删除）。
        """
        if session is not None:
            pm = getattr(session, "plugin_metadata", None) or {}
            bt = (pm.get("agent_traceback") or {}).get("birth_traceback")
            if isinstance(bt, dict):
                return bt
        try:
            return self._orch.event_router.read_session_birth_traceback(session_id)
        except Exception:
            logger.debug(
                "delete: read_session_birth_traceback(%s) failed (non-fatal)",
                session_id[:12],
                exc_info=True,
            )
            return None

    async def _delete_one(
        self,
        session_id: str,
        *,
        clean_reconstruct: str | None = None,
        deleted: list[str],
    ) -> None:
        """删单个 session。``deleted`` 收集已删 id 供响应体聚合。

        session 不在 pool 时（重启孤儿），从 event_router 预解析 birth_traceback
        （须在 sessions 行被删除前），注入事件 data 让插件清理能拿到 fork_root。
        """
        session = self._orch.pool.get(session_id)
        # 先停 worker（完整 stop 路径 reap 整个进程组），再清它的产物。
        await self._orch.stop_session(session_id)
        if session is not None:
            cwd = getattr(session.config, "cwd", None)
            stages = list(getattr(session.config, "stages", None) or [])
            if cwd and stages:
                removed = _clean_stage_artifacts(cwd, stages)
                if removed:
                    logger.info(
                        "delete: cleaned %d stage artifacts for %s: %s",
                        len(removed),
                        session_id[:12],
                        removed,
                    )
        birth = self._session_birth_traceback(session_id, session)
        self._orch.pool.remove(session_id)
        # sessions 表行已删，归属随行回收——隐式连 run 行，显式成员行保留。
        await self._orch.reclaim_deleted_session_affiliation(session_id)
        # 必须在 delete_session 之前 emit：bus.emit 会落盘事件，若放在 delete_session
        # 之后，事件会重新写回刚清空的 DB 留下孤儿行。先 emit 再 delete_session：
        # 事件落入正确项目库，随即被清掉。插件以拦截器（而非观察者）内联清理
        # fork_root / checkpoint 等 own 状态，保证同步返回前清理完成。
        #
        # birth_traceback 经事件 data 直接透传：session 此时已从 pool 移除，
        # 插件无法再经 pool.get 拿到它。
        await self._orch.bus.emit(
            Event.create(
                session_id=session_id,
                iteration=0,
                event_type="session_delete",
                data={
                    "session_id": session_id,
                    "birth_traceback": birth,
                    "clean_reconstruct": clean_reconstruct,
                },
            )
        )
        # 清事件 + metadata（含刚由 bus.emit 落盘的 session_delete 事件行）。
        self._orch.event_router.delete_session(session_id)
        deleted.append(session_id)
