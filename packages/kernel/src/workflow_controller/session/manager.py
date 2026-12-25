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

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from copy import copy
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.factory import canonical_driver_id, resolve_driver_id
from workflow_controller.driver.transcript_manager import TranscriptManager
from workflow_controller.driver.transcript_types import TranscriptContext
from workflow_controller.session.session import Session, SessionState
from workflow_controller.support.tasks import finish_before_cancel

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from workflow_controller.config.settings import AppConfig, SessionConfig
    from workflow_controller.driver.transcript_types import RawInteraction
    from workflow_controller.store.event_router import EventStoreRouter

logger = logging.getLogger(__name__)


class InvalidDriverBindingError(ValueError):
    """已保存的驱动标识损坏，不能按旧记录推测来源。"""

    def __init__(self) -> None:
        super().__init__("Invalid session driver_id")


def stored_driver_id(config: Mapping[str, Any], native_session_id: str | None) -> str | None:
    """读取已保存的驱动，旧记录仅在有原生 ID 时沿用显式运行时。"""
    if "driver_id" in config:
        driver_id = config["driver_id"]
        if driver_id is None and not native_session_id:
            return None  # 首次激活前尚未选择驱动。
    elif native_session_id and config.get("runtime"):
        driver_id = config["runtime"]
    else:
        return None
    if not isinstance(driver_id, str) or not driver_id.strip():
        raise InvalidDriverBindingError()
    return canonical_driver_id(driver_id)


def stored_session_config(row: dict[str, Any]) -> dict[str, Any]:
    """读取离池会话的配置，按恢复执行时的规则解析驱动绑定。"""
    config = json.loads(row.get("config_json") or "{}")
    if not isinstance(config, dict):
        raise ValueError("Invalid stored session configuration")
    config["driver_id"] = stored_driver_id(config, row.get("native_session_id"))
    return config


def effective_driver_id(
    config: AppConfig, *, bound: str | None, requested: str | None = None
) -> str:
    """查询会话时优先沿用已保存的绑定，无来源信息时沿用运行时默认规则。"""
    return resolve_driver_id(requested or config.runtime, driver_id=bound)


def transcript_context(
    session_id: str,
    pool: SessionPool,
    router: EventStoreRouter,
) -> dict[str, Any] | None:
    """读取内存或持久会话的转录定位字段，不恢复池驻留。"""
    session = pool.get(session_id)
    if session is None:
        row = router.get_session_sync(session_id)
        if row is None:
            return None
        native_session_id = row["native_session_id"]
        config = stored_session_config(row)
        name = config.get("name") or row.get("name")
    else:
        native_session_id = session.native_session_id
        cfg = session.config
        config = {
            "driver_id": session.bound_driver_id,
            "runtime": cfg.runtime,
            "cwd": cfg.cwd,
            "env_overrides": cfg.env_overrides,
            "cli_wrapper": cfg.cli_wrapper,
            "codex_subscription_home": cfg.codex_subscription_home,
        }
        name = cfg.name
    return {
        "native_session_id": native_session_id,
        "name": name or session_id,
        "runtime": config.get("driver_id") or config.get("runtime") or "",
        "cwd": config.get("cwd") or "",
        "env_overrides": config.get("env_overrides"),
        "cli_wrapper": config.get("cli_wrapper") or "",
        "codex_subscription_home": config.get("codex_subscription_home"),
    }


def transcript_request(info: dict[str, Any] | None, config: AppConfig) -> TranscriptContext:
    """验证查询所需的绑定，配置损坏时不猜测其他转录来源。"""
    if info is None:
        raise ValueError("Session not found")
    env = info["env_overrides"]
    if env is not None and not isinstance(env, dict):
        raise TypeError("Invalid stored env_overrides")
    return TranscriptContext(
        native_session_id=info["native_session_id"],
        driver_id=effective_driver_id(config, bound=info["runtime"] or None),
        cwd=info["cwd"],
        env=env,
        scan_user_homes=config.claude_scan_user_homes,
        cli_wrapper=info["cli_wrapper"],
        codex_subscription_home=info["codex_subscription_home"],
    )


def read_transcript(
    session_id: str, pool: SessionPool, router: EventStoreRouter, config: AppConfig
) -> list[RawInteraction]:
    """按 Axcor ID 读取当前绑定的历史，不创建或恢复可执行会话。"""
    info = transcript_context(session_id, pool, router)
    return TranscriptManager.read_session(transcript_request(info, config))


class SessionPool:
    def __init__(self) -> None:
        self._sessions: dict[str, Session] = {}
        # 坏行只作历史展示，不构造可执行的 Session，避免停机持久化覆盖原始身份。
        self._invalid_bindings: dict[str, dict[str, Any]] = {}
        self._configs: dict[str, SessionConfig] = {}
        self._event_router: Any = None  # EventStoreRouter, set via set_event_router()
        # session 创建入口回调（run 归属铸造）：一切创建路径（含 import/重建旁路）都过这里
        self._affiliation_hook: Callable[[Session, SessionConfig, dict], Awaitable[bool]] | None = (
            None
        )
        self._release_native_route: Callable[[str, str], Awaitable[None]] | None = None

    @staticmethod
    def _roster_fields(session: Session) -> dict[str, Any]:
        """sessions 表行字段（键为 sessions 表列名）。"""
        fls = session.final_loop_status.value if session.final_loop_status else None
        config = session.config.model_dump()
        config["active_seconds"] = session.active_seconds
        # 旧记录没有来源线索时保留缺字段，不能将未知绑定写成显式坏值。
        if session.bound_driver_id is not None:
            config["driver_id"] = session.bound_driver_id
        return {
            "id": session.id,
            "name": session.name,
            "role": session.role,
            "state": session.state.value,
            "loop_status": session.loop_status,
            "stop_reason": session.stop_reason,
            "loop_hold": session.loop_hold,
            "config_json": json.dumps(config, default=str),
            "native_session_id": session.native_session_id,
            "created_at": session.created_at.isoformat(),
            "last_activity": session.last_activity.isoformat(),
            "current_iteration": session.current_iteration,
            "birth_handoff_doc": session.birth_handoff_doc,
            "result": session.result,
            "last_error": session.last_error,
            "plugin_metadata": json.dumps(
                getattr(session, "plugin_metadata", {}),
                default=str,
            )
            if getattr(session, "plugin_metadata", None)
            else None,
            "final_loop_status": fls,
            "retry_count": session.retry_count,
            "last_stop_reason": session.last_stop_reason,
        }

    def set_event_router(self, router: Any) -> None:
        """Inject EventStoreRouter for database persistence."""
        self._event_router = router

    def set_affiliation_hook(
        self,
        hook: Callable[[Session, SessionConfig, dict], Awaitable[bool]] | None,
        *,
        release_native_route: Callable[[str, str], Awaitable[None]] | None = None,
    ) -> None:
        """挂 session 创建入口回调：隐式创建与 sessions 表写入单事务落账并回写 config.run_id。

        回调返回 True 表示 sessions 表行已随创建同事务写入（pool 不再单独写）。
        """
        self._affiliation_hook = hook
        self._release_native_route = release_native_route

    async def persist(self, session: Session) -> bool:
        """公开回写面：外部调用点（orchestrator 恢复链等）落 sessions 表投影，返回是否写入成功。"""
        # 取锁后再生成整行快照，取消时也要等 SQLite 写完才能换绑。
        async with session.binding_lock:
            return await finish_before_cancel(self._persist_session(session))

    async def register_native_id(
        self,
        session: Session,
        native_id: str,
        register_route: Callable[[str, str], Awaitable[None]],
    ) -> None:
        """同一会话的身份检查、首次保存和路由登记不能与重置交错。"""
        async with session.binding_lock:
            if session.native_session_id != native_id:
                if session.native_session_id or session.retired_native_session_id == native_id:
                    logger.debug("Ignoring stale native session ID for session %s", session.id)
                    return
                pending = copy(session)
                pending.native_session_id = native_id
                await self._commit_binding(session, pending)
                logger.info(
                    "Captured native_session_id %s for session %s", native_id[:12], session.id[:12]
                )
            await finish_before_cancel(register_route(session.id, native_id))

    async def save_binding(
        self,
        session: Session,
        driver_id: str | None,
        native_session_id: str | None,
        *,
        config: SessionConfig | None = None,
        fresh: bool = False,
    ) -> None:
        """重新开始必须清空原生 ID。换绑须先释放旧路由，再由启动事件登记。"""
        async with session.binding_lock:
            if fresh and native_session_id is not None:
                raise ValueError("Fresh sessions cannot retain a native session ID")
            if native_session_id and session.native_session_id not in (None, native_session_id):
                raise ValueError("Clear the previous native session ID before rebinding")
            pending = copy(session)
            pending.config = config if config is not None else session.config
            if fresh:
                # 预览重置后的完整记录，不唤醒原会话或发送状态事件。
                pending.pause_event = asyncio.Event()
                pending.set_state_change_hook(None)
                pending.reset(driver_id=driver_id)
            else:
                pending.driver_id = driver_id
                pending.native_session_id = native_session_id
            await self._commit_binding(session, pending, fresh=fresh)

    async def _commit_binding(
        self, session: Session, pending: Session, *, fresh: bool = False
    ) -> None:
        """持有会话锁时保存副本，写入与路由清理成功后再更新原会话。"""
        # 取消调用方不会停止 SQLite 写线程。等它写完再恢复旧行，以免迟到的写入覆盖重试。
        write = asyncio.create_task(self._persist_session(pending))
        try:
            saved = await asyncio.shield(write)
            if (
                saved
                and session.native_session_id
                and not pending.native_session_id
                and self._release_native_route
            ):
                await self._release_native_route(session.id, session.native_session_id)
        except (Exception, asyncio.CancelledError):

            async def restore() -> None:
                """清理路由失败或写入被取消时，先等后台写完再恢复原有身份。"""
                if await write and not await self._persist_session(session):
                    raise RuntimeError(f"Failed to restore driver binding for session {session.id}")

            await finish_before_cancel(restore())
            raise
        if not saved:
            raise RuntimeError(f"Failed to persist driver binding for session {session.id}")
        if session.native_session_id and not pending.native_session_id:
            session.retired_native_session_id = session.native_session_id
        if fresh:
            session.reset(driver_id=pending.driver_id)
        else:
            session.driver_id = pending.driver_id
            session.native_session_id = pending.native_session_id

    async def create(
        self,
        config: SessionConfig,
        *,
        plugin_metadata: dict[str, dict[str, Any]] | None = None,
    ) -> Session:
        """新建 session 并入 pool + 落库。

        plugin_metadata 在入 pool 前设好，避免读端看到空 metadata。
        隐式归属铸造与 sessions 表写入单事务落账（回调返回 True 时 sessions 表行已随 mint 写入）；
        记账写失败不阻断会话——恒等式由 boot 补铸兜底。
        """
        session = Session(
            name=config.name,
            role=config.role,
            config=config,
        )
        if plugin_metadata:
            session.plugin_metadata.update(plugin_metadata)
        self._sessions[session.id] = session
        self._configs[config.name] = config
        roster = self._roster_fields(session)
        roster_persisted = False
        if self._affiliation_hook is not None:
            try:
                roster_persisted = await self._affiliation_hook(session, config, roster)
            except Exception:
                logger.exception("run 归属铸造失败（session=%s）", session.id)
        if not roster_persisted:
            await self.persist(session)
        return session

    @property
    def invalid_bindings(self) -> Mapping[str, dict[str, Any]]:
        """恢复时隔离的原始记录，供只读列表和详情投影。"""
        return self._invalid_bindings.copy()

    def get(self, session_id: str, *, for_execution: bool = False) -> Session | None:
        if for_execution and session_id in self._invalid_bindings:
            raise InvalidDriverBindingError()
        return self._sessions.get(session_id)

    def get_config(self, name: str) -> SessionConfig | None:
        return self._configs.get(name)

    def get_by_name(self, name: str) -> Session | None:
        return next(
            (s for s in self._sessions.values() if s.name == name),
            None,
        )

    async def get_or_create(self, name: str) -> Session:
        existing = self.get_by_name(name)
        if existing:
            return existing
        config = self._configs.get(name)
        if config is None:
            raise ValueError(f"No config registered for session '{name}'")
        return await self.create(config)

    async def stop(self, session_id: str) -> None:
        session = self._sessions.get(session_id)
        if session:
            await session.stop()
            await self.persist(session)

    async def pause(self, session_id: str) -> None:
        session = self._sessions.get(session_id)
        if session:
            await session.pause()
            await self.persist(session)

    async def play(self, session_id: str) -> None:
        session = self.get(session_id, for_execution=True)
        if session:
            await session.play()
            await self.persist(session)

    async def resume(self, session_id: str) -> None:
        session = self.get(session_id, for_execution=True)
        if session:
            await session.resume()
            await self.persist(session)

    async def inject_prompt(self, session_id: str, prompt: str) -> None:
        session = self.get(session_id, for_execution=True)
        if session:
            await session.inject_prompt(prompt)

    async def inject_feedback(self, session_id: str, feedback: str) -> None:
        """向指定 session 注入程序化反馈。"""
        session = self.get(session_id, for_execution=True)
        if session:
            await session.inject_feedback(feedback)

    async def stop_all(self) -> None:
        await asyncio.gather(*(self.stop(sid) for sid in list(self._sessions)))

    def list_sessions(self) -> list[Session]:
        return list(self._sessions.values())

    def remove(self, session_id: str) -> bool:
        """Remove a session from the pool (does not stop running processes)."""
        self._invalid_bindings.pop(session_id, None)
        if session_id in self._sessions:
            del self._sessions[session_id]
            # Also delete from database if event_router is set
            if self._event_router is not None:
                try:
                    self._event_router.delete_session(session_id)
                except Exception:
                    logger.exception("Failed to delete session %s from database", session_id)
            return True
        return False

    def discard(self, session_id: str) -> bool:
        """只从内存移除 session，不改持久记录或 Run 归属。"""
        self._invalid_bindings.pop(session_id, None)
        if session_id in self._sessions:
            del self._sessions[session_id]
            return True
        return False

    def restore_from_store(self, session_id: str) -> Session | None:
        """历史详情按需恢复单个已离开内存的 session。

        与 boot 批量恢复不同，这里保留持久化的终态：DiscardSession 清理
        出池的多为已结束成员，详情读应显示 completed/failed 而非 idle。
        """
        session = self.get(session_id, for_execution=True)
        if session is not None or self._event_router is None:
            return session
        entry = self._event_router.get_session_sync(session_id)
        if entry is None:
            return None
        if not self._restore_session_from_entry(entry, preserve_terminal_state=True):
            if session_id in self._invalid_bindings:
                raise InvalidDriverBindingError()
            return None
        return self._sessions.get(session_id)

    def list_by_state(self, state: SessionState) -> list[Session]:
        return [s for s in self._sessions.values() if s.state == state]

    def load_sessions(self) -> int:
        """Load ghost sessions from events.db sessions table.

        events.db 的 sessions 表是 session 元数据的唯一持久化来源
        （`_persist_session` 每次状态变更实时 UPSERT）。重启时从这里恢复。

        Returns count loaded.
        """
        seen_ids: set[str] = set(self._sessions.keys())
        count = self._restore_ghost_rows(seen_ids) if self._event_router is not None else 0
        if count:
            logger.info("Restored %d ghost session(s)", count)
        return count

    def _restore_ghost_rows(self, seen_ids: set[str]) -> int:
        """逐行恢复 events.db 里池外未见过的 ghost session，返回新增恢复数。"""
        count = 0
        try:
            for row_dict in self._event_router.list_sessions_sync():
                sid = row_dict.get("id")
                if not sid or sid in seen_ids:
                    continue
                if self._restore_session_from_entry(row_dict):
                    seen_ids.add(sid)
                    count += 1
        except Exception:
            logger.exception("Failed to load sessions from events.db")
        return count

    async def _persist_session(self, session: Session) -> bool:
        """Persist session metadata to database if event_router is set; False when the write fails."""
        if self._event_router is None:
            return True
        try:
            await self._event_router.store_session(
                session.id,
                **self._roster_fields(session),
            )
        except Exception:
            logger.exception("Failed to persist session %s", session.id)
            return False
        return True

    def _restore_session_from_entry(
        self,
        entry: dict[str, Any],
        *,
        preserve_terminal_state: bool = False,
    ) -> bool:
        """从 dict（events.db sessions 行 或 sessions.json 条目）还原一个 ghost
        session 到内存 pool。返回是否成功。

        CRITICAL: 所有 ghost session 都加载为 IDLE —— Workflow Controller 重启时没有 loop
        在跑，没有任何 session 可以是 running。这是 redesign.md §2.1 G4:
        "所有 session 都 idle 是允许的，此时没有 loop"。
        例外：preserve_terminal_state（按需详情读）保留持久化的终态
        （completed/stopped/failed）——池外成员只会是已终结被清理的，
        终态无 loop 附着、显示为真相；非终态仍归一 IDLE。
        """
        sid = entry.get("id")
        if not sid or sid in self._sessions:
            return False
        try:
            session = _ghost_session_from_entry(
                entry, preserve_terminal_state=preserve_terminal_state
            )
            self._invalid_bindings.pop(sid, None)
            self._sessions[sid] = session
            self._configs[session.config.name] = session.config
            return True
        except InvalidDriverBindingError as exc:
            self._invalid_bindings[sid] = entry
            logger.warning("Session %s is read-only: %s", sid, exc)
            return False
        except Exception:
            logger.exception("Failed to restore ghost session %s", sid)
            return False


def _apply_entry_fields(session: Session, entry: dict[str, Any], active_seconds: float) -> None:
    """entry 的运行态字段回填到 ghost session。"""
    session.active_seconds = active_seconds
    session.native_session_id = entry.get("native_session_id")
    session.created_at = _parse_dt(entry.get("created_at"))
    session.last_activity = _parse_dt(entry.get("last_activity"))
    session.current_iteration = entry.get("current_iteration", 0)
    fls = entry.get("final_loop_status")
    if fls:
        from workflow_controller.core.loop import LoopStatus

        with contextlib.suppress(ValueError, KeyError):
            session.final_loop_status = LoopStatus(fls)
    session.last_stop_reason = entry.get("last_stop_reason") or "user_stop"
    session.retry_count = entry.get("retry_count") or 0
    # 崩溃遗留的 running 没有存活 runtime；归一为可恢复断点，
    # Run 驱动才能按原 native_session_id 续跑，而不会误生新成员。
    if (entry.get("state") or "").lower() == "running":
        session.loop_status = "no"
        session.stop_reason = "user_pause"
    else:
        session.loop_status = entry.get("loop_status") or "no"
        session.stop_reason = entry.get("stop_reason")
    session.loop_hold = entry.get("loop_hold")
    session.birth_handoff_doc = entry.get("birth_handoff_doc")
    session.result = entry.get("result")
    pm_raw = entry.get("plugin_metadata")
    pm: dict[str, dict[str, Any]] = {}
    if pm_raw:
        if isinstance(pm_raw, str):
            try:
                pm = json.loads(pm_raw) or {}
            except (json.JSONDecodeError, TypeError):
                pm = {}
        elif isinstance(pm_raw, dict):
            pm = pm_raw
    session.plugin_metadata = pm


def _ghost_session_from_entry(
    entry: dict[str, Any],
    *,
    preserve_terminal_state: bool = False,
) -> Session:
    """entry dict → ghost Session（config 解析、终态保留与字段回填）。"""
    from workflow_controller.config.settings import SessionConfig

    # events.db 存的是 config_json (str)，sessions.json 存的是 config (dict)
    cfg_raw = entry.get("config_json") or entry.get("config")
    if isinstance(cfg_raw, str):
        cfg_raw = json.loads(cfg_raw)
    if not isinstance(cfg_raw, dict):
        raise ValueError("Invalid session configuration")
    cfg_raw = cfg_raw.copy()
    driver_id = stored_driver_id(cfg_raw, entry.get("native_session_id"))
    cfg_raw.pop("driver_id", None)
    active_seconds = float(cfg_raw.pop("active_seconds", 0) or 0)
    config = SessionConfig(**cfg_raw)
    session = Session(
        session_id=entry["id"],
        name=entry["name"],
        role=entry["role"],
        config=config,
    )
    if preserve_terminal_state:
        try:
            persisted = SessionState(entry.get("state"))
        except ValueError:
            persisted = SessionState.IDLE
        session.state = (
            persisted
            if persisted.value in ("completed", "stopped", "failed")
            else SessionState.IDLE
        )
    else:
        session.state = SessionState.IDLE
    _apply_entry_fields(session, entry, active_seconds)
    session.driver_id = driver_id
    return session


def _parse_dt(val: str | None) -> Any:
    from datetime import UTC, datetime

    if not val:
        return datetime.now(tz=UTC)
    try:
        parsed = datetime.fromisoformat(val)
    except (ValueError, TypeError):
        return datetime.now(tz=UTC)
    # 历史版本写入 naive 本地时间串，按本地时区补全；全量 aware 写入一个版本后可删除
    return parsed if parsed.tzinfo is not None else parsed.astimezone()
