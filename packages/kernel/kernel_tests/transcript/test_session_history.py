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

"""会话服务通过公共转录协议导入和恢复，不需要正在执行的 Agent。"""

import asyncio
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import AppConfig, SessionConfig
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.driver.claude.sources import claude_project_key
from workflow_controller.driver.transcript import (
    Text,
    ToolResult,
    ToolUse,
    TranscriptReader,
    resolve_roster_source,
)
from workflow_controller.session.events import EventType
from workflow_controller.session.manager import SessionPool
from workflow_controller.store.event_router import EventStoreRouter


def _host(folder):
    """通过独立的会话池读写同一临时事件库，模拟重启。"""
    pool = SessionPool()
    store = EventStoreRouter(folder)
    pool.set_event_router(store)
    return SimpleNamespace(pool=pool, event_router=store, config=AppConfig(runtime="dsh"))


async def test_claude_import_preserves_order_and_resume_binding(tmp_path, monkeypatch):
    """跨行工具结果与 usage 原样归一，重启后按原绑定续跑。"""
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "opencode")
    home = tmp_path / "cc"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    sid = "history-id"
    path = home / "projects" / claude_project_key(str(tmp_path)) / f"{sid}.jsonl"
    path.parent.mkdir(parents=True)
    rows = [
        {"type": "user", "message": {"content": "检查"}},
        {
            "type": "assistant",
            "timestamp": "2026-01-01T00:00:01Z",
            "message": {
                "id": "a1",
                "model": "demo",
                "content": [
                    {"type": "text", "text": "开始"},
                    {
                        "type": "tool_use",
                        "id": "c1",
                        "name": "Read",
                        "input": {"file_path": "notes"},
                    },
                    {"type": "thinking", "thinking": "review"},
                    {"type": "text", "text": "完成"},
                ],
                "usage": {
                    "input_tokens": 10,
                    "cache_read_input_tokens": 3,
                    "cache_creation_input_tokens": None,
                    "output_tokens": 5,
                },
            },
        },
        {
            "type": "user",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "c1",
                        "content": "missing",
                        "is_error": True,
                    }
                ]
            },
        },
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    host = _host(tmp_path)
    oid = await SessionAPI(host).import_claude_session(sid, str(tmp_path))
    events = await host.event_router.get_events(oid)
    assert [event.event_type for event in events] == [
        EventType.LOG_AUTO,
        EventType.ITERATION_START,
        EventType.LOG_MANUAL,
        EventType.ASSISTANT_MESSAGE,
        EventType.TOOL_USE,
        EventType.ASSISTANT_MESSAGE,
        EventType.ASSISTANT_MESSAGE,
        EventType.TOOL_RESULT,
        EventType.STEP_FINISH,
    ]
    assert events[-2].data == {
        "tool_use_id": "c1",
        "tool_name": "Read",
        "content": "missing",
        "is_error": True,
    }
    assert events[-1].data["usage"]["input_tokens"] == 10
    restarted = _host(tmp_path)
    api = SessionAPI(restarted)
    history = api.read_transcript(oid)
    assert restarted.pool.get(oid) is None
    assert history.meta.title == "检查"
    assistant = history.interactions[1]
    assert assistant.id == "a1" and assistant.text() == "开始完成"
    assert assistant.usage.context_tokens == 13
    assert assistant.tool_calls[0].state == "error"
    assert [type(p) for p in assistant.parts] == [Text, ToolUse, Text, Text]
    assert isinstance(history.interactions[-1].parts[0], ToolResult)
    assert api.locate_transcript_source(oid)["filePath"] == str(path)
    session = restarted.pool.restore_from_store(oid)
    assert session.driver_id == "claude_sdk" and session.native_session_id == sid
    assert session.stop_reason == "imported"
    await session.resume()
    driver = session._create_driver_for_query(1)
    assert driver.driver_id == "claude_sdk" and driver._resume == sid


async def test_open_code_v2_import_uses_same_history_as_export(tmp_path, monkeypatch):
    """纯 v2 库也可以列举、导入、展示与导出。"""
    path = tmp_path / "history.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session_v2(id, title, directory, parent_id);
            CREATE TABLE session_message(id,session_id,type,seq,time_created,data);
            INSERT INTO session_v2 VALUES ('ses-v2','标题','/demo',NULL);
            INSERT INTO session_message VALUES ('a','ses-v2','user','1','1000','{"text":"test"}');
            INSERT INTO session_message VALUES ('b','ses-v2','assistant','2','2000',
              '{"content":[{"type":"text","text":"完成"},{"type":"tool","id":"c1","name":"bash","state":{"status":"completed","content":"file-a"}}]}');
        """)
    monkeypatch.setenv("OPENCODE_DB_PATH", str(path))
    host = _host(tmp_path)
    api = SessionAPI(host)
    assert api.list_opencode_sessions()[0]["id"] == "ses-v2"
    oid = await api.import_opencode_session("ses-v2")
    events = await host.event_router.get_events(oid)
    assert [event.data["id"] for event in events if event.event_type == EventType.TOOL_USE] == [
        "c1"
    ]
    assert [e.data["content"] for e in events if e.event_type == EventType.TOOL_RESULT] == [
        "file-a"
    ]
    assert api.read_transcript(oid).interactions[1].text() == "完成"
    row = host.event_router.get_session_sync(oid)
    assert json.loads(row["config_json"])["driver_id"] == "opencode"
    assert resolve_roster_source(row).path == path


async def test_corrupt_history_is_rejected_before_import(tmp_path, monkeypatch):
    """读取失败时不新建部分导入的会话。"""
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    path = tmp_path / "projects" / claude_project_key(str(tmp_path)) / "invalid.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text('{"type":"user","message":{"content":"question"}}\n{')
    host = _host(tmp_path)
    with pytest.raises(ValueError):
        await SessionAPI(host).import_claude_session("invalid", str(tmp_path))
    assert not host.pool.list_sessions()
    assert not host.event_router.list_sessions_sync()


def test_compressed_proxy_capture_uses_recorded_format(tmp_path):
    """包装器可让 Codex 用 Claude 格式读取，原驱动身份保持独立。"""
    import gzip

    capture = tmp_path / "cpx-native.jsonl.gz"
    with gzip.open(capture, "wt") as stream:
        stream.write(json.dumps({"type": "user", "message": {"content": "hello"}}))
    reader = TranscriptReader(
        "codex_cli", cwd=str(tmp_path), cli_wrapper="cpx", env={"CANNBOT_PROXY_DIR": str(tmp_path)}
    )
    assert reader.read_session("native").interactions[0].text() == "hello"


def test_usage_without_step_counts_retains_session_totals():
    """仅有结束标记时保留累计用量，有分步计量时不再叠加累计值。"""
    from workflow_controller.driver.transcript import (
        RawInteraction,
        StepFinish,
        TokenUsage,
        Transcript,
        TranscriptMeta,
    )
    from workflow_controller.session.history import import_events

    meta = TranscriptMeta("test", cumulative_usage=TokenUsage(input=321, output=31, cost=0.35))
    for step, expected in [
        (StepFinish(finish_reason="stop"), 321),
        (StepFinish(TokenUsage(input=5)), 5),
    ]:
        history = Transcript(meta, [RawInteraction(role="assistant", parts=(step,))])
        events = import_events(history, "local-id", "test")
        counts = [
            event.data["usage"]["input_tokens"]
            for event in events
            if event.event_type == EventType.STEP_FINISH and event.data["usage"]
        ]
        assert counts == [expected]


def test_opencode_custom_path_and_cross_format_read(tmp_path):
    """同一自定义库用于历史、上下文、快照及兼容导出，JSONL 的空缓存项可回读。"""
    from workflow_controller.driver.context import read_main_context, snapshot_main_source
    from workflow_controller.driver.opencode.export import write_opencode_session
    from workflow_controller.driver.transcript import TranscriptSource, load_transcript

    path = tmp_path / "history #1.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript("""
            CREATE TABLE session_v2(id, title, model, parent_id);
            CREATE TABLE session_message(id,session_id,type,seq,time_created,data);
            INSERT INTO session_v2 VALUES ('parent','New session 1','p/m',NULL);
            INSERT INTO session_message VALUES ('a','parent','assistant','1','1000',
              '{"content":[{"type":"text","text":"ok"}],"finish":"stop","tokens":{"input":10,"output":5,"cache":{"read":3}}}');
        """)
    env = {"OPENCODE_DB_PATH": str(path)}
    reader = TranscriptReader("opencode", env=env)
    assert reader.display_metadata("parent").model == "p/m"
    assert not reader.display_metadata("parent").title
    assert read_main_context("opencode", ".", "parent", env) == 13
    assert snapshot_main_source("opencode", ".", "parent", tmp_path / "snapshot.jsonl", env)
    output = tmp_path / "result.jsonl"
    assert write_opencode_session(path, "parent", output)
    history = load_transcript(TranscriptSource("claude-code", "claude-jsonl", output), "parent")
    assert history.interactions[0].usage.context_tokens == 13
    assert history.interactions[0].text() == "ok"


@pytest.mark.parametrize("failure", ["events", "persist", "cancel"])
async def test_failed_history_import_removes_only_its_own_records(tmp_path, monkeypatch, failure):
    """写入失败或取消后，原会话与同名配置保留，重试只登记一次。"""
    home = tmp_path / "cc"
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    log = home / "projects" / claude_project_key(str(tmp_path)) / "incoming.jsonl"
    log.parent.mkdir(parents=True)
    log.write_text(json.dumps({"type": "user", "message": {"content": "same title"}}) + "\n")
    host = Orchestrator(AppConfig(project_dir=str(tmp_path)))
    api = SessionAPI(host)
    existing = await host.pool.create(SessionConfig(name="same title", cwd=str(tmp_path)))
    original = host.affiliation.resolve(existing.id)
    assert original is not None
    entered, release = asyncio.Event(), asyncio.Event()
    write = host.event_router.store_many
    failed_id = None

    async def write_then_fail(events):
        """模拟事件已写入但上层收到异常或取消。"""
        nonlocal failed_id
        failed_id = events[0].session_id
        if failure == "cancel":
            entered.set()
            await release.wait()
        await write(events)
        if failure == "events":
            raise OSError("event write failed")

    async def fail_persist(session):
        """模拟最终的会话记录写入失败。"""
        return False

    async def load():
        """从同一个原生文件导入和重试。"""
        return await api.import_claude_session("incoming", str(tmp_path))

    with monkeypatch.context() as patch:
        patch.setattr(host.event_router, "store_many", write_then_fail)
        if failure == "persist":
            patch.setattr(host.pool, "persist", fail_persist)
        if failure == "cancel":
            task = asyncio.create_task(load())
            await asyncio.wait_for(entered.wait(), 5)
            assert host.pool.get(failed_id) is None
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(OSError if failure == "events" else RuntimeError):
                await load()

    assert failed_id and host.pool.get(failed_id) is None
    assert host.pool.get_config(existing.name) is existing.config
    assert host.affiliation.resolve(failed_id) is None
    assert host.affiliation.resolve(existing.id) == original
    assert host.event_router.get_session_sync(failed_id) is None
    assert await host.event_router.get_events(failed_id) == []
    with closing(sqlite3.connect(host.event_router.db_path)) as db:
        assert db.execute("SELECT run_id FROM runs").fetchall() == [(original.run_id,)]
        assert db.execute("SELECT session_id FROM run_sessions").fetchall() == [(existing.id,)]
    imported = await load()
    assert imported != failed_id
    assert host.event_router.get_session_sync(imported)["native_session_id"] == "incoming"
    events = await host.event_router.get_events(imported)
    assert events and {e.run_id for e in events} == {host.affiliation.resolve(imported).run_id}
    assert len(await host.run_store.list_run_affiliations()) == 2
