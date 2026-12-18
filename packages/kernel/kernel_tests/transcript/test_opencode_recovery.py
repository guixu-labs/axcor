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

"""OpenCode 会话定位、失败重试和历史快查。"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from workflow_controller.driver.opencode import cli, replay
from workflow_controller.driver.opencode.audit import read_audit_source
from workflow_controller.driver.opencode.context import read_context
from workflow_controller.driver.opencode.sources import find_opencode_db
from workflow_controller.driver.opencode.store import opencode_db_path
from workflow_controller.driver.opencode.transcript import load_transcript
from workflow_controller.driver.transcript import TranscriptReader
from workflow_controller.driver.transcript.replay import ForkRequest
from workflow_controller.session.events import EventType


@pytest.fixture(autouse=True)
def _isolated_home(tmp_path, monkeypatch):
    """隔离宿主的原生库、项目配置与认证目录。"""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PWD", str(tmp_path))
    for key in ("OPENCODE_DB_PATH", "OPENCODE_DB", "OPENCODE_PROJECT_DIR", "XDG_DATA_HOME"):
        monkeypatch.delenv(key, raising=False)


def _database(path: Path, text: str = "bound") -> Path:
    """创建一份可按原生 ID 重放的最小历史。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
            CREATE TABLE session(id PRIMARY KEY,parent_id,directory,title,time_created,time_updated);
            CREATE TABLE message(id PRIMARY KEY,session_id,time_created,time_updated,data);
            CREATE TABLE part(id PRIMARY KEY,message_id,session_id,time_created,time_updated,data);
            INSERT INTO message VALUES ('msg1','s',1,1,
                '{"role":"assistant","time":{"completed":1},"tokens":{"input":1200}}');
            INSERT INTO message VALUES ('msg2','s',2,2,
                '{"role":"assistant","time":{"completed":2},"tokens":{"input":0}}');
        """)
        db.execute("INSERT INTO session VALUES ('s',NULL,?,?,1,2)", (str(path.parent), text))
        db.execute(
            "INSERT INTO part VALUES ('p','msg1','s',1,1,?)",
            (json.dumps({"type": "text", "text": text}),),
        )
    return path


def _request(tmp_path: Path, env: dict[str, str]) -> ForkRequest:
    """请求在隔离目录对同一源会话的最终检查点创建分支。"""
    return ForkRequest(
        source_session_id="s",
        source_cwd=str(tmp_path / "original"),
        source_env=env,
        target_cwd=tmp_path / "fork",
        fork_id="test",
        title="test",
        checkpoint_at="",
        agent_id="",
        agent_type="",
        final_checkpoint=True,
        main_part_id=None,
        snapshot_timeout_seconds=1,
    )


@pytest.mark.parametrize("key", ["OPENCODE_DB_PATH", "OPENCODE_DB", "XDG_DATA_HOME"])
def test_explicit_session_binding_wins_over_residual_database(tmp_path, key):
    """同一 ID 出现在两个库时，目录内残留库不能覆盖显式绑定。"""
    bound = _database(tmp_path / "known/opencode/opencode.db")
    binding = bound.parent.parent if key == "XDG_DATA_HOME" else bound
    request = _request(tmp_path, {key: str(binding)})
    _database(opencode_db_path(replay.fork_env(Path(request.source_cwd))), "residual")
    result = replay.fork_history(request)
    assert replay.read_main_session_messages(result.native_session_id, result.env) == [
        {"type": "text", "text": "bound"}
    ]


@pytest.mark.parametrize("error", [sqlite3.OperationalError, asyncio.CancelledError])
def test_seed_failure_leaves_no_database_and_allows_retry(tmp_path, monkeypatch, error):
    """在 SQLite 开始写入后失败或取消，目标和源原件均不受影响。"""
    source = _database(tmp_path / "source.db")
    original = source.read_bytes()
    request = _request(tmp_path, {"OPENCODE_DB_PATH": str(source)})
    dest = opencode_db_path(replay.fork_env(request.target_cwd))
    dest.parent.mkdir(parents=True)
    marker = dest.parent / "existing"
    marker.write_bytes(b"preserve")

    def interrupt(db, *args, **kwargs):
        """确认写入事务已开始，再注入异常。"""
        assert db.in_transaction
        raise error("interrupted")

    expected = ValueError if error is sqlite3.OperationalError else error
    with monkeypatch.context() as patch:
        patch.setattr(replay, "_insert_seeded_parts", interrupt)
        with pytest.raises(expected, match="interrupted"):
            replay.fork_history(request)
    assert list(dest.parent.iterdir()) == [marker]
    assert marker.read_bytes() == b"preserve"
    assert source.read_bytes() == original
    result = replay.fork_history(request)
    assert load_transcript(dest, result.native_session_id).interactions[0].text() == "bound"


@pytest.mark.parametrize("suffix", ["", "-wal", "-shm"])
def test_fork_refuses_preexisting_sqlite_files(tmp_path, suffix):
    """包括孤立 WAL/SHM 在内的现有文件均不由本次分支接管。"""
    source = _database(tmp_path / "source.db")
    request = _request(tmp_path, {"OPENCODE_DB_PATH": str(source)})
    dest = opencode_db_path(replay.fork_env(request.target_cwd))
    dest.parent.mkdir(parents=True)
    previous = Path(f"{dest}{suffix}")
    previous.write_bytes(b"preserve")
    with pytest.raises(ValueError, match="separate, unused"):
        replay.fork_history(request)
    assert previous.read_bytes() == b"preserve"


def test_zero_reading_only_skipped_in_context_monitor(tmp_path):
    """倒序快查跳过零占用，原生历史仍保留明确的零值。"""
    path = _database(tmp_path / "history.db")
    assert read_context("s", None, {"OPENCODE_DB_PATH": str(path)}) == 1200
    assert load_transcript(path, "s").interactions[-1].usage.context_tokens == 0


def test_audit_skips_empty_reasoning_before_wrapping(tmp_path):
    """空思考不生成仅有标签的审计消息。"""
    path = _database(tmp_path / "history.db")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""INSERT INTO part VALUES ('q','msg2','s',2,2,
            '{"type":"reasoning","text":""}')""")
    events = read_audit_source(path, "s", tmp_path).events
    text = [
        e.data["content"][0]["text"] for e in events if e.event_type == EventType.ASSISTANT_MESSAGE
    ]
    assert text == ["bound"]


@pytest.mark.parametrize("key", ["OPENCODE_DB_PATH", "OPENCODE_DB"])
def test_process_database_override_expands_home(tmp_path, monkeypatch, key):
    """进程环境和会话显式指定同一文件时展开规则一致。"""
    path = _database(tmp_path / "history.db")
    monkeypatch.setenv(key, "~/history.db")
    assert find_opencode_db() == find_opencode_db({key: "~/history.db"}) == path


def test_unrelated_environment_keeps_local_cli_discovery(tmp_path, monkeypatch):
    """代理设置不屏蔽本机 CLI 探测，明确绑定的缺库不能回落。"""
    path = _database(tmp_path / "custom.db")
    monkeypatch.setattr(cli, "_resolve_opencode_db_path", lambda: path)
    reader = TranscriptReader("opencode", cwd=str(tmp_path), env={"HTTPS_PROXY": "proxy"})
    assert reader.locate("s").path == path
    assert reader.display_metadata("s").title == "bound"
    assert [m.native_id for m in reader.list_sessions()] == ["s"]
    for key in ("OPENCODE_DB_PATH", "OPENCODE_DB", "XDG_DATA_HOME", "HOME"):
        reader = TranscriptReader(
            "opencode", cwd=str(tmp_path), env={key: str(tmp_path / "missing")}
        )
        with pytest.raises(ValueError, match="not found"):
            reader.locate("s")
        assert reader.display_metadata("s") is None
