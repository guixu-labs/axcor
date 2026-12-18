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

"""Claude CLI checkpoint replay must preserve only the pre-checkpoint dialogue."""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest

from workflow_controller.driver.claude import replay
from workflow_controller.driver.claude.replay import fork_history
from workflow_controller.driver.claude.sources import claude_project_key
from workflow_controller.driver.transcript.replay import ForkRequest, detect_replay_runtime


def _dialogue_row(kind: str, cwd: Path, when: datetime, message) -> dict:
    """origin transcript 单行（user / assistant 对话记录）。"""
    return {
        "type": kind,
        "sessionId": "origin-uuid",
        "cwd": str(cwd),
        "timestamp": when.isoformat(),
        "message": {"content": message},
    }


def _write_origin_transcript(
    config: Path, cwd: Path, now: datetime, user_age_s: int, agent_age_s: int
) -> None:
    """写 origin transcript：user 请求 → Agent 派发 → 检查点后的未来结果。"""
    transcript = config / "projects" / claude_project_key(str(cwd)) / "origin-uuid.jsonl"
    transcript.parent.mkdir(parents=True)
    rows = [
        _dialogue_row("user", cwd, now - timedelta(seconds=user_age_s), "build app"),
        _dialogue_row(
            "assistant",
            cwd,
            now - timedelta(seconds=agent_age_s),
            [
                {
                    "type": "tool_use",
                    "name": "Agent",
                    "input": {"subagent_type": "developer"},
                }
            ],
        ),
        _dialogue_row("user", cwd, now, "future result"),
    ]
    transcript.write_text("".join(json.dumps(row) + "\n" for row in rows))
    (config / "settings.json").write_text('{"theme":"dark"}')


def _source(tmp_path: Path, *, user_age_s: int = 4, agent_age_s: int = 1) -> tuple[Path, Path, str]:
    """标准 origin 环境：claude-home transcript + project cwd + 检查点时刻。"""
    config = tmp_path / "claude-home"
    cwd = tmp_path / "project"
    cwd.mkdir()
    now = datetime.now(tz=UTC).astimezone()
    _write_origin_transcript(config, cwd, now, user_age_s, agent_age_s)
    checkpoint_at = (now + timedelta(milliseconds=100)).replace(tzinfo=None).isoformat()
    return config, cwd, checkpoint_at


def _origin_transcript_path(config: Path, cwd: Path) -> Path:
    """origin transcript 文件路径（读取 / 改写用）。"""
    return config / "projects" / claude_project_key(str(cwd)) / "origin-uuid.jsonl"


def _seed_fork_call(
    tmp_path: Path,
    config: Path,
    cwd: Path,
    checkpoint_at: str,
    agent_type: str,
    final_checkpoint: bool,
) -> Path:
    """通过驱动创建分支，按返回的原生 ID 和独立配置路径查找目标日志。"""
    fork_cwd = tmp_path / "fork"
    fork_cwd.mkdir(exist_ok=True)
    result = fork_history(
        ForkRequest(
            source_session_id="origin-uuid",
            source_cwd=str(cwd),
            source_env={"CLAUDE_CONFIG_DIR": str(config)},
            target_cwd=fork_cwd,
            fork_id="0123456789ab",
            title="checkpoint replay",
            checkpoint_at=checkpoint_at,
            agent_id="" if final_checkpoint else "subtask",
            agent_type=agent_type,
            final_checkpoint=final_checkpoint,
            main_part_id=None,
            snapshot_timeout_seconds=30.0,
        )
    )
    assert UUID(result.native_session_id).version == 4
    fork_config = Path(result.env["CLAUDE_CONFIG_DIR"])
    assert fork_config == fork_cwd / ".workflow-controller" / "claude"
    return (
        fork_config
        / "projects"
        / claude_project_key(str(fork_cwd))
        / f"{result.native_session_id}.jsonl"
    )


def _fork_before_agent(tmp_path, config, cwd, checkpoint_at, agent_type):
    """final_checkpoint=False：重放到 Agent 派发前（只保留前置对话）。"""
    return _seed_fork_call(tmp_path, config, cwd, checkpoint_at, agent_type, False)


def _fork_with_history(tmp_path, config, cwd, checkpoint_at, agent_type="main"):
    """final_checkpoint=True：终态检查点，保留全部历史。"""
    return _seed_fork_call(tmp_path, config, cwd, checkpoint_at, agent_type, True)


def _checkpoint_slightly_ahead() -> str:
    """比当前时刻晚 1 秒的检查点时刻（origin transcript 全部行都在其之前）。"""
    return (
        (datetime.now(tz=UTC).astimezone() + timedelta(seconds=1)).replace(tzinfo=None).isoformat()
    )


def test_project_key_matches_claude_cli_for_underscores(tmp_path):
    cwd = tmp_path / "segment_with_underscore" / "cwd"
    assert "_" not in claude_project_key(str(cwd))
    assert claude_project_key(str(cwd)).endswith("segment-with-underscore-cwd")


def test_detect_replay_runtime_prefers_source_evidence(tmp_path):
    config, cwd, _ = _source(tmp_path)
    base = dict(
        cwd=str(cwd),
        configured_runtime=None,
        default_runtime="claude_sdk",
        source_env={"CLAUDE_CONFIG_DIR": str(config)},
    )
    assert detect_replay_runtime(native_session_id="origin-uuid", **base) == "claude_cli"
    assert detect_replay_runtime(native_session_id="ses_abc", **base) == "opencode"
    assert (
        detect_replay_runtime(
            native_session_id="ses_abc",
            **{**base, "configured_runtime": "claude_cli"},
        )
        == "claude_cli"
    )


def test_detect_replay_runtime_falls_back_to_default_when_no_transcript(tmp_path):
    cwd = tmp_path / "project"
    cwd.mkdir()
    config = tmp_path / "claude-home"
    config.mkdir()
    base = dict(
        cwd=str(cwd), configured_runtime=None, source_env={"CLAUDE_CONFIG_DIR": str(config)}
    )
    assert (
        detect_replay_runtime(
            native_session_id="origin-uuid",
            **{**base, "default_runtime": "claude_sdk"},
        )
        == "claude_sdk"
    )
    assert (
        detect_replay_runtime(
            native_session_id="origin-uuid",
            **{**base, "default_runtime": "claude_cli"},
        )
        == "claude_cli"
    )


def test_seed_subagent_checkpoint_excludes_agent_call_and_future(tmp_path):
    config, cwd, checkpoint_at = _source(tmp_path)
    target = _fork_before_agent(tmp_path, config, cwd, checkpoint_at, "developer")
    rows = [json.loads(line) for line in target.read_text().splitlines()]
    assert len(rows) == 1
    assert rows[0]["sessionId"] == target.stem
    assert rows[0]["cwd"] == str(tmp_path / "fork")
    assert (target.parents[2] / "settings.json").read_text() == '{"theme":"dark"}'
    assert len(_origin_transcript_path(config, cwd).read_text().splitlines()) == 3


def test_seed_final_checkpoint_keeps_history(tmp_path):
    config, cwd, checkpoint_at = _source(tmp_path)
    target = _fork_with_history(tmp_path, config, cwd, checkpoint_at, "main")
    assert len(target.read_text().splitlines()) == 3


@pytest.mark.parametrize("stage", ["copy", "write", "cancel"])
def test_failed_seed_cleans_only_private_files_and_can_retry(tmp_path, monkeypatch, stage):
    """失败和取消均清除本次复制的凭据，重试可使用同一工作区。"""
    config, cwd, checkpoint = _source(tmp_path)
    credentials = config / ".credentials.json"
    credentials.write_text("synthetic")
    source = _origin_transcript_path(config, cwd)
    original = source.read_bytes()
    parent = tmp_path / "fork" / ".workflow-controller"
    parent.mkdir(parents=True)
    sibling = parent / "keep"
    sibling.write_text("unrelated")

    def fail_after_copy(src, dst):
        """复制凭据后模拟磁盘故障。"""
        dst.write_bytes(src.read_bytes())
        if src == credentials:
            raise OSError("copy failed")

    def fail_during_write(*args):
        """模拟日志已打开后失败或取消。"""
        if stage == "cancel":
            raise asyncio.CancelledError
        raise OSError("write failed")

    with monkeypatch.context() as patch:
        if stage == "copy":
            patch.setattr(replay.shutil, "copy2", fail_after_copy)
        else:
            patch.setattr(replay, "rewrite_paths", fail_during_write)
        with pytest.raises(asyncio.CancelledError if stage == "cancel" else ValueError):
            _fork_with_history(tmp_path, config, cwd, checkpoint)
    assert list(parent.iterdir()) == [sibling]
    assert sibling.read_text() == "unrelated"
    assert credentials.read_text() == "synthetic"
    assert source.read_bytes() == original
    target = _fork_with_history(tmp_path, config, cwd, checkpoint)
    assert target.is_file()
    assert (target.parents[2] / credentials.name).read_text() == "synthetic"


def test_seed_rejects_existing_config_without_overwriting_or_deleting_it(tmp_path):
    """目标已有登录配置时拒绝回放并保留原内容。"""
    config, cwd, checkpoint = _source(tmp_path)
    existing = tmp_path / "fork" / ".workflow-controller" / "claude"
    existing.mkdir(parents=True)
    credentials = existing / ".credentials.json"
    credentials.write_text("existing")
    with pytest.raises(ValueError, match="already exists"):
        _fork_with_history(tmp_path, config, cwd, checkpoint)
    assert list(existing.iterdir()) == [credentials]
    assert credentials.read_text() == "existing"


def test_seed_rejects_missing_agent_call(tmp_path):
    config, cwd, checkpoint_at = _source(tmp_path)
    with pytest.raises(ValueError, match="Agent call for 'tester' was not found"):
        _fork_before_agent(tmp_path, config, cwd, checkpoint_at, "tester")
    assert not (tmp_path / "fork" / ".workflow-controller").exists()


def test_seed_matches_agent_call_delayed_by_snapshot(tmp_path):
    # 检查点 created_at 在 snapshot 完成后才写入，可能晚于 Agent 调用远超 5s；
    # 匹配窗口须容纳快照耗时，否则大工作树上的检查点不可重放。
    config, cwd, checkpoint_at = _source(tmp_path, user_age_s=50, agent_age_s=40)
    target = _fork_before_agent(tmp_path, config, cwd, checkpoint_at, "developer")
    assert len(target.read_text().splitlines()) == 1


def test_seed_accepts_task_tool_name_and_mode_key(tmp_path):
    # 历史 CLI 版本用 `Task` 工具名 + `mode` 键派发，
    # 严格匹配 `Agent`+`subagent_type` 会让这类检查点重放全部失败。
    config, cwd, checkpoint_at = _source(tmp_path)
    transcript = _origin_transcript_path(config, cwd)
    rows = [json.loads(line) for line in transcript.read_text().splitlines()]
    rows[1]["message"]["content"] = [
        {"type": "tool_use", "name": "Task", "input": {"mode": "developer"}},
    ]
    transcript.write_text("".join(json.dumps(row) + "\n" for row in rows))
    target = _fork_before_agent(tmp_path, config, cwd, checkpoint_at, "developer")
    assert len(target.read_text().splitlines()) == 1


def test_seed_skips_trailing_partial_line(tmp_path):
    # CLI 崩溃留下的半行尾部记录不得让整条 transcript 不可重放。
    config, cwd, _checkpoint_at = _source(tmp_path)
    transcript = _origin_transcript_path(config, cwd)
    with transcript.open("a") as f:
        f.write('{"type": "user", "sessionId": "origin-uuid", "cwd": "trunc')
    target = _fork_with_history(tmp_path, config, cwd, _checkpoint_slightly_ahead(), "main")
    assert len(target.read_text().splitlines()) == 3


def test_seed_skips_interior_blank_lines(tmp_path):
    # 某些工具会写空行分隔；空行不应被当成损坏行而静默截断重放历史。
    config, cwd, _checkpoint_at = _source(tmp_path)
    transcript = _origin_transcript_path(config, cwd)
    rows = [json.loads(line) for line in transcript.read_text().splitlines()]
    transcript.write_text(
        "".join(json.dumps(row) + "\n" for row in rows[:1])
        + "\n"
        + "".join(json.dumps(row) + "\n" for row in rows[1:]),
    )
    target = _fork_with_history(tmp_path, config, cwd, _checkpoint_slightly_ahead(), "main")
    out_rows = [line for line in target.read_text().split("\n") if line.strip()]
    assert len(out_rows) == 3


def test_seed_preserves_line_separator_chars_in_json_string(tmp_path):
    # U+2028 / U+2029 在 JSON 字符串值内可不转义出现（Node 的 JSON.stringify 不转义），
    # str.splitlines() 会把它们当行界切分，静默截断 transcript；按 "\n" 切分则不受影响。
    config, cwd, _checkpoint_at = _source(tmp_path)
    transcript = _origin_transcript_path(config, cwd)
    rows = [json.loads(line) for line in transcript.read_text().splitlines()]
    rows[2]["message"]["content"] = "past\u2028result\u2029end"
    transcript.write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
    )
    target = _fork_with_history(tmp_path, config, cwd, _checkpoint_slightly_ahead(), "main")
    out_rows = [json.loads(line) for line in target.read_text().split("\n") if line.strip()]
    assert len(out_rows) == 3
    assert out_rows[2]["message"]["content"] == "past\u2028result\u2029end"
