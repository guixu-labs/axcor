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

"""Side Chat 的转录快照和只读独立查询。"""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import AppConfig
from workflow_controller.driver import btw

from . import test_claude_code_mock_api_e2e as claude
from . import test_codex_mock_api_e2e as codex
from ._mock_model_api import MockModelAPI


@pytest.fixture
def config(tmp_path):
    """提供两个运行时共用的最小来源配置。"""
    return dict(
        cwd=str(tmp_path),
        model="m",
        native_session_id="native",
        system_prompt="task",
        allowed_tools=["Bash"],
        codex_subscription_home=str(tmp_path),
    )


def test_claude_snapshot_follows_completed_branch(config, tmp_path):
    """排除分叉、未完成的问题和半行，禁用白名单以外的项目工具。"""
    path = tmp_path / "claude.jsonl"

    def reply(uid, text):
        """构造同一问题的两个分支。"""
        message = dict(content=text, stop_reason="end_turn")
        return dict(type="assistant", uuid=uid, parentUuid="q", message=message)

    rows = [
        dict(type="user", uuid="q", parentUuid=None, message=dict(content="original")),
        reply("old", "dropped"),
        reply("new", "answer"),
        dict(type="user", uuid="next", parentUuid="new", message=dict(content="pending")),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows) + "{")
    snapshot = btw.capture(dict(config, runtime="claude_cli"), path)
    assert [m["content"] for m in snapshot.history] == ["original", "answer"]
    assert not snapshot.access.tools


def test_codex_compaction_at_last_complete_turn(config, tmp_path):
    """只重放截止点内的替代历史，后一次压缩不得改变边界。"""
    path = tmp_path / "codex.jsonl"
    rows = [
        dict(type="response_item", payload=dict(type="message", content="dropped")),
        dict(
            type="compacted",
            payload=dict(replacement_history=[dict(type="message", content="kept")]),
        ),
        dict(type="response_item", payload=dict(type="message", content="latest")),
        dict(type="event_msg", payload=dict(type="task_complete", last_agent_message="latest")),
        dict(type="compacted", payload=dict(replacement_history=[])),
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    snapshot = btw.capture(dict(config, runtime="codex_cli"), path)
    assert [m["content"] for m in snapshot.history] == ["kept", "latest"]


@pytest.mark.e2e
@pytest.mark.parametrize(
    "runtime",
    [
        pytest.param("codex_cli", marks=codex.requires_real_codex),
        pytest.param("claude_cli", marks=[claude.requires_real_claude, pytest.mark.live_llm]),
    ],
)
async def test_btw_from_real_transcript(tmp_path, request, monkeypatch, runtime):
    """真实 CLI 写主转录，侧会话使用其上下文且只开放 Read。"""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)
    with MockModelAPI() as model:
        if runtime == "codex_cli":
            catalog = tmp_path / "models.json"
            codex._write_model_catalog(catalog)
            rotator = codex._auth_rotator_with_api_key(tmp_path, model.base_url, catalog)
            home = codex._original_home(request)
            session = codex._codex_worker_session(tmp_path, home)
            if home:
                monkeypatch.setenv("HOME", home)
        else:
            monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / ".claude"))
            rotator = claude._auth_rotator(tmp_path, model.root_url)
            session = claude._worker_session(tmp_path)
        session.set_auth_rotator(rotator)
        async for event in session.query("source-marker"):
            if event.event_type.value == "iteration_start":
                session.native_session_id = event.data["session_id"]
        session.config.allowed_tools = ["Read", "Bash"]
        orch = SimpleNamespace(
            pool={session.id: session},
            auth_rotator=rotator,
            config=AppConfig(project_dir=str(tmp_path)),
            affiliation=Mock(resolve=Mock(return_value=None)),
        )
        api = SessionAPI(orch)
        path = Path(api.locate_transcript_source(session.id)["filePath"])
        before = path.read_bytes()
        count = len(model.requests)
        source = btw.capture(api.btw_context(session.id), path)
        assert len(model.requests) == count
        result = await asyncio.wait_for(btw.answer(source, [], "side-marker"), 60)
        assert result == "OK"
        assert path.read_bytes() == before
        body = next(r.body for r in model.requests[count:] if "side-marker" in json.dumps(r.body))
        assert "source-marker" in json.dumps(body)
        tools = {tool["name"]: tool for tool in body["tools"]}
        if runtime == "codex_cli":
            assert {t["name"] for t in tools["mcp__project"]["tools"]} == {"Read"}
            assert tools.keys() <= {
                "mcp__project",
                "message_user",
                "list_mcp_resources",
                "read_mcp_resource",
                "list_mcp_resource_templates",
            }
        else:
            assert set(tools) == {"mcp__project__Read"}
