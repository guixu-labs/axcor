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

"""Loopback mock servers for real CLI end-to-end tests."""

from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


def _build_responses_sse_stream() -> bytes:
    """Build one complete OpenAI Responses API event stream."""
    events: list[tuple[str, dict]] = [
        (
            "response.created",
            {
                "type": "response.created",
                "response": {
                    "id": "resp_mock",
                    "status": "in_progress",
                    "model": "gpt-test",
                },
            },
        ),
        (
            "response.output_item.added",
            {
                "type": "response.output_item.added",
                "output_index": 0,
                "item": {
                    "type": "message",
                    "role": "assistant",
                    "status": "in_progress",
                    "content": [],
                },
            },
        ),
        (
            "response.content_part.added",
            {
                "type": "response.content_part.added",
                "item_id": "msg_mock",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": ""},
            },
        ),
        (
            "response.output_text.delta",
            {
                "type": "response.output_text.delta",
                "output_index": 0,
                "content_index": 0,
                "item_id": "msg_mock",
                "delta": "OK",
            },
        ),
        (
            "response.content_part.done",
            {
                "type": "response.content_part.done",
                "item_id": "msg_mock",
                "output_index": 0,
                "content_index": 0,
                "part": {"type": "output_text", "text": "OK"},
            },
        ),
        (
            "response.output_item.done",
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": {
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": "OK"}],
                },
            },
        ),
        (
            "response.completed",
            {
                "type": "response.completed",
                "response": {
                    "id": "resp_mock",
                    "status": "completed",
                    "model": "gpt-test",
                    "usage": {
                        "input_tokens": 3,
                        "output_tokens": 2,
                        "total_tokens": 5,
                    },
                },
            },
        ),
    ]
    chunks: list[bytes] = []
    for event_type, data in events:
        chunks.append(f"event: {event_type}\n".encode())
        chunks.append(f"data: {json.dumps(data)}\n\n".encode())
    return b"".join(chunks)


@dataclass
class CapturedRequest:
    """One request received by the mock model API."""

    path: str
    headers: dict[str, str]
    body: dict[str, object]


@dataclass
class _ServerState:
    """Thread-safe storage for requests captured by the HTTP handler."""

    requests: list[CapturedRequest] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add(self, request: CapturedRequest) -> None:
        """Record a request under the server lock."""
        with self.lock:
            self.requests.append(request)

    def all(self) -> list[CapturedRequest]:
        """Return a snapshot of the captured requests."""
        with self.lock:
            return list(self.requests)


class _MockModelHandler(BaseHTTPRequestHandler):
    """Serve minimal Anthropic Messages and OpenAI chat completion responses."""

    protocol_version = "HTTP/1.0"
    server: _ModelServer

    def do_POST(self) -> None:
        """Capture the request and return one deterministic assistant response."""
        path = urlsplit(self.path).path
        if path not in ("/v1/responses", "/v1/messages", "/v1/chat/completions"):
            self._send_json(404, {"error": {"message": "unexpected path"}})
            return

        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length)
        try:
            body = json.loads(raw_body)
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_json(400, {"error": {"message": "invalid JSON body"}})
            return

        self.server.state.add(
            CapturedRequest(
                path=path,
                headers={key.lower(): value for key, value in self.headers.items()},
                body=body,
            )
        )
        if path == "/v1/responses":
            self._send_sse(200, _build_responses_sse_stream())
            return
        if path == "/v1/messages":
            payload = {
                "id": "msg_mock",
                "type": "message",
                "role": "assistant",
                "model": body.get("model", ""),
                "content": [{"type": "text", "text": "OK"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 3, "output_tokens": 2},
            }
        else:
            payload = {
                "id": "chatcmpl_mock",
                "object": "chat.completion",
                "model": body.get("model", ""),
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {"role": "assistant", "content": "OK"},
                    }
                ],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2},
            }
            if body.get("stream"):
                payload["object"] = "chat.completion.chunk"
                choice = payload["choices"][0]
                choice["delta"] = choice.pop("message")
                chunk = json.dumps(payload)
                self._send_sse(200, f"data: {chunk}\n\ndata: [DONE]\n\n".encode())
                return
        self._send_json(200, payload)

    def _send_json(self, status: int, payload: dict[str, object]) -> None:
        """Send one JSON HTTP response."""
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_sse(self, status: int, body: bytes) -> None:
        """Send one buffered Server-Sent Events response."""
        self.send_response(status)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: object) -> None:
        pass


class _ModelServer(ThreadingHTTPServer):
    """HTTP server with a typed capture store for handler access."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _MockModelHandler)
        self.state = _ServerState()


class MockModelAPI:
    """Context-managed loopback API serving the three mock model protocols."""

    def __init__(self) -> None:
        self._server = _ModelServer()
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_address[1]}/v1"

    @property
    def root_url(self) -> str:
        """Return the server URL without the API version prefix."""
        return f"http://127.0.0.1:{self._server.server_address[1]}"

    @property
    def requests(self) -> list[CapturedRequest]:
        """Return the requests captured so far."""
        return self._server.state.all()

    def __enter__(self) -> MockModelAPI:
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)
