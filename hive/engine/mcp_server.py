"""MCP-over-HTTP tool surface for the reviewer model (stdlib only, localhost only).

Speaks the MCP JSON-RPC 2.0 methods a client needs (``initialize``,
``notifications/initialized``, ``tools/list``, ``tools/call``, ``ping``) over plain
HTTP POST on ``127.0.0.1``. The model sees three tools and nothing else:

* ``get_review_context``  -- repo, base/head, diff stats, chunk count (read-only)
* ``get_diff_chunk``      -- one chunk of the pinned diff by index (read-only)
* ``submit_verdict``      -- ``verdict`` + ``summary`` + ``findings[]``; validated against
                              the verdict schema and the diff index before it is accepted

A per-run bearer token (``Authorization: Bearer <token>``) is required, so only the
reviewer process the engine launched can submit. The first accepted verdict wins;
later submissions are refused with ``already_submitted``.
"""

from __future__ import annotations

import json
import secrets
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from hive.engine import ENGINE_VERSION
from hive.engine import verdict as verdict_mod
from hive.engine.gitfacts import DiffIndex

PROTOCOL_VERSION = "2025-06-18"
CHUNK_LINES = 400
MAX_BODY_BYTES = 2 * 1024 * 1024


def chunk_diff(diff_text: str, lines_per_chunk: int = CHUNK_LINES) -> list[str]:
    """Split a diff on file boundaries, then on hunk count, never inside a hunk."""
    files: list[str] = []
    current: list[str] = []
    for line in diff_text.splitlines(keepends=True):
        if line.startswith("diff --git ") and current:
            files.append("".join(current))
            current = []
        current.append(line)
    if current:
        files.append("".join(current))
    chunks: list[str] = []
    buf: list[str] = []
    size = 0
    for block in files:
        n = block.count("\n")
        if buf and size + n > lines_per_chunk:
            chunks.append("".join(buf))
            buf, size = [], 0
        buf.append(block)
        size += n
    if buf:
        chunks.append("".join(buf))
    return chunks or [""]


TOOLS = [
    {
        "name": "get_review_context",
        "description": "Repository, base and head commits, diff statistics and the number of diff chunks under review.",
        "inputSchema": {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
    },
    {
        "name": "get_diff_chunk",
        "description": "One chunk of the unified diff under review, by zero-based index.",
        "inputSchema": {
            "type": "object",
            "properties": {"index": {"type": "integer", "minimum": 0}},
            "required": ["index"],
            "additionalProperties": False,
        },
    },
    {
        "name": "submit_verdict",
        "description": (
            "Submit the review verdict. Every finding must cite a file the diff touches and, when it names a line, "
            "a line the diff shows. A finding that cites code outside the diff is rejected."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "verdict": {"type": "string", "enum": ["approve", "request_changes"]},
                "summary": {"type": "string", "maxLength": verdict_mod.MAX_SUMMARY},
                "findings": {
                    "type": "array",
                    "maxItems": verdict_mod.MAX_FINDINGS,
                    "items": {
                        "type": "object",
                        "properties": {
                            "severity": {
                                "type": "string",
                                "enum": list(verdict_mod.SEVERITIES),
                            },
                            "file": {"type": "string"},
                            "line": {"type": "integer", "minimum": 1},
                            "body": {
                                "type": "string",
                                "maxLength": verdict_mod.MAX_BODY,
                            },
                        },
                        "required": ["severity", "body"],
                        "additionalProperties": False,
                    },
                },
            },
            "required": ["verdict", "findings"],
            "additionalProperties": False,
        },
    },
]


class ReviewSession:
    """What one review exposes to the model, and the one verdict it may hand back."""

    def __init__(
        self,
        *,
        context: dict,
        diff_text: str,
        index: DiffIndex,
        model: str,
        token: str | None = None,
    ):
        self.context = dict(context)
        self.chunks = chunk_diff(diff_text)
        self.index = index
        self.model = model
        self.token = token or secrets.token_urlsafe(32)
        self.submitted = threading.Event()
        self.verdict: dict | None = None
        self.location: dict | None = None
        self.rejections: list[dict] = []
        self._lock = threading.Lock()

    def tool_result(self, name: str, args: dict) -> tuple[dict, bool]:
        """``(structured result, is_error)`` for one tool call."""
        if name == "get_review_context":
            return dict(self.context, chunk_count=len(self.chunks)), False
        if name == "get_diff_chunk":
            idx = args.get("index")
            if (
                not isinstance(idx, int)
                or isinstance(idx, bool)
                or idx < 0
                or idx >= len(self.chunks)
            ):
                return {"error": f"index must be 0..{len(self.chunks) - 1}"}, True
            return {
                "index": idx,
                "chunk_count": len(self.chunks),
                "diff": self.chunks[idx],
            }, False
        if name == "submit_verdict":
            return self.submit(args)
        return {"error": f"unknown tool {name}"}, True

    def submit(self, args: dict) -> tuple[dict, bool]:
        with self._lock:
            if self.submitted.is_set():
                return {"error": "already_submitted"}, True
            payload = dict(args or {})
            payload.setdefault("model", self.model)
            try:
                normalized = verdict_mod.normalize(payload, route=self.model)
            except verdict_mod.VerdictError as exc:
                self.rejections.append({"reason": "schema", "error": str(exc)})
                return {"error": f"invalid verdict: {exc}"}, True
            location = verdict_mod.locate(normalized["findings"], self.index)
            if location["unlocated"]:
                self.rejections.append(
                    {"reason": "unlocated", "count": location["unlocated_count"]}
                )
                return {
                    "error": "findings cite code outside the diff; remove or relocate them",
                    "unlocated": [
                        {
                            "file": f.get("file"),
                            "line": f.get("line"),
                            "severity": f.get("severity"),
                        }
                        for f in location["unlocated"][:10]
                    ],
                }, True
            self.verdict = normalized
            self.location = location
            self.submitted.set()
            return {
                "accepted": True,
                "verdict": normalized["verdict"],
                "findings": len(normalized["findings"]),
            }, False

    def wait(self, timeout: float | None) -> bool:
        return self.submitted.wait(timeout)


def _rpc_error(req_id, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def handle_rpc(session: ReviewSession, request: dict) -> dict | None:
    """One JSON-RPC request -> response dict (None for a notification)."""
    req_id = request.get("id")
    method = str(request.get("method") or "")
    params = request.get("params") if isinstance(request.get("params"), dict) else {}
    if method.startswith("notifications/"):
        return None
    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "hive-review-engine", "version": ENGINE_VERSION},
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        name = str(params.get("name") or "")
        args = (
            params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        )
        if name not in {t["name"] for t in TOOLS}:
            return _rpc_error(req_id, -32602, f"unknown tool {name!r}")
        result, is_error = session.tool_result(name, args)
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [
                    {"type": "text", "text": json.dumps(result, ensure_ascii=False)}
                ],
                "structuredContent": result,
                "isError": is_error,
            },
        }
    return _rpc_error(req_id, -32601, f"method {method!r} not found")


class _Handler(BaseHTTPRequestHandler):
    server_version = "hive-review-engine"
    sys_version = ""

    def log_message(
        self, *_args
    ) -> None:  # quiet: nothing about the request goes to stderr
        return

    def _send(self, status: int, body: dict | None) -> None:
        data = json.dumps(body).encode("utf-8") if body is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _authorized(self) -> bool:
        auth = self.headers.get("Authorization") or ""
        return auth.startswith("Bearer ") and secrets.compare_digest(
            auth[7:].strip(), self.server.session.token
        )

    def do_GET(self) -> None:
        if self.path.rstrip("/") == "/health":
            self._send(
                200, {"ok": True, "submitted": self.server.session.submitted.is_set()}
            )
            return
        self._send(405, {"error": "POST only"})

    def do_POST(self) -> None:
        if not self._authorized():
            self._send(401, {"error": "unauthorized"})
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = -1
        if length <= 0 or length > MAX_BODY_BYTES:
            self._send(400, {"error": "bad content length"})
            return
        try:
            request = json.loads(self.rfile.read(length).decode("utf-8"))
        except ValueError:
            self._send(400, _rpc_error(None, -32700, "parse error"))
            return
        if isinstance(request, list):
            responses = [
                r
                for r in (
                    handle_rpc(self.server.session, q)
                    for q in request
                    if isinstance(q, dict)
                )
                if r
            ]
            self._send(200, responses) if responses else self._send(202, None)
            return
        if not isinstance(request, dict):
            self._send(400, _rpc_error(None, -32600, "invalid request"))
            return
        response = handle_rpc(self.server.session, request)
        if response is None:
            self._send(202, None)
            return
        self._send(200, response)


class EngineServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, session: ReviewSession, port: int = 0):
        super().__init__(("127.0.0.1", port), _Handler)
        self.session = session


def serve(
    session: ReviewSession, port: int = 0
) -> tuple[EngineServer, threading.Thread, str]:
    """Start the server on localhost; returns ``(server, thread, url)``. Stop with ``server.shutdown()``."""
    server = EngineServer(session, port)
    thread = threading.Thread(
        target=server.serve_forever, name="hive-review-engine-mcp", daemon=True
    )
    thread.start()
    return server, thread, f"http://127.0.0.1:{server.server_address[1]}/mcp"
