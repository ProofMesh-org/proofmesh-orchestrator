# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
"""Unix Domain Socket JSON-RPC 2.0 server & client for colocated same-server closed loop."""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import socketserver
import threading
from typing import Any, Callable

from ..config import redact_secrets

MAX_LINE_BYTES = 4 * 1024 * 1024  # Matches pm-router /mcp 4 MiB ceiling
UDS_AVAILABLE = hasattr(socket, "AF_UNIX") and hasattr(socketserver, "UnixStreamServer")


def _require_uds() -> None:
    if not UDS_AVAILABLE:
        raise NotImplementedError("Unix domain sockets are unavailable in this Python build")


class ColocatedUdsServer:
    """Line-delimited JSON-RPC 2.0 server over `AF_UNIX` for zero-TCP internal IPC."""

    def __init__(
        self,
        socket_path: str | Path,
        handlers: dict[str, Callable[[dict[str, Any]], Any]],
        *,
        mode: int = 0o600,
    ) -> None:
        self.socket_path = Path(socket_path)
        self.handlers = dict(handlers)
        self.mode = mode
        self._server: socketserver.BaseServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._server is not None:
            return
        _require_uds()

        # UnixStreamServer is absent on some builds, including Windows Python.
        class _UnixStreamServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
            daemon_threads = True

        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        if self.socket_path.exists():
            if not self.socket_path.is_socket():
                raise RuntimeError(f"refusing to unlink non-socket path: {self.socket_path}")
            self.socket_path.unlink()

        handlers = self.handlers

        class Handler(socketserver.StreamRequestHandler):
            def handle(self) -> None:
                while True:
                    line = self.rfile.readline(MAX_LINE_BYTES + 1)
                    if not line:
                        return
                    if len(line) > MAX_LINE_BYTES:
                        resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "frame_too_large"}}
                        self.wfile.write(json.dumps(resp).encode("utf-8") + b"\n")
                        self.wfile.flush()
                        return
                    resp = _dispatch_rpc(line, handlers)
                    if resp is not None:
                        self.wfile.write(json.dumps(resp, ensure_ascii=False).encode("utf-8") + b"\n")
                        self.wfile.flush()

        old_umask = os.umask(0o177)
        try:
            self._server = _UnixStreamServer(str(self.socket_path), Handler)
            os.chmod(self.socket_path, self.mode)
        finally:
            os.umask(old_umask)

        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
        if UDS_AVAILABLE and self.socket_path.is_socket():
            self.socket_path.unlink(missing_ok=True)


def _dispatch_rpc(raw_line: bytes, handlers: dict[str, Callable[[dict[str, Any]], Any]]) -> dict[str, Any] | None:
    try:
        req = json.loads(raw_line.decode("utf-8"))
    except Exception:
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse_error"}}
    if not isinstance(req, dict):
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid_request"}}
    rpc_id = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}
    if not isinstance(method, str) or not isinstance(params, dict):
        return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32600, "message": "invalid_request"}}
    if method == "ping":
        return {"jsonrpc": "2.0", "id": rpc_id, "result": {"ok": True}}
    fn = handlers.get(method)
    if fn is None:
        return {"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"unknown_method:{method}"}}
    try:
        result = fn(params)
        return {"jsonrpc": "2.0", "id": rpc_id, "result": result}
    except Exception as exc:
        return {
            "jsonrpc": "2.0",
            "id": rpc_id,
            "error": {"code": -32000, "message": redact_secrets(str(exc))},
        }


class UdsRpcClient:
    """Synchronous JSON-RPC 2.0 client over Unix Domain Socket."""

    def __init__(self, socket_path: str | Path, *, timeout_secs: float = 10.0) -> None:
        self.socket_path = str(socket_path)
        self.timeout_secs = timeout_secs
        self._seq = 0

    def call(self, method: str, params: dict[str, Any] | None = None) -> Any:
        _require_uds()
        self._seq += 1
        frame = {
            "jsonrpc": "2.0",
            "id": self._seq,
            "method": method,
            "params": params or {},
        }
        raw = json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(self.timeout_secs)
            sock.connect(self.socket_path)
            sock.sendall(raw)
            buf = bytearray()
            while not buf.endswith(b"\n"):
                chunk = sock.recv(65536)
                if not chunk:
                    raise RuntimeError("unexpected EOF from UDS orchestrator socket")
                buf.extend(chunk)
                if len(buf) > MAX_LINE_BYTES:
                    raise RuntimeError("UDS response exceeded frame size limit")
        reply = json.loads(buf.decode("utf-8"))
        if "error" in reply:
            raise RuntimeError(f"UDS RPC error: {reply['error']}")
        return reply.get("result")
