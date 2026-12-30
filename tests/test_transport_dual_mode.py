# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
from __future__ import annotations

import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from proofmesh_orchestrator.config import EndpointBinding, SshHopConfig
from proofmesh_orchestrator.transport import (
    ColocatedUdsServer,
    HttpEndpointClient,
    PmHostClient,
    SshTunnelSession,
    UdsRpcClient,
    UncertainWriteError,
)
from proofmesh_orchestrator.transport import uds_server


class TransportDualModeTests(unittest.TestCase):
    def test_http_client_gzip_csrf_etag_429_and_no_blind_post_retry(self) -> None:
        state = {"task_gets": 0, "update_batches": [], "seen_cookie": False, "seen_origin": False}

        class MockHostHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args) -> None:
                return

            def do_GET(self) -> None:
                if "cookie" in {k.lower() for k in self.headers.keys()}:
                    state["seen_cookie"] = True
                if "origin" in {k.lower() for k in self.headers.keys()}:
                    state["seen_origin"] = True
                if self.path == "/api/tasks/t1":
                    state["task_gets"] += 1
                    if state["task_gets"] == 1:
                        body = json.dumps({"error": "query rate limit exceeded", "retry_after_seconds": 0}).encode()
                        self.send_response(429)
                        self.send_header("Retry-After", "0")
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    if self.headers.get("If-None-Match") == 'W/"v1"':
                        self.send_response(304)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    raw = gzip.compress(json.dumps({"task_id": "t1", "status": "ACTIVE"}).encode())
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("ETag", 'W/"v1"')
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode())
                if self.path == "/drop":
                    self.close_connection = True
                    try:
                        import socket as _sock
                        self.connection.shutdown(_sock.SHUT_RDWR)
                    except OSError:
                        pass
                    return
                if self.path == "/mcp":
                    args = payload["params"]["arguments"]
                    state["update_batches"].append(len(args["node_ids"]))
                    reply_obj = {
                        "jsonrpc": "2.0",
                        "id": payload["id"],
                        "result": {"content": [{"text": json.dumps({"updated": len(args["node_ids"])})}]},
                    }
                    raw = gzip.compress(json.dumps(reply_obj).encode())
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

        server = ThreadingHTTPServer(("127.0.0.1", 0), MockHostHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        client = HttpEndpointClient(
            f"http://127.0.0.1:{server.server_port}",
            bearer_token="pmt_secret_test_token_1234567890",
            sleep_fn=lambda _: None,
        )
        try:
            # 1st call hits 429 -> backs off -> gets 200 gzipped + caches ETag
            resp1 = client.request(
                "GET",
                "/api/tasks/t1",
                headers={"Cookie": "bad=1", "Origin": "https://evil.example"},
            )
            self.assertEqual(resp1.status, 200)
            self.assertEqual(resp1.json()["task_id"], "t1")
            self.assertFalse(state["seen_cookie"])
            self.assertFalse(state["seen_origin"])

            # 2nd call sends If-None-Match -> server replies 304 -> client replays cached body
            pm = PmHostClient(client)
            cached = pm.get_task_etag_cached("t1")
            self.assertEqual(cached["status"], "ACTIVE")

            # Batch pause splits 120 node IDs into [50, 50, 20]
            nodes = [f"n_{i}" for i in range(120)]
            pm.pause_and_release_nodes_batched(nodes, reason="upstream interface changed")
            self.assertEqual(state["update_batches"], [50, 50, 20])

            # Dropped POST raises UncertainWriteError with redacted secrets (never silently replayed)
            with self.assertRaises(UncertainWriteError):
                client.request("POST", "/drop", json_body={"x": 1})
        finally:
            client.close()
            server.shutdown()
            server.server_close()

    def test_unsupported_uds_fails_at_use_before_touching_files(self) -> None:
        with patch.object(uds_server, "UDS_AVAILABLE", False), tempfile.TemporaryDirectory() as td:
            path = Path(td) / "unused" / "orch.sock"
            server = ColocatedUdsServer(path, {})
            with self.assertRaisesRegex(NotImplementedError, "Unix domain sockets"):
                server.start()
            server.close()
            with self.assertRaisesRegex(NotImplementedError, "Unix domain sockets"):
                UdsRpcClient(path).call("ping")
            self.assertFalse(path.parent.exists())

    @unittest.skipUnless(uds_server.UDS_AVAILABLE, "requires Unix domain sockets")
    def test_colocated_uds_closed_loop_and_secret_redaction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sock_path = Path(td) / "orch.sock"

            def fail_with_token(_: dict) -> dict:
                raise RuntimeError("failed authenticating Bearer pmt_supersecret123456789")

            uds = ColocatedUdsServer(
                sock_path,
                handlers={
                    "echo": lambda params: {"mirrored": params.get("msg")},
                    "boom": fail_with_token,
                },
            )
            uds.start()
            try:
                cli = UdsRpcClient(sock_path)
                self.assertEqual(cli.call("ping"), {"ok": True})
                self.assertEqual(cli.call("echo", {"msg": "hello"}), {"mirrored": "hello"})
                with self.assertRaises(RuntimeError) as ctx:
                    cli.call("boom")
                self.assertNotIn("pmt_supersecret", str(ctx.exception))
                self.assertIn("[REDACTED]", str(ctx.exception))
            finally:
                uds.close()

    def test_ssh_tunnel_command_uses_empty_config_not_dev_null(self) -> None:
        hop = SshHopConfig(host="example.internal", port=11478, user="root", identity_file="/tmp/id_test")
        session = SshTunnelSession(
            hop,
            {"pm_host": EndpointBinding("pm_host", "127.0.0.1", 8788)},
        )
        with tempfile.TemporaryDirectory() as td:
            empty_cfg = Path(td) / "empty_cfg"
            kh = Path(td) / "kh"
            empty_cfg.write_text("")
            kh.write_text("")
            cmd = session.build_ssh_command(empty_cfg=empty_cfg, known_hosts=kh)
            self.assertNotIn("/dev/null", cmd)
            self.assertIn(str(empty_cfg), cmd)
            self.assertIn("pm_host", session.local_urls)
            self.assertTrue(session.local_urls["pm_host"].startswith("http://127.0.0.1:"))


if __name__ == "__main__":
    unittest.main()
