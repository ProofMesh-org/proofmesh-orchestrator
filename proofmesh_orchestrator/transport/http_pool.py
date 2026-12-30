# @author 署名：406464 — 大肥鱼 @ DeepSeek Harness
"""Keep-Alive HTTP/1.1 client enforcing gzip, CSRF-safe headers, ETag caching, and 429 backoff."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import gzip
import http.client
import json
import random
import select
import socket
import threading
import time
from typing import Any
from urllib.parse import urlsplit


class UncertainWriteError(RuntimeError):
    """Raised when a non-idempotent POST drops mid-flight and must not be blindly replayed."""


class RateLimitExceededError(RuntimeError):
    """Raised when HTTP 429 persists past the configured retry budget."""


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self) -> Any:
        return json.loads(self.body.decode("utf-8"))


def _socket_stale(conn: http.client.HTTPConnection) -> bool:
    sock = getattr(conn, "sock", None)
    if sock is None:
        return True
    try:
        readable, _, errors = select.select([sock], [], [sock], 0)
    except (ValueError, OSError):
        return True
    return bool(readable or errors)


class HttpEndpointClient:
    """Thread-safe standard-library HTTP client tailored for `pm-host` and `pmev-server`.

    - Always sends `Accept-Encoding: gzip` and strips `Cookie` / `Origin` headers.
    - Caches `ETag` on `GET` endpoints so `304 Not Modified` consumes 0 bytes against `traffic.rs`.
    - Honors HTTP `429 Retry-After` (with bounded jitter) on retryable requests.
    - Never blindly replays an in-flight `POST` on `RemoteDisconnected` / `BrokenPipeError`.
    """

    def __init__(
        self,
        base_url: str,
        *,
        bearer_token: str | None = None,
        timeout_secs: float = 15.0,
        max_429_retries: int = 4,
        max_backoff_secs: float = 16.0,
        sleep_fn=time.sleep,
    ) -> None:
        try:
            parsed = urlsplit(base_url.rstrip("/"))
            if (parsed.scheme not in ("http", "https") or not parsed.hostname
                    or parsed.username is not None or parsed.query or parsed.fragment):
                raise ValueError
            self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        except ValueError:
            raise ValueError("invalid HTTP endpoint") from None
        self.scheme = parsed.scheme
        self.host = parsed.hostname
        self.base_path = parsed.path.rstrip("/")
        self._token = bearer_token
        self.timeout_secs = timeout_secs
        self.max_429_retries = max_429_retries
        self.max_backoff_secs = max_backoff_secs
        self._sleep = sleep_fn

        self._lock = threading.Lock()
        self._idle: deque[tuple[float, http.client.HTTPConnection]] = deque()
        self._etag_cache: dict[str, tuple[str, HttpResponse]] = {}

    def close(self) -> None:
        with self._lock:
            while self._idle:
                _, conn = self._idle.popleft()
                conn.close()

    def _acquire(self) -> tuple[http.client.HTTPConnection, bool]:
        now = time.monotonic()
        with self._lock:
            while self._idle and now - self._idle[0][0] > 20.0:
                self._idle.popleft()[1].close()
            while self._idle:
                _, conn = self._idle.pop()
                if not _socket_stale(conn):
                    return conn, True
                conn.close()
        cls = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
        return cls(self.host, self.port, timeout=self.timeout_secs), False

    def _release(self, conn: http.client.HTTPConnection) -> None:
        if _socket_stale(conn):
            conn.close()
            return
        with self._lock:
            if len(self._idle) >= 8:
                self._idle.popleft()[1].close()
            self._idle.append((time.monotonic(), conn))

    def request(
        self,
        method: str,
        path: str,
        *,
        json_body: Any | None = None,
        headers: dict[str, str] | None = None,
        retry_on_429: bool | None = None,
        use_etag: bool = True,
    ) -> HttpResponse:
        method_u = method.upper()
        full_path = f"{self.base_path}/{path.lstrip('/')}" if self.base_path else path
        if retry_on_429 is None:
            retry_on_429 = method_u in ("GET", "HEAD")

        req_headers: dict[str, str] = {
            "Accept-Encoding": "gzip",
            "Connection": "keep-alive",
        }
        if self._token:
            req_headers["Authorization"] = f"Bearer {self._token}"
        if headers:
            for k, v in headers.items():
                # Each client's authentication and cache belong to one member.
                if k.lower() == "authorization":
                    raise ValueError("set bearer_token on the HTTP client")
                if k.lower() not in ("cookie", "origin", "accept-encoding"):
                    req_headers[k] = v

        payload_bytes: bytes | None = None
        if json_body is not None:
            payload_bytes = json.dumps(json_body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")

        cached_entry = self._etag_cache.get(full_path) if (method_u == "GET" and use_etag) else None
        if cached_entry is not None:
            req_headers.setdefault("If-None-Match", cached_entry[0])

        attempt_429 = 0
        while True:
            resp = self._send_once(method_u, full_path, payload_bytes, req_headers)
            if resp.status == 304 and cached_entry is not None:
                return cached_entry[1]
            if resp.status == 200 and method_u == "GET" and use_etag:
                etag = resp.headers.get("etag")
                if etag:
                    self._etag_cache[full_path] = (etag, resp)
            if resp.status != 429:
                return resp

            if not retry_on_429 or attempt_429 >= self.max_429_retries:
                raise RateLimitExceededError(
                    f"HTTP 429 after {attempt_429} retries"
                )
            wait_secs = self._parse_retry_after(resp, attempt_429)
            attempt_429 += 1
            self._sleep(wait_secs)

    def _parse_retry_after(self, resp: HttpResponse, attempt: int) -> float:
        raw = resp.headers.get("retry-after", "").strip()
        base: float | None = None
        if raw.isdecimal() and len(raw) <= 9:
            base = float(int(raw))
        else:
            try:
                data = resp.json()
                if isinstance(data, dict) and isinstance(data.get("retry_after_seconds"), (int, float)):
                    base = float(data["retry_after_seconds"])
            except Exception:
                base = None
        if base is None:
            base = min(self.max_backoff_secs, 0.5 * (2**attempt))
        jitter = random.uniform(0.02, 0.25)
        return min(self.max_backoff_secs, max(0.05, base) + jitter)

    def _send_once(
        self,
        method: str,
        full_path: str,
        body: bytes | None,
        headers: dict[str, str],
    ) -> HttpResponse:
        conn, reused = self._acquire()
        while True:
            try:
                conn.request(method, full_path, body=body, headers=headers)
                raw_resp = conn.getresponse()
                raw_bytes = raw_resp.read()
                resp_headers = {k.lower(): v for k, v in raw_resp.getheaders()}
                will_close = raw_resp.will_close
                status = raw_resp.status

                if resp_headers.get("content-encoding", "").strip().lower() in ("gzip", "x-gzip"):
                    raw_bytes = gzip.decompress(raw_bytes)
                    resp_headers.pop("content-encoding", None)

                if will_close:
                    conn.close()
                else:
                    self._release(conn)
                return HttpResponse(status=status, headers=resp_headers, body=raw_bytes)
            except (
                http.client.RemoteDisconnected,
                http.client.IncompleteRead,
                BrokenPipeError,
                ConnectionResetError,
                TimeoutError,
                socket.timeout,
            ) as exc:
                conn.close()
                if reused and method in ("GET", "HEAD") and not isinstance(exc, (TimeoutError, socket.timeout)):
                    conn, reused = self._acquire()
                    reused = False
                    continue
                if method not in ("GET", "HEAD"):
                    raise UncertainWriteError(f"HTTP disconnect ({type(exc).__name__})") from None
                raise
            except Exception as exc:
                conn.close()
                # HTTP parsing errors can contain arbitrary body, URL or header data.
                error = RuntimeError if method in ("GET", "HEAD") else UncertainWriteError
                raise error(f"HTTP exchange failed ({type(exc).__name__})") from None
