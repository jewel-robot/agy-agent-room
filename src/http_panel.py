"""Optional loopback-only HTTP fallback server for viewing Agent Room in a browser."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import secrets
import threading
from typing import Any, Callable, Dict, Optional
from urllib.parse import parse_qs, urlparse


class HttpPanelServer:
    """Lazy loopback HTTP server serving the same single-file panel.html."""

    def __init__(
        self,
        *,
        html_loader: Callable[[], bytes],
        snapshot_provider: Callable[[Optional[str], str, int, Optional[int]], Dict[str, Any]],
        cancel_handler: Callable[[Optional[str], str], Dict[str, Any]],
        clear_handler: Callable[[Optional[str], str], Dict[str, Any]],
        create_room_handler: Optional[Callable[..., Dict[str, Any]]] = None,
    ) -> None:
        self.html_loader = html_loader
        self.snapshot_provider = snapshot_provider
        self.cancel_handler = cancel_handler
        self.clear_handler = clear_handler
        self.create_room_handler = create_room_handler
        self._tokens: Dict[str, str] = {}
        self._lock = threading.Lock()
        self._http: Optional[ThreadingHTTPServer] = None

    def open(self, *, conversation_id: str, room_id: Optional[str] = None) -> str:
        panel = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def _expected_host(self) -> str:
                return f"127.0.0.1:{self.server.server_port}"

            def _check_host(self) -> bool:
                if self.headers.get("Host") != self._expected_host():
                    self.send_error(403)
                    return False
                origin = self.headers.get("Origin")
                if origin and origin != f"http://{self._expected_host()}":
                    self.send_error(403)
                    return False
                return True

            def _check_auth(self) -> bool:
                auth = self.headers.get("Authorization", "")
                with panel._lock:
                    for conv, token in panel._tokens.items():
                        if secrets.compare_digest(auth.encode(), b"Bearer " + token.encode()):
                            self.conversation_id = conv
                            return True
                self.send_error(403)
                return False

            def _send_bytes(self, body: bytes, mime: str, *, is_html: bool = False) -> None:
                self.send_response(200)
                self.send_header("Content-Type", mime + "; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header("X-Frame-Options", "DENY")
                self.send_header("X-Content-Type-Options", "nosniff")
                if is_html:
                    self.send_header(
                        "Content-Security-Policy",
                        "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                        "connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'",
                    )
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                if not self._check_host():
                    return
                parsed = urlparse(self.path)
                if parsed.path == "/":
                    try:
                        body = panel.html_loader()
                    except OSError:
                        self.send_error(500)
                        return
                    self._send_bytes(body, "text/html", is_html=True)
                    return

                if parsed.path == "/events":
                    if not self._check_auth():
                        return
                    qs = parse_qs(parsed.query)
                    after_rev = 0
                    epoch: Optional[int] = None
                    room_param: Optional[str] = None
                    try:
                        if "after" in qs and qs["after"]:
                            after_rev = int(qs["after"][0])
                        if "epoch" in qs and qs["epoch"]:
                            epoch = int(qs["epoch"][0])
                    except ValueError:
                        after_rev = 0
                        epoch = None
                    if "room" in qs and qs["room"]:
                        room_param = qs["room"][0] or None
                    snap = panel.snapshot_provider(room_param, self.conversation_id, after_rev, epoch)
                    body = json.dumps(snap, ensure_ascii=False).encode("utf-8")
                    self._send_bytes(body, "application/json")
                    return

                self.send_error(404)

            def do_POST(self) -> None:
                if not self._check_host() or not self._check_auth():
                    return
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)
                room_param = qs["room"][0] if ("room" in qs and qs["room"]) else None
                if parsed.path == "/cancel":
                    payload = panel.cancel_handler(room_param, self.conversation_id)
                    self._send_bytes(json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json")
                    return
                if parsed.path == "/clear":
                    payload = panel.clear_handler(room_param, self.conversation_id)
                    self._send_bytes(json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json")
                    return
                if parsed.path == "/rooms" and panel.create_room_handler is not None:
                    title_param = qs["title"][0] if ("title" in qs and qs["title"]) else None
                    raw_share = qs["share_context"][0].strip().lower() if ("share_context" in qs and qs["share_context"]) else ""
                    share_ctx = raw_share in ("1", "true", "yes", "on")
                    payload = panel.create_room_handler(title_param, self.conversation_id, share_context=share_ctx)
                    self._send_bytes(json.dumps(payload, ensure_ascii=False).encode("utf-8"), "application/json")
                    return
                self.send_error(404)

        with self._lock:
            if self._http is None:
                self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
                self._http.daemon_threads = True
                threading.Thread(target=self._http.serve_forever, daemon=True, name="agent-room-http").start()
            if conversation_id not in self._tokens:
                self._tokens[conversation_id] = secrets.token_urlsafe(32)
            token = self._tokens[conversation_id]
            query = f"?room={room_id}&scope=session" if room_id else "?scope=session"
            return f"http://127.0.0.1:{self._http.server_port}/{query}#{token}"

    def close(self) -> None:
        with self._lock:
            http = self._http
            self._http = None
            self._tokens.clear()
        if http is not None:
            try:
                http.shutdown()
                http.server_close()
            except OSError:
                pass
