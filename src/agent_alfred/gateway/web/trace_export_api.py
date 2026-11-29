"""Trace export HTTP framing; the Host owns all files and task decisions."""

import hmac
import select
import time
from email.message import Message
from urllib.parse import parse_qs

from agent_alfred.gateway.web.guard import CSRF_HEADER, Rejection, normalize_origin
from agent_alfred.trace_export.errors import ExportError

PREFIX = "/api/trace-exports"
_NATIVE_READ_TIMEOUT_S = 5.0


def _parse_native_content_length(raw: str | None) -> int | None:
    if raw is None:
        return None
    text = raw.strip()
    if not text or not text.isascii() or not text.isdecimal():
        return None
    significant = text.lstrip("0") or "0"
    if len(significant) > 4:
        return None
    length = int(significant)
    return length if 0 < length <= 4096 else None


def _normalized_guard_headers(raw_headers, csrf_token: str) -> Message:
    """Copy headers preserving duplicates while replacing Content-Type/CSRF."""
    headers = Message()
    for key, value in raw_headers.items():
        if key.lower() in {"content-type", CSRF_HEADER}:
            continue
        headers[key] = value
    headers["Content-Type"] = "application/json"
    headers[CSRF_HEADER] = csrf_token
    return headers


def native_authorize(handler):
    """Native POST form uses the same Host/Origin/CSRF decision as JSON writes."""
    guard = handler._context.guard
    preflight = guard.authorize(method="GET", headers=handler.headers)
    handler._request_body_pending = preflight.body_declared
    if isinstance(preflight, Rejection):
        handler._reject(preflight)
        return False
    length = _parse_native_content_length(handler.headers.get("Content-Length"))
    if length is None:
        handler._send(400, {"code": "invalid_request"})
        return False
    raw_origin = handler.headers.get("Origin")
    origin = normalize_origin(raw_origin) if raw_origin is not None else None
    if origin not in guard.allowed_origins:
        handler._send(403, {"code": "origin_not_allowed"})
        return False
    sock = handler.connection
    previous_timeout = (
        sock.gettimeout() if hasattr(sock, "gettimeout") else None
    )
    deadline = time.monotonic() + _NATIVE_READ_TIMEOUT_S
    chunks = bytearray()
    try:
        while len(chunks) < length:
            left = deadline - time.monotonic()
            if left <= 0:
                handler.close_connection = True
                handler._send(408, {"code": "request_timeout"})
                return False
            if hasattr(sock, "settimeout"):
                sock.settimeout(left)
            remaining = length - len(chunks)
            read1 = getattr(handler.rfile, "read1", None)
            piece = (
                read1(min(remaining, 4096))
                if read1 is not None
                else handler.rfile.read(remaining)
            )
            if not piece:
                break
            chunks.extend(piece)
    except TimeoutError:
        handler.close_connection = True
        try:
            handler._send(408, {"code": "request_timeout"})
        except OSError:
            pass
        return False
    finally:
        if hasattr(sock, "settimeout"):
            try:
                sock.settimeout(previous_timeout)
            except OSError:
                pass
    raw = bytes(chunks)
    if len(raw) != length:
        handler.close_connection = True
        handler._send(
            400,
            {"code": "invalid_request"},
            extra=(("Connection", "close"),),
        )
        return False
    handler._request_body_pending = False
    try:
        parsed = parse_qs(raw.decode("utf-8"), strict_parsing=True, max_num_fields=4)
        if set(parsed) != {"task_id", "download_token", "csrf", "instance_id"} or any(
            len(v) != 1 for v in parsed.values()
        ):
            raise ValueError()
        body = {k: v[0] for k, v in parsed.items()}
        if not hmac.compare_digest(body.pop("csrf"), guard.csrf_token):
            handler._send(403, {"code": "csrf_invalid"})
            return False
    except ValueError, UnicodeError:
        handler._send(400, {"code": "invalid_request"})
        return False
    headers = _normalized_guard_headers(handler.headers, guard.csrf_token)
    authorization = guard.authorize(method="POST", headers=headers)
    if isinstance(authorization, Rejection):
        handler._reject(authorization)
        return False
    dispatch(handler, "POST", PREFIX + "/download", body)
    return True


def dispatch(handler, method, path, body=None):
    from agent_alfred.gateway.web.handler import BASE_HEADERS

    service = handler._context.trace_exports
    started = False
    try:
        if service is None:
            raise ExportError("shutting_down")
        if path == PREFIX and method == "POST":
            if not isinstance(body, dict) or set(body) != {
                "run_id",
                "mode",
                "instance_id",
            }:
                raise ExportError("invalid_request")
            handler._send(202, service.start(**body))
        elif path == PREFIX + "/download" and method == "POST":
            if not isinstance(body, dict) or set(body) != {
                "task_id",
                "download_token",
                "instance_id",
            }:
                raise ExportError("invalid_request")
            if body["instance_id"] != service.instance:
                raise ExportError("credential_invalid")
            if handler.headers.get("Range") is not None:
                raise ExportError("invalid_request")
            handler.close_connection = True

            def headers(size):
                nonlocal started
                started = True
                handler.send_response(200)
                for key, value in BASE_HEADERS:
                    handler.send_header(key, value)
                handler.send_header("Content-Type", "application/zip")
                handler.send_header("Content-Length", str(size))
                handler.send_header(
                    "Content-Disposition",
                    f'attachment; filename="alfred-trace-{body["task_id"]}.zip"',
                )
                handler.send_header("Connection", "close")
                handler.end_headers()
                handler.connection.setblocking(False)

            service.download(
                body["task_id"],
                body["download_token"],
                handler.connection.send,
                headers,
                wait_writable=lambda: select.select([], [handler.connection], [], 0.1),
            )
        elif path.startswith(PREFIX + "/"):
            rest = path[len(PREFIX) + 1 :]
            if method == "POST" and rest.endswith("/cancel"):
                handler._send(200, service.cancel(rest[:-7]))
            elif method == "GET" and "/" not in rest:
                handler._send(200, service.status(rest))
            else:
                raise ExportError("not_found")
        else:
            raise ExportError("invalid_request")
    except ExportError as exc:
        if started:
            handler.close_connection = True
        else:
            handler._send(*exc.response())
    except Exception:
        # A response already started can only terminate, never append JSON.
        if started:
            handler.close_connection = True
        else:
            handler._send(*ExportError("io_failed").response())
