"""Checked, bounded non-model HTTP for one frozen standard catalog lookup."""

import json
import threading

import httpx2

from agent_alfred.attempt_io import AttemptIOBudget, bounded_http_io
from agent_alfred.catalog import CATALOG_TIMEOUT_S, CatalogFetchError, _fetch
from agent_alfred.custom_http import custom_http_client
from agent_alfred.resource_rollback import (
    ResumableRollback,
    RollbackSlot,
    capture_call_result,
)

MAX_CATALOG_BYTES = 1024 * 1024


class CheckedCatalogTransport:
    """Own every construction/response cleanup beyond the fetch stack.

    Production always uses custom_http's checked sockaddr/TLS boundary. The
    only external IO replacement is its in-memory MockTransport test seam.
    """

    def __init__(self, *, mock_transport=None, connector=None):
        self._mock_transport = mock_transport
        self._connector = connector
        self._lock = threading.Lock()
        self._cleanup = RollbackSlot()
        self._active = set()
        self._closed = False

    def fetch(self, binding, clock):
        if (
            binding.origin != "custom"
            or binding.endpoint.catalog_kind not in {"openai", "anthropic"}
            or not binding.configured
        ):
            raise CatalogFetchError("catalog_not_enabled_or_configured")
        owner = ResumableRollback()
        try:
            try:
                with self._lock:
                    if self._closed:
                        raise CatalogFetchError("catalog_closed")
                    self._cleanup.begin(owner)
                    self._active.add(owner)
                budget = AttemptIOBudget(clock, clock.monotonic() + CATALOG_TIMEOUT_S)
                http = custom_http_client(
                    binding,
                    style=binding.endpoint.catalog_kind,
                    path="/models",
                    method="GET",
                    allow_query=True,
                    rollback=owner,
                    mock_transport=self._mock_transport,
                    connector=self._connector,
                )
                with bounded_http_io(budget):
                    result = _fetch(
                        binding.endpoint,
                        api_key=binding.api_key,
                        transport=_CatalogRead(http, owner, budget),
                    )
                    budget.check()
                    # Publish only a complete lookup whose resources have closed
                    # within the same absolute budget.
                    owner.close()
                    budget.check()
                with self._lock:
                    self._cleanup.complete(owner)
                return result
            except BaseException as exc:
                owner.raise_failure(exc)
            finally:
                with self._lock:
                    self._active.discard(owner)
                    if owner.settled:
                        self._cleanup.complete(owner)

        except BaseException:
            # The inner finally can itself be interrupted. At this outer
            # boundary the fetch has unwound; retain failed cleanup, but never
            # keep its completed call marked as active. Other fetches stay owned.
            with self._lock:
                self._active.discard(owner)
                if owner.settled:
                    self._cleanup.complete(owner)
            raise

    def retry_cleanup(self):
        with self._lock:
            if self._active:
                return False
            self._cleanup.close()
            return True

    def close(self):
        with self._lock:
            self._closed = True
        return self.retry_cleanup()


class _ResponseSlot:
    def __init__(self):
        self.response = None
        self._stream = None

    def prepare(self):
        if self.response is not None and self._stream is None:
            self._stream = _OwnedStream(self.response.stream)
            self.response.stream = self._stream

    def close(self):
        if self.response is not None:
            self.prepare()
            self.response.close()
            # Response marks itself closed before stream.close returns. Its
            # independent owner retries unfinished close without repeating a
            # stream close that already returned successfully (also on EOF).
            self._stream.close()


class _OwnedStream(httpx2.SyncByteStream):
    def __init__(self, stream):
        self._stream = stream
        self._close_owner = ResumableRollback()
        self._close_owner.own(stream)

    def __iter__(self):
        yield from self._stream

    def close(self):
        self._close_owner.close()


class _CatalogRead:
    def __init__(self, http, owner, budget):
        self.http = http
        self.owner = owner
        self.budget = budget
        self.bytes_read = 0

    def get(self, url, *, headers, timeout):
        self.budget.check()
        slot = _ResponseSlot()
        self.owner.own(slot)
        request = self.http.build_request(
            "GET", url, headers=headers, timeout=self.budget.remaining(timeout)
        )
        capture_call_result(
            slot, "response", lambda: self.http.send(request, stream=True)
        )
        response = slot.response
        slot.prepare()
        if response.status_code != 200:
            raise CatalogFetchError(f"http_{response.status_code}")
        if (
            response.headers.get("content-encoding", "identity").strip().lower()
            != "identity"
        ):
            raise CatalogFetchError("catalog_encoding_unsupported")
        body = bytearray()
        # Bound actual consumption, including bodies without Content-Length.
        # Raw bytes avoid an unbounded content decoder before our byte check.
        for chunk in response.iter_raw(chunk_size=16 * 1024):
            self.budget.check()
            self.bytes_read += len(chunk)
            if self.bytes_read > MAX_CATALOG_BYTES:
                raise CatalogFetchError("catalog_too_large")
            body.extend(chunk)
        self.budget.check()
        slot.close()
        self.owner.transfer(slot)
        try:
            decoded = json.loads(body)
        except ValueError, UnicodeError:
            raise CatalogFetchError("invalid_catalog") from None
        if not isinstance(decoded, dict):
            raise CatalogFetchError("invalid_catalog")
        return {"status": 200, "body": decoded}
