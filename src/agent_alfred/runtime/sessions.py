"""Transport-agnostic session read side with the ADR-0027 segmented cursor.

Two public reads, both over an injected connection; callers never write SQL
and the functions never commit (the caller owns any transaction):

- :func:`list_sessions` -- the Session inbox, newest activity first, keyset
  paged on ``sessions.activity_revision`` (one of the three orthogonal
  revision numbers; never mixed with ``seq`` or ``state_revision``).
- :func:`open_session` -- one Session's messages, paged by the segmented
  cursor of ADR-0027: segment one returns the new-Run chat message pairs,
  stable-ordered by ``(activity_revision, run_id)``; once that segment is
  safely closed the cursor moves to segment two, which returns the historic
  ``run_id IS NULL`` messages, stable-ordered by ``agent_log.id``. Historic
  messages are never attributed to a fabricated Run.

Segment-one closure is a *derived* judgment, not a guess: the recording lease
(#30) means a chat Run that will still enter the session record exists in
phase ``accepted``/``running`` and always sorts beyond the recorded runs. While
such a Run is in flight the cursor stays a runs-segment wait cursor
(``runs_pending``) and historic rows are not handed out -- otherwise the Run's
messages would later land behind them in the client's accumulated view. A Run
whose recording failed (per the authoritative projection the Host passes in)
never produces messages, so it releases the segment instead of blocking it.

The cursor is an opaque string that names its Session, segment, and position,
so a page never spans a segment boundary unmarked, re-using a cursor returns
the same page again, and replaying it against another Session fails closed.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from agent_alfred.messages import (
    Block,
    Message,
    blocks_from_jsonable,
    message_plain_text,
)
from agent_alfred.redact import Redactor
from agent_alfred.runtime.cursor import (
    MalformedCursor,
    parse_cursor_position_int,
)
from agent_alfred.runtime.cursor import (
    decode_cursor as _decode_cursor_shared,
)
from agent_alfred.runtime.cursor import (
    encode_cursor as _encode_cursor,
)
from agent_alfred.runtime.run_queries import (
    has_inflight_chat_run,
    page_recorded_chat_run_keys,
)

_CURSOR_VERSION = 2
_INBOX_KIND = "inbox"
_RUNS_SEGMENT = "runs"
_HISTORIC_SEGMENT = "historic"
# Chat Runs in these phases may still enter the session record (messages and
# the phase flip commit in the same finalize transaction).


class SessionNotFound(ValueError):
    """The requested Session does not exist."""


# ``MalformedCursor`` is the shared codec's exception, re-exported under this
# module's name so a caller keeps one name for one failure.


@dataclass(frozen=True)
class SessionSummary:
    session_id: str
    created_at: str
    activity_revision: int
    title: str


@dataclass(frozen=True)
class SessionInboxPage:
    sessions: tuple[SessionSummary, ...]
    next_cursor: str | None
    non_terminal: SessionSummary | None = None


@dataclass(frozen=True)
class SessionMessage:
    role: str
    blocks: tuple[Block, ...]
    source: str
    created_at: str
    run_id: str | None
    # Historic rows may carry the legacy per-message telemetry verbatim; new
    # Runs keep telemetry in runs.telemetry, so this is None for them.
    telemetry: Any | None
    message_anchor: str | None = None


@dataclass(frozen=True)
class SessionMessagesPage:
    session_id: str
    title: str
    messages: tuple[SessionMessage, ...]
    next_cursor: str | None
    # True when next_cursor is a runs-segment wait cursor: a chat Run is
    # still in flight, so there is no new message to deliver yet but the runs
    # segment is not closed for this pagination view. Continue from this
    # cursor after the Run settles (recorded, or failed per the projection);
    # do not tight-loop: nothing changes until then.
    runs_pending: bool = False


# --- cursor codec -----------------------------------------------------------
#
# The envelope -- canonical JSON, URL-safe base64, the malformed exception --
# is the shared codec's (``runtime.cursor``); this read owns only its
# version, its segment kinds, and its Session binding.


def _decode_cursor(cursor: str, kind: str) -> dict[str, Any]:
    return _decode_cursor_shared(cursor, version=_CURSOR_VERSION, kind=kind)


# --- inbox ------------------------------------------------------------------


def list_sessions(
    conn,
    *,
    limit: int,
    redactor: Redactor,
    cursor: str | None = None,
    title_max_chars: int = 240,
) -> SessionInboxPage:
    """Page stable Sessions, returning the moving Session separately.

    The caller serializes this read with the unique writer (RuntimeHost uses
    RecordingStore.reading), so pin selection and page exclusion see the
    same persistent state. No in-process revision is compared with the cursor.
    """
    if limit < 1:
        raise ValueError("limit must be >= 1")
    position: int | None = None
    if cursor is not None:
        payload = _decode_cursor(cursor, _INBOX_KIND)
        position = parse_cursor_position_int(payload.get("ar"))
    pinned = conn.execute(
        """SELECT sessions.session_id, sessions.created_at, sessions.activity_revision
           FROM sessions JOIN runs ON runs.session_id = sessions.session_id
           WHERE runs.phase != 'finished'
           ORDER BY runs.activity_revision DESC, runs.run_id DESC LIMIT 1"""
    ).fetchone()
    pinned_id = None if pinned is None else pinned[0]
    sql = (
        "SELECT session_id, created_at, activity_revision FROM sessions\n"
        "  WHERE session_id IS NOT ? {beyond} ORDER BY activity_revision DESC LIMIT ?"
    )
    beyond = "AND activity_revision < ? " if position is not None else ""
    params: tuple = (pinned_id,)
    if position is not None:
        params += (position,)
    rows = conn.execute(sql.format(beyond=beyond), (*params, limit + 1)).fetchall()
    has_more = len(rows) > limit
    rows = rows[:limit]
    def summarize(row) -> SessionSummary:
        session_id, created_at, revision = row
        return SessionSummary(
            session_id=session_id,
            created_at=created_at,
            activity_revision=revision,
            title=_session_title(
                conn, session_id, created_at, redactor, title_max_chars
            ),
        )
    summaries = tuple(summarize(row) for row in rows)
    next_cursor = (
        _encode_cursor(
            {"v": _CURSOR_VERSION, "k": _INBOX_KIND, "ar": rows[-1][2]}
        )
        if has_more and rows
        else None
    )
    return SessionInboxPage(
        sessions=summaries, next_cursor=next_cursor,
        non_terminal=None if pinned is None else summarize(pinned),
    )


def _session_title(
    conn,
    session_id: str,
    created_at: str,
    redactor: Redactor,
    limit: int,
) -> str:
    """The #30 title contract: the earliest approved chat Run's prompt_preview
    is the title source. Only a Session with no Run at all falls back to the
    first historic user message's user-visible text; a Run whose preview is
    missing or blank falls back to "新会话 · 创建时间". Derived fresh on every
    read; nothing is stored."""
    row = conn.execute(
        """SELECT prompt_preview FROM runs
           WHERE session_id = ? AND purpose = 'chat' AND admission_state = 'admitted'
           ORDER BY activity_revision ASC, run_id ASC LIMIT 1""",
        (session_id,),
    ).fetchone()
    if row is not None:
        preview = row[0]
        if preview is not None and preview.strip():
            text = preview
            # prompt_preview was already redacted when the run was accepted;
            # re-redacting on read is deliberate defense in depth under the
            # ADR-0003 central-redaction rule, and idempotent: a remembered
            # secret is replaced by "***", which no later pass can re-match.
            text = redactor.redact_text(text)
            return _limit_text(text, limit)
        return f"新会话 · {created_at}"
    any_run = conn.execute(
        "SELECT 1 FROM runs WHERE session_id = ? LIMIT 1",
        (session_id,),
    ).fetchone()
    if any_run is not None:
        # Historic text is a title source only for sessions that predate the
        # Run index entirely. A system Run is still a Run; using an unrelated
        # old message would falsely present it as the first approved chat.
        return f"新会话 · {created_at}"
    try:
        row = conn.execute(
            """SELECT content FROM agent_log
               WHERE session_id = ? AND role = 'user'
               ORDER BY id ASC LIMIT 1""",
            (session_id,),
        ).fetchone()
        if row is not None:
            blocks = blocks_from_jsonable(json.loads(row[0]))
            text = message_plain_text(Message(role="user", blocks=blocks))
            if text:
                # Same read-side re-redaction: historic rows predate the
                # central rule and are the one place a raw value can survive.
                text = redactor.redact_text(text)
                return _limit_text(text, limit)
    except Exception:
        pass
    return f"新会话 · {created_at}"


def _limit_text(text: str, limit: int) -> str:
    if limit < 1:
        raise ValueError("title_max_chars must be >= 1")
    if len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


# --- one Session, segmented (ADR-0027) --------------------------------------


def open_session(
    conn,
    *,
    session_id: str,
    page_size: int,
    redactor: Redactor,
    cursor: str | None = None,
    title_max_chars: int = 240,
    recording_failed_run_ids: frozenset[str] = frozenset(),
) -> SessionMessagesPage:
    """One Session's messages under the ADR-0027 segmented cursor.

    Page size counts items: Run message pairs in segment one, single historic
    messages in segment two. When segment one is exhausted *and safely closed*
    -- no in-flight chat Run remains beyond the cursor position, excluding
    Runs the authoritative projection reports as recording-failed -- the same
    page continues into segment two, so no empty intermediate pages exist. The
    returned cursor always names the segment (and position) the next page
    starts from, and re-using a cursor returns the same page again.
    """
    if page_size < 1:
        raise ValueError("page_size must be >= 1")
    in_runs_segment = True
    runs_position: tuple[int, str] | None = None
    historic_position: int | None = None
    if cursor is not None:
        payload = _decode_cursor(cursor, _RUNS_SEGMENT)
        _require_same_session(payload, session_id)
        segment = payload.get("seg")
        if segment == _RUNS_SEGMENT:
            ar = payload.get("ar")
            run_key = payload.get("r")
            if ar is not None or run_key is not None:
                if not isinstance(run_key, str):
                    raise MalformedCursor("runs cursor position is malformed")
                runs_position = (parse_cursor_position_int(ar), run_key)
        elif segment == _HISTORIC_SEGMENT:
            last_id = parse_cursor_position_int(payload.get("id"))
            in_runs_segment = False
            historic_position = last_id
        else:
            raise MalformedCursor("unknown cursor segment")
    exists = conn.execute(
        "SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)
    ).fetchone()
    if exists is None:
        raise SessionNotFound(f"no such session: {session_id!r}")

    messages: list[SessionMessage] = []
    remaining = page_size

    if in_runs_segment:
        keys = page_recorded_chat_run_keys(
            conn,
            session_id=session_id,
            position=runs_position,
            count=remaining + 1,
        )
        taken = keys[:remaining]
        for activity_revision, run_id in taken:
            messages.extend(_run_messages(conn, run_id, redactor))
            runs_position = (activity_revision, run_id)
            remaining -= 1
        if len(keys) > len(taken):
            # The page ends inside segment one; segment two comes later.
            return _page(
                conn,
                session_id,
                messages,
                _runs_cursor(session_id, runs_position),
                redactor,
                title_max_chars,
                runs_pending=False,
            )
        if has_inflight_chat_run(
            conn,
            session_id=session_id,
            position=runs_position,
            recording_failed_run_ids=recording_failed_run_ids,
        ):
            # The runs segment is not closed for this view: a chat Run that
            # will still enter the session record is in flight beyond the
            # position. Historic rows wait behind it -- handing them out now
            # would order the Run's messages after them later.
            return _page(
                conn,
                session_id,
                messages,
                _runs_cursor(session_id, runs_position),
                redactor,
                title_max_chars,
                runs_pending=True,
            )
        # Segment one is exhausted and safely closed; continue into segment two.

    next_cursor = _historic_tail(
        conn, session_id, historic_position, messages, remaining, redactor
    )
    return _page(
        conn,
        session_id,
        messages,
        next_cursor,
        redactor,
        title_max_chars,
        runs_pending=False,
    )


def _require_same_session(payload: dict[str, Any], session_id: str) -> None:
    bound = payload.get("s")
    if bound != session_id:
        raise MalformedCursor("cursor belongs to a different session")


def _runs_cursor(session_id: str, position: tuple[int, str] | None) -> str:
    payload: dict[str, Any] = {
        "v": _CURSOR_VERSION,
        "k": _RUNS_SEGMENT,
        "seg": _RUNS_SEGMENT,
        "s": session_id,
    }
    if position is not None:
        payload["ar"] = position[0]
        payload["r"] = position[1]
    return _encode_cursor(payload)


def _historic_tail(
    conn,
    session_id: str,
    historic_position: int | None,
    messages: list[SessionMessage],
    remaining: int,
    redactor: Redactor,
) -> str | None:
    """Fill the page from segment two and decide whether more of it remains.

    ``remaining == 0`` here means segment one filled the page exactly and is
    exhausted: the next page starts at segment two's current position, but
    only if it actually has a row to return -- a trailing empty page is never
    emitted.
    """
    if remaining > 0:
        rows = _page_historic(
            conn, session_id, historic_position, remaining + 1
        )
        taken = rows[:remaining]
        for row in taken:
            messages.append(_historic_message(row, redactor, session_id=session_id))
            historic_position = row[0]
        if len(rows) <= len(taken):
            return None
    else:
        historic_position = historic_position or 0
        has_more = conn.execute(
            """SELECT 1 FROM agent_log
               WHERE session_id = ? AND run_id IS NULL AND id > ? LIMIT 1""",
            (session_id, historic_position),
        ).fetchone()
        if has_more is None:
            return None
    return _encode_cursor(
        {
            "v": _CURSOR_VERSION,
            "k": _RUNS_SEGMENT,
            "seg": _HISTORIC_SEGMENT,
            "s": session_id,
            "id": historic_position,
        }
    )


def _page(
    conn,
    session_id: str,
    messages: list[SessionMessage],
    next_cursor: str | None,
    redactor: Redactor,
    title_max_chars: int,
    *,
    runs_pending: bool = False,
) -> SessionMessagesPage:
    return SessionMessagesPage(
        session_id=session_id,
        title=_session_title(
            conn,
            session_id,
            _created_at(conn, session_id),
            redactor,
            title_max_chars,
        ),
        messages=tuple(messages),
        next_cursor=next_cursor,
        runs_pending=runs_pending,
    )


def _created_at(conn, session_id: str) -> str:
    row = conn.execute(
        "SELECT created_at FROM sessions WHERE session_id = ?", (session_id,)
    ).fetchone()
    return "" if row is None else row[0]


def _run_messages(
    conn, run_id: str, redactor: Redactor
) -> list[SessionMessage]:
    from agent_alfred.runtime.source_locations import message_anchor

    rows = conn.execute(
        """SELECT role, content, source, telemetry, created_at, run_id, id, session_id
           FROM agent_log WHERE run_id = ? ORDER BY id ASC""",
        (run_id,),
    ).fetchall()
    return [
        SessionMessage(
            role=role,
            blocks=blocks_from_jsonable(_redacted_json(content, redactor)),
            source=source,
            created_at=created_at,
            run_id=run_id,
            telemetry=_redacted_telemetry(telemetry, redactor),
            message_anchor=message_anchor(session_id, "runs", row_id),
        )
        for (role, content, source, telemetry, created_at,
             run_id, row_id, session_id) in rows
    ]


def _redacted_telemetry(raw: str | None, redactor: Redactor) -> dict[str, Any] | None:
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except ValueError, TypeError:
        return None
    if not isinstance(parsed, dict):
        return None
    return redactor.redact_jsonable(parsed)


def _redacted_json(content: str, redactor: Redactor) -> Any:
    """The stored blocks, through the central redactor before they are shown.

    The user message is written into the session record verbatim -- only the
    assistant reply was redacted on the way in -- and historic rows predate
    the central rule altogether. So this read is the one place a raw value
    can reach a surface, and it is the last chance to stop it (ADR-0003).
    Redacting the jsonable form rather than the blocks keeps one convergence
    point: the same pass handles text, thinking and tool results.
    """
    parsed = json.loads(content)
    return redactor.redact_jsonable(parsed)


def _page_historic(conn, session_id: str, after_id: int | None, count: int):
    sql = """
        SELECT id, role, content, source, telemetry, created_at, run_id
        FROM agent_log
        WHERE session_id = ? AND run_id IS NULL {after}
        ORDER BY id ASC LIMIT ?
    """
    if after_id is None:
        return conn.execute(sql.format(after=""), (session_id, count)).fetchall()
    return conn.execute(
        sql.format(after="AND id > ? "), (session_id, after_id, count)
    ).fetchall()


def _historic_message(row, redactor: Redactor, *, session_id: str) -> SessionMessage:
    row_id, role, content, source, telemetry, created_at, run_id = row
    from agent_alfred.runtime.source_locations import message_anchor
    return SessionMessage(
        role=role,
        blocks=blocks_from_jsonable(_redacted_json(content, redactor)),
        source=source,
        created_at=created_at,
        run_id=run_id,
        telemetry=_redacted_telemetry(telemetry, redactor),
        message_anchor=message_anchor(session_id, "historic", row_id),
    )
