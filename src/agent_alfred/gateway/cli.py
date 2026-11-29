"""Command-line Gateway: REPL and one-shot chat against RuntimeHost.

Configuration precedence per knob (highest first): CLI flag >
``AGENT_ALFRED_*`` environment variable (``.env`` is loaded) > built-in
default. Parsing is fail-fast: an illegal value exits with a named error
instead of silently falling back. The persona comes from ``--persona-file``
or ``AGENT_ALFRED_PERSONA_FILE`` (UTF-8, non-empty), falling back to the
built-in default persona; the system prompt is composed from the persona and
the current local time at each request and never enters the session record or
the run transcript.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, TextIO

from agent_alfred.gateway.web.api import DashboardApi
from agent_alfred.gateway.web.lifecycle import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    EntryDescriptor,
)
from agent_alfred.loop.assistant import LoopResult
from agent_alfred.messages import message_plain_text
from agent_alfred.model import ModelClientFactory
from agent_alfred.render import ReplyRenderer, render_markdown_reply
from agent_alfred.runtime.host import RuntimeHost, SubmitRequest
from agent_alfred.runtime.recording import RecordingUnavailable
from agent_alfred.settings import (
    ENV_MAX_STEPS,
    ENV_MAX_TOKENS,
    ENV_OVERALL_DEADLINE_S,
    ENV_PER_ATTEMPT_TIMEOUT_S,
    ENV_PERSONA_FILE,
    ENV_STREAM,
    ENV_STREAM_FALLBACK,
    ENV_WORKING_MEMORY_ROUNDS,
    MAX_STEPS_REACHED_TEXT,
    Settings,
)

# Every Dashboard component already gives one close attempt a bounded wait:
# RuntimeHost uses its worker-join bound and SSEBroker uses its drain bound.
# The CLI must nevertheless ask again when that honest attempt says progress
# is incomplete. Three attempts let the resumable state machine advance
# without turning a permanently refusing component into an unbounded loop.
_CLOSE_PROGRESS_ATTEMPTS = 3
# Each runtime call may wait on several retained component owners. A concrete
# per-step budget keeps every attempt finite while still allowing later calls
# to resume the same shutdown work.
_CLOSE_ATTEMPT_TIMEOUT_S = 2.0
_PROCESS_CONTROL = (KeyboardInterrupt, SystemExit, GeneratorExit)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agent-alfred",
        description=(
            "Local-first single-user AI assistant. Each knob resolves as: "
            "CLI flag > AGENT_ALFRED_* environment variable > built-in "
            "default. Illegal values fail fast; nothing falls back silently."
        ),
    )
    parser.add_argument(
        "-m",
        "--message",
        help="Send one message and exit (no REPL)",
    )
    parser.add_argument(
        "--state-dir",
        default=None,
        help="Override AGENT_ALFRED_HOME (must be absolute if set via env)",
    )
    parser.add_argument(
        "--max-steps",
        type=int,
        default=None,
        help=(
            "Max Steps per Run (one Step = one model response + its tool "
            f"batch). Overrides {ENV_MAX_STEPS}. 0 is legal and means the "
            "run stops before any model request."
        ),
    )
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=None,
        help=(
            "Max output tokens per model request. Overrides "
            f"{ENV_MAX_TOKENS}. Omit for no limit."
        ),
    )
    parser.add_argument(
        "--overall-deadline",
        type=float,
        default=None,
        metavar="SECONDS",
        help=(
            "Wall-clock budget covering all retries and fallbacks of one "
            f"Run. Overrides {ENV_OVERALL_DEADLINE_S}."
        ),
    )
    parser.add_argument(
        "--per-attempt-timeout",
        type=float,
        default=None,
        metavar="SECONDS",
        help=(
            "Timeout for one real network round-trip; the adapter receives "
            f"min(remaining overall, this). Overrides "
            f"{ENV_PER_ATTEMPT_TIMEOUT_S}."
        ),
    )
    stream_group = parser.add_mutually_exclusive_group()
    stream_group.add_argument(
        "--stream",
        dest="stream",
        action="store_true",
        default=None,
        help=(
            "Attempt streaming first for model responses. Overrides "
            f"{ENV_STREAM}."
        ),
    )
    stream_group.add_argument(
        "--no-stream",
        dest="stream",
        action="store_false",
        default=None,
        help="Never stream; non-streaming requests only.",
    )
    fallback_group = parser.add_mutually_exclusive_group()
    fallback_group.add_argument(
        "--stream-fallback",
        dest="stream_fallback",
        action="store_true",
        default=None,
        help=(
            "Allow a failed streaming attempt to fall back to a "
            f"non-streaming attempt. Overrides {ENV_STREAM_FALLBACK}."
        ),
    )
    fallback_group.add_argument(
        "--no-stream-fallback",
        dest="stream_fallback",
        action="store_false",
        default=None,
        help="A failed streaming attempt fails the Step; no fallback.",
    )
    parser.add_argument(
        "--input-character-limit", type=int, default=None,
        help="Normalized input character limit; not a provider token guarantee.",
    )
    parser.add_argument(
        "--gate-input-character-limit", type=int, default=None,
        help="Retrieval gate input character limit; inherits the general limit.",
    )
    parser.add_argument(
        "--working-memory-rounds",
        type=int,
        default=None,
        help=(
            "Recent user/assistant rounds reused from the session record as "
            f"working memory. Overrides {ENV_WORKING_MEMORY_ROUNDS}."
        ),
    )
    parser.add_argument(
        "--persona-file",
        default=None,
        help=(
            "Path to a UTF-8 persona file; its content replaces the built-in "
            f"default persona. Overrides {ENV_PERSONA_FILE}. Priority: this "
            "flag > the environment variable > the built-in default persona. "
            "The system prompt (persona + current local time) is composed per "
            "request and is never written to the session record or the run "
            "transcript."
        ),
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help=(
            "Run the local Dashboard instead of the REPL. It binds "
            "127.0.0.1 and never picks another port, so a busy port or a "
            "second instance fails loudly instead of moving."
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help=f"Dashboard port (default {DEFAULT_PORT}). Only this port is tried.",
    )
    parser.add_argument(
        "--aggregate", metavar="GOAL", help="Generate an explicit aggregation draft"
    )
    parser.add_argument(
        "--session", help="Resume an existing chat Session or target it for aggregation"
    )
    parser.add_argument(
        "--keywords", default="", help="Explicit memory search keywords"
    )
    parser.add_argument(
        "--sources",
        default="semantic,episodic,history",
        help="Comma-separated aggregation sources; empty selects none",
    )
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    factory: ModelClientFactory | None = None,
    build: Callable[..., Any] | None = None,
) -> int:
    """The one entry point. ``--serve`` serves; the default serves *and* chats.

    ``factory`` and ``build`` are seams: without them this function would
    build the production model client and the production Dashboard, neither
    of which a test can drive.
    """
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.port is not None and not (1 <= args.port <= 65535):
        parser.error("--port must be between 1 and 65535")

    if args.aggregate is not None and (
        not args.session or args.message is not None or args.serve
    ):
        parser.error(
            "--aggregate requires --session and cannot combine with --message/--serve"
        )

    import os

    # Installed before settings resolution or runtime assembly can create a
    # managed object. Explicit fchmod remains authoritative; this closes the
    # creation window.
    os.umask(0o077)

    from dotenv import find_dotenv, load_dotenv

    from agent_alfred.connections import CredentialOverlay
    from agent_alfred.settings import SettingsError, load_settings

    # Snapshot process env before the file is applied. Settings still read
    # os.environ after a non-overriding load; credential rereads use overlay.
    process_env = dict(os.environ)
    dotenv_path = find_dotenv(usecwd=True) or None
    if dotenv_path:
        load_dotenv(dotenv_path, override=False)
    credentials = CredentialOverlay(process_env, dotenv_path)
    try:
        settings = load_settings(
            os.environ,
            max_steps=args.max_steps,
            max_tokens=args.max_tokens,
            overall_deadline_s=args.overall_deadline,
            per_attempt_timeout_s=args.per_attempt_timeout,
            stream=args.stream,
            stream_fallback=args.stream_fallback,
            working_memory_rounds=args.working_memory_rounds,
            input_character_limit=args.input_character_limit,
            gate_input_character_limit=args.gate_input_character_limit,
            persona_file=args.persona_file,
        )
    except SettingsError as exc:
        parser.error(str(exc))  # exits with status 2
        raise AssertionError("unreachable") from None

    directory = Path(args.state_dir) if args.state_dir else None
    port = DEFAULT_PORT if args.port is None else args.port
    if args.serve:
        return serve_dashboard(
            state_dir=directory,
            settings=settings,
            port=port,
            out=sys.stdout,
            factory=factory,
            build=build,
            credentials=credentials,
        )
    runtime = _build_runtime(
        build=build,
        state_dir=directory,
        settings=settings,
        port=port,
        factory=factory,
        credentials=credentials,
    )
    return _chat_in_the_foreground(runtime, args, settings, out=sys.stdout)


def _build_runtime(
    *,
    build: Callable[..., Any] | None,
    state_dir: Path | None,
    settings: Settings,
    port: int,
    factory: ModelClientFactory | None,
    credentials: Any | None = None,
) -> Any:
    from agent_alfred.settings import resolve_state_dir
    from agent_alfred.wiring import build_dashboard

    directory = (
        Path(state_dir) if state_dir is not None else resolve_state_dir()
    )
    assemble = build if build is not None else build_dashboard
    return assemble(
        state_dir=directory,
        settings=settings,
        factory=factory,
        port=port,
        trace_root=directory / "traces",
        credentials=credentials,
    )


def _start_or_report(runtime: Any, out: TextIO) -> int | None:
    """Start the Dashboard, or say why it did not come up.

    Both surfaces answer a refused start the same way: name the reason and
    return a failure. Their outer ownership boundary advances the retryable
    close even if starting or writing this report is interrupted. A silent
    fallback to "chat without a Dashboard" would hide a held lock or a taken
    port -- precisely the two situations the user has to hear about.
    """
    try:
        runtime.start()
    except Exception as exc:
        from agent_alfred.managed_state import ManagedPathSecurityError

        if isinstance(exc, ManagedPathSecurityError):
            out.write(
                "dashboard unavailable: managed path refused "
                f"reason={exc.reason} role={exc.role} errno={exc.errno}; "
                f"repair: {exc.repair_hint}\n"
            )
        else:
            out.write(f"dashboard unavailable: {exc}\n")
        out.flush()
        return 1
    return None


def _close_runtime(runtime: Any, out: TextIO) -> bool:
    """Advance resumable close progress without claiming endless success.

    One ``close()`` is already a bounded wait at the runtime boundary. False
    is not failure and not completion: it means the runtime still owns the
    resources needed by a worker or stream and the same owner must ask again.
    A fixed attempt budget avoids an unbounded shutdown loop; exhausting it
    leaves ownership untouched and gives the CLI an explicit failure status.
    An ordinary close error has the same ownership meaning, but its detail is
    not safe user output; process-control exceptions continue to unwind.
    """
    for _attempt in range(_CLOSE_PROGRESS_ATTEMPTS):
        try:
            close_complete = runtime.close(timeout=_CLOSE_ATTEMPT_TIMEOUT_S)
        except Exception:
            out.write(
                "dashboard shutdown incomplete after close error; "
                "runtime resources remain owned\n"
            )
            out.flush()
            return False
        if close_complete:
            return True
    out.write(
        "dashboard shutdown incomplete after "
        f"{_CLOSE_PROGRESS_ATTEMPTS} attempts; runtime resources remain owned\n"
    )
    out.flush()
    return False


def _close_runtime_preserving_control(runtime: Any, out: TextIO) -> bool:
    """Close in a ``finally`` without replacing active process control."""
    active_failure = sys.exception()
    try:
        return _close_runtime(runtime, out)
    except BaseException:
        if isinstance(active_failure, _PROCESS_CONTROL):
            raise active_failure
        raise


def _announce(descriptor: EntryDescriptor, out: TextIO) -> None:
    """Name the port, the instance and the pid -- the entry descriptor's
    whole content, spoken once, on whichever surface started it."""
    out.write(
        f"dashboard on {DEFAULT_HOST}:{descriptor.port} "
        f"(instance {descriptor.instance_id}, pid {descriptor.pid})\n"
    )
    out.flush()


def _chat_in_the_foreground(
    runtime: Any, args: Any, settings: Settings, *, out: TextIO
) -> int:
    """The default path: the Dashboard behind, the CLI in front.

    One process, one Host (#23 §1). The CLI's transient events never touch
    the database, so a separate process would have no way to show them to a
    browser; and two processes would split ``seq`` and
    ``process_instance_id``, which is what every SSE cursor is made of.

    The Dashboard is therefore started here, before the first prompt, and
    closed after the last one -- in reverse order, so the socket, the
    descriptor and the lock are all released before this function returns.
    """
    failure: int | None = None
    result = 1
    try:
        failure = _start_or_report(runtime, out)
        if failure is None:
            host = runtime.host
            _announce(runtime.descriptor, out)
            if getattr(args, "aggregate", None) is not None:
                result = run_aggregation_command(
                    host, args, out, stream=settings.stream
                )
            else:
                session_id = getattr(args, "session", None)
                if session_id is None:
                    created = DashboardApi(facade=host).create_session()
                    session_id = created.session_id
                    if session_id is None:
                        _print_session_creation_failure(created.code, out)
                elif refusal := _existing_session_refusal(host, session_id):
                    _print_submit_failure(refusal, out)
                    session_id = None
                if session_id is not None and args.message is not None:
                    result = _one_shot(
                        host,
                        args.message,
                        session_id,
                        out,
                        stream=settings.stream,
                    )
                elif session_id is not None:
                    result = _repl(host, session_id, stream=settings.stream)
    finally:
        close_complete = _close_runtime_preserving_control(runtime, out)
    if failure is not None:
        return failure
    return result if close_complete else 1


def _existing_session_refusal(host: RuntimeHost, session_id: str) -> str | None:
    # Refuse before a Store read can wait on a recording-pending finalizer.
    # This is only an observation; submit still reserves the authoritative gate.
    kind, _ = host.admission_observe()
    if kind != "admissible":
        return kind
    try:
        exists = host.session_exists(session_id)
    except RecordingUnavailable:
        return "recording_unavailable"
    return None if exists else "unknown_session"


def serve_dashboard(
    *,
    state_dir: Path | None,
    settings: Settings,
    port: int | None = None,
    out: TextIO | None = None,
    stop: threading.Event | None = None,
    factory: ModelClientFactory | None = None,
    build: Callable[..., Any] | None = None,
    credentials: Any | None = None,
) -> int:
    """Run the Dashboard and nothing else, until interrupted.

    The Host and the Dashboard share one process on purpose (ADR-0013): the
    replay ring is the only source for an active Run, and a second process
    would have to invent a second one. Refusing to start is therefore the
    right answer to a held lock or a busy port -- the alternative is a
    Dashboard that shows a different truth than the one being recorded.

    It goes through the same ordered start-up the CLI path uses, because
    there is only one correct order and it is not up to a caller to
    rediscover it.
    """
    stream = sys.stdout if out is None else out
    directory = Path(state_dir) if state_dir is not None else None
    runtime = _build_runtime(
        build=build,
        state_dir=directory,
        settings=settings,
        port=DEFAULT_PORT if port is None else port,
        factory=factory,
        credentials=credentials,
    )
    waiter = stop if stop is not None else threading.Event()
    previous_sigterm: Any = None
    sigterm_installed = False
    if (
        hasattr(signal, "SIGTERM")
        and threading.current_thread() is threading.main_thread()
    ):

        def _handle_sigterm(_signum: int, _frame: Any) -> None:
            waiter.set()

        previous_sigterm = signal.signal(signal.SIGTERM, _handle_sigterm)
        sigterm_installed = True
    failure: int | None = None
    try:
        failure = _start_or_report(runtime, stream)
        if failure is None:
            _announce(runtime.descriptor, stream)
            try:
                waiter.wait()
            except KeyboardInterrupt:
                pass
    finally:
        try:
            close_complete = _close_runtime_preserving_control(runtime, stream)
        finally:
            if sigterm_installed:
                signal.signal(signal.SIGTERM, previous_sigterm)
    if failure is not None:
        return failure
    return 0 if close_complete else 1


def run_aggregation_command(host, args, out, *, stream=False):
    """The parsed CLI command and HTTP use the same immutable request contract."""
    try:
        submitted = host.aggregate(
            session_id=args.session,
            goal=args.aggregate,
            keywords=args.keywords,
            sources=tuple(filter(None, args.sources.split(","))),
            gateway="cli",
            stream=stream,
        )
    except ValueError as error:
        out.write(str(error) + "\n")
        return 1
    if submitted.kind != "accepted":
        _print_submit_failure(submitted.kind, out)
        return 1
    result = host.wait(submitted.run_id)
    out.write("Run " + submitted.run_id + " · Session " + submitted.session_id + "\n")
    facts = result.memory_telemetry.get("aggregation", {})
    if result.outcome == "completed" and result.reply is not None:
        out.write("聚合草稿\n")
        render_markdown_reply(message_plain_text(result.reply), out)
    else:
        out.write((facts.get("reason_code") or result.error or result.outcome) + "\n")

    def display(value):
        return "unknown" if value is None else str(value)

    if facts.get("recoveries"):
        out.write("已降级：部分来源读取失败。\n")
    for kind, source in facts.get("sources", {}).items():
        rounds = (
            f"轮数排除 {display(source.get('round_excluded'))} · "
            if kind == "history"
            else ""
        )
        out.write(
            f"{kind}: {source['read_outcome']} · "
            f"实际提供 {display(source.get('actual_input_count'))} · "
            f"来源容量排除 {display(source.get('capacity_excluded'))} · "
            f"请求裁剪 {display(source.get('request_excluded'))} · "
            f"{rounds}"
            f"许可排除 {display(source.get('permission_excluded'))} · "
            f"未取完状态 {display(source.get('remaining'))}"
            f" · {source.get('code') or ''}\n"
        )
    if facts.get("provided"):
        out.write("本次提供的资料（不代表逐句证实）\n")
    for ref in facts.get("provided", []):
        out.write(f"本次提供资料 {ref['label']} · {ref['kind']}\n")
    projection = host.snapshot().unrecorded_terminal_projection
    if projection and projection.run_id == submitted.run_id:
        out.write("未保存；请查看运行记录状态。\n")
        return 1
    return 0 if result.outcome == "completed" else 1


def _one_shot(
    host: RuntimeHost,
    message: str,
    session_id: str,
    out: TextIO,
    *,
    stream: bool,
) -> int:
    return _send(host, message, session_id, out, stream=stream)


def _repl(host: RuntimeHost, session_id: str, *, stream: bool) -> int:
    from rich.console import Console

    console = Console()
    console.print("[bold]Agent-Alfred[/bold]  (Ctrl-D to exit)")
    while True:
        try:
            line = input("> ")
        except EOFError:
            console.print()
            return 0
        except KeyboardInterrupt:
            console.print()
            continue
        if not line.strip():
            continue
        _send(host, line, session_id, sys.stdout, stream=stream)
    return 0


def _send(
    host: RuntimeHost,
    message: str,
    session_id: str,
    out: TextIO,
    *,
    renderer: ReplyRenderer | None = None,
    stream: bool = False,
) -> int:
    if message.split()[:1] == ["/behaviour"]:
        import json

        parts = message.split()
        api = DashboardApi(facade=host)
        if parts in (["/behaviour"], ["/behaviour", "status"]):
            status, payload = api.behaviour()
        else:
            try:
                action = parts[1]
                expected = int(parts[2])
                if action in ("on", "off") and len(parts) == 3:
                    body = dict(
                        action="save",
                        expected_revision=expected,
                        enabled=action == "on",
                    )
                elif action == "recover" and len(parts) == 4:
                    body = dict(
                        action="recover",
                        expected_revision=expected,
                        fingerprint=parts[3],
                    )
                else:
                    raise ValueError()
                status, payload = api.mutate_behaviour(body)
            except ValueError, IndexError:
                out.write(
                    "用法：/behaviour status | on/off <revision> | "
                    "recover <revision> <fingerprint>（备份后恢复为关闭）\n"
                )
                return 1
        out.write(json.dumps(payload, ensure_ascii=False) + "\n")
        return 0 if status == 200 else 1
    submitted = host.submit(
        SubmitRequest(
            message=message,
            session_id=session_id,
            gateway="cli",
            stream=stream,
        )
    )
    if submitted.kind != "accepted" or submitted.run_id is None:
        _print_submit_failure(submitted.kind, out)
        return 1
    result = host.wait(submitted.run_id)
    _print_result(result, out, renderer=renderer or render_markdown_reply)
    if (result.memory_telemetry or {}).get("routing"):
        projection = host.snapshot().unrecorded_terminal_projection
        if (
            projection is not None
            and projection.run_id == submitted.run_id
            and projection.recording_state == "failed"
        ):
            out.write("本次运行未保存；请查看记录状态并恢复后再继续。\n")
            return 1
    return 0 if result.outcome == "completed" else 1


def _print_submit_failure(kind: str, out: TextIO) -> None:
    if kind == "run_in_progress":
        out.write("Busy: a Run is already in progress.\n")
    elif kind == "recording_unavailable":
        out.write("Recording unavailable; refusing new Runs.\n")
    else:
        out.write(f"Admission failed ({kind}).\n")


def _print_session_creation_failure(code: str | None, out: TextIO) -> None:
    """Report an authoritative refusal without echoing exception detail."""
    if code in ("mutation_in_flight", "run_in_progress"):
        out.write(
            "Busy: another mutation or Run is in progress; "
            "Session was not created.\n"
        )
    elif code == "recording_unavailable":
        out.write("Recording unavailable; Session was not created.\n")
    elif code == "admission_failed":
        out.write("Admission failed; Session was not created.\n")
    else:
        out.write("Session unavailable; Session was not created.\n")
    out.flush()


def _print_result(result: LoopResult, out: TextIO, *, renderer: ReplyRenderer) -> None:
    routing = (result.memory_telemetry or {}).get("routing", {})
    if routing.get("reply_disposition") == "no_reply":
        out.write("已结束 · 按要求未回复\n")
    fallback = routing.get("fallback", {})
    if fallback.get("decision") == "allowed":
        out.write("消息分流已降级，改用普通聊天。\n")
    elif fallback.get("decision") == "blocked":
        out.write(
            "消息分流已停止，未重试普通聊天：" + fallback.get("reason", "") + "\n"
        )
    if routing.get("recoveries"):
        out.write("本次上下文准备失败，已降级处理。\n")
    if routing.get("reply_disposition") == "no_reply":
        return
    notice = (result.memory_telemetry or {}).get("skills", {}).get("notice")
    if notice:
        out.write(notice + "\n")
    if result.reply is not None:
        renderer(message_plain_text(result.reply), out)
        return
    if result.outcome == "max_steps":
        out.write(MAX_STEPS_REACHED_TEXT + "\n")
        return
    error = result.error or result.outcome
    out.write(f"{result.outcome}: {error}\n")


def run_injected(
    host: RuntimeHost,
    message: str,
    *,
    session_id: str | None = None,
    out: TextIO | None = None,
    renderer: ReplyRenderer | None = None,
) -> int:
    """Test seam: drive the CLI send path against an injected host."""
    stream = out if out is not None else sys.stdout
    if session_id is None:
        session_id = host.create_session()
    host.start()
    try:
        return _send(host, message, session_id, stream, renderer=renderer)
    finally:
        host.close()
