"""The Dashboard's HTTP API: what a request asks for and what it is told.

Everything here is transport-shaped logic over an injected facade, with no
sockets and no ``http.server``: the handler is a thin IO shroud around these
functions, so the contract -- 202 only after the lease, accepted transaction
and handoff have all happened; 409 while the lease is held, including while
the recording is pending; 503 after a committed handoff fails or once
``recording_failed`` has landed; a
busy card that reads the same whether it came from a race or from a known-busy
client -- is testable without a browser.

Nothing here infers "recorded" from anything but the database. A trace that
flushed, an event that persisted, a cursor that advanced and an entry in the
replay ring are all things that can happen in a process whose transaction
never committed.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import wraps
from html import escape
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote

from agent_alfred.runtime import runs
from agent_alfred.runtime.cursor import MalformedCursor
from agent_alfred.runtime.recording import RecordingUnavailable
from agent_alfred.runtime.replies import (
    RecoveredReply,
    ReplyContextExpired,
    ReplyUnavailable,
    ReplyWithheld,
)
from agent_alfred.runtime.sessions import (
    SessionInboxPage,
    SessionMessagesPage,
    SessionNotFound,
)
from agent_alfred.runtime.snapshot import (
    RuntimeSnapshot,
    is_unaddressable_unstarted_handoff_failure,
)
from agent_alfred.runtime.work import (
    AdmissionObservationKind,
    SubmitRequest,
    SubmitResult,
)
from agent_alfred.schema import PURPOSES

# The one stage label the decision names explicitly (#30 补正一): a Run whose
# reply exists but whose recording has not settled is still holding the only
# admission lease, and the honest words for that are "saving".
STAGE_SAVING = "正在保存"

# What the coordinator state means to a person reading the busy card. Only
# ``recording_pending`` is prescribed by the decision; the rest are the plain
# reading of the phase, because a card that said nothing would invite the
# reader to conclude the Run had died.
_STAGE_LABELS = {
    "accepted": "已接受",
    "running": "运行中",
    "recording_pending": STAGE_SAVING,
    "recording_failed": "保存失败",
    "idle": "空闲",
}

# The runs page's closed filter set and the page-size bounds are owned by
# the read side that implements them; a second copy here would be the kind
# of duplicate that drifts the moment one side gets a fourth filter.
RUN_FILTERS = runs.RUN_FILTERS
DEFAULT_PAGE_SIZE = min(runs.DEFAULT_RUN_PAGE_SIZE, runs.DEFAULT_MAINBAR_LIMIT)
MAX_PAGE_SIZE = 100


def _map_read_errors(method):
    """Give every HTTP database read the same secret-free failure shapes."""

    @wraps(method)
    def guarded(*args, **kwargs):
        try:
            return method(*args, **kwargs)
        except MalformedCursor:
            return 400, {"code": "malformed_cursor"}
        except RecordingUnavailable:
            return 503, {"code": "recording_unavailable"}

    return guarded


__all__ = [
    "BusySummary",
    "CreateSessionResult",
    "DashboardApi",
    "DashboardFacade",
    "MutationGate",
    "STAGE_SAVING",
    "SubmitOutcome",
    "busy_summary_from",
    "safe_navigation",
]


class DashboardFacade(Protocol):
    """The narrow slice of the Host the API is allowed to touch."""

    def create_session(self) -> str: ...

    def read_run_evidence(self, run_id: str, *, trace_root: Path) -> dict | None: ...

    def submit(self, request: SubmitRequest) -> SubmitResult: ...

    # The mutation gate needs the Host's own judgement, not a lock it could
    # hold for the length of a function call. Delegated through the facade
    # so a test can drive the gate without a Host.
    def try_begin_mutation(self) -> str | None: ...

    def end_mutation(self) -> None: ...

    def mutation_in_flight(self) -> bool: ...

    def admission_observe(
        self,
    ) -> tuple[AdmissionObservationKind, RuntimeSnapshot]: ...

    def session_exists(self, session_id: str) -> bool: ...

    def snapshot(self) -> RuntimeSnapshot: ...

    def list_sessions(self, *, limit: int, cursor: str | None) -> SessionInboxPage: ...

    def open_session(
        self, session_id: str, *, page_size: int, cursor: str | None
    ) -> SessionMessagesPage: ...

    def list_runs(
        self, *, filter: str, limit: int, cursor: str | None
    ) -> Any: ...

    def locate_run(self, run_id: str, *, limit: int) -> Any | None: ...

    def list_session_chat_runs(
        self, *, session_id: str, limit: int, cursor: str | None
    ) -> Any: ...

    def mainbar_pairs(
        self, *, session_id: str, limit: int, cursor: str | None
    ) -> Any: ...

    def recover_reply(
        self, *, process_instance_id: str, session_id: str, run_id: str,
    ) -> RecoveredReply: ...


@dataclass(frozen=True)
class SubmitOutcome:
    """The HTTP answer to a submit. Exactly one of the four decided shapes."""

    status: int
    run_id: str | None = None
    session_id: str | None = None
    code: str | None = None
    busy: "BusySummary | None" = None

    def payload(self) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if self.run_id is not None:
            body["run_id"] = self.run_id
        if self.session_id is not None:
            body["session_id"] = self.session_id
        if self.code is not None:
            body["code"] = self.code
        if self.busy is not None:
            body["active_run_summary"] = self.busy.to_json()
        return body


@dataclass(frozen=True)
class BusySummary:
    """The one busy card, rendered from one shape whether the client asked
    before it sent (prevention) or found out afterwards (409).

    The field set is a whitelist, not a projection of the Run row: purpose,
    Gateway, start time, the nullable current Step, an optional redacted and
    length-limited prompt preview, and a same-origin navigation target. The
    display-only stage is derived alongside that shape and included because
    the recording-pending adjudication requires the safe label ``正在保存``.
    A second copy of this card with different fields is how "busy" would
    become two different states that look the same on screen.
    """

    purpose: str
    gateway: str
    started_at: str | None
    current_step: int | None
    prompt_preview: str | None
    stage: str
    run_id: str
    filter: str

    def to_json(self) -> dict[str, Any]:
        # ``stage`` is safe presentation state derived by this same renderer;
        # it is carried because the later recording-pending ruling explicitly
        # requires its label. The run id and shelf remain parts of the one
        # navigation target rather than separate fields.
        return {
            "purpose": self.purpose,
            "gateway": self.gateway,
            "started_at": self.started_at,
            "current_step": self.current_step,
            "prompt_preview": self.prompt_preview,
            "stage": self.stage,
            "navigation": {
                "href": safe_navigation(self.run_id, self.filter),
                "run_id": self.run_id,
                "filter": self.filter,
            },
        }


def safe_navigation(run_id: str, filter: str) -> str:
    """A same-origin path, and never anything else.

    A navigation target that could carry a host would let a value from the
    database decide where the browser goes, so the only thing interpolated is
    the run id and the only host in the result is none: the path is relative,
    absolute-path form, with no scheme, no authority and no ``//`` that a
    browser would read as one.
    """
    if filter not in RUN_FILTERS:
        filter = "all"
    path = "/runs/%s?filter=%s" % (quote(run_id, safe=""), quote(filter, safe=""))
    assert path.startswith("/") and not path.startswith("//")
    return path


def busy_summary_from(snapshot: RuntimeSnapshot) -> BusySummary | None:
    """Render the busy card from the authoritative snapshot.

    The stage comes from the *coordinator* state, not from the Run's phase:
    the two are different quantities and only the coordinator knows whether
    the lease is still held. A Run that is finished but still pending reads
    "saving", which is the whole point -- it is busy saving, not busy running.
    """
    active = snapshot.active_run
    if active is None or is_unaddressable_unstarted_handoff_failure(snapshot):
        return None
    shelf, _known = runs.classify_purpose(active.purpose)
    return BusySummary(
        purpose=active.purpose,
        gateway=active.gateway,
        started_at=active.started_at,
        current_step=active.current_step,
        prompt_preview=active.prompt_preview,
        stage=_STAGE_LABELS.get(snapshot.coordinator_state, active.phase),
        run_id=active.run_id,
        filter=shelf,
    )


@dataclass(frozen=True)
class CreateSessionResult:
    """A signed Session id, or the reason none was issued."""

    status: int = 201
    session_id: str | None = None
    code: str | None = None


class MutationGate:
    """The one door every entry-originated write goes through.

    #23 §4: locking chat alone and letting every other write through does
    not deliver serialisation -- the thing that is serial is the queue, not
    the Run. So the gate sits above both writes, and a future endpoint that
    changes memory, settings or the outside world has exactly one place to
    go instead of a convention to remember.

    **The judgement is not this object's.** A lock held for the duration of
    one call cannot express the thing that has to be guarded: the admission
    lease a Run holds runs from ``accepted`` until its recording settles
    (ADR-0026), which is minutes, not microseconds. A gate that only
    serialised the calls would answer "free" for that entire window and let
    a Session write through underneath a Run that is still saving -- which
    is precisely the promise #23 §4 was making.

    So the gate holds no lock at all. It asks the one authority that knows
    both facts -- whether a Run holds the lease and whether another write is
    inside -- and that authority answers under the lock that also decides
    admission. Two writes therefore cannot interleave, a write cannot slip
    under a Run, and a Run cannot be admitted behind a write.

    It never queues. Both operations are O(1) and non-blocking, and a
    refusal is returned the instant it is known.
    """

    def __init__(self, facade: "DashboardFacade"):
        self._facade = facade

    def submit(self, request: SubmitRequest) -> SubmitResult | None:
        """None means another write owns the gate. It never means "wait".

        A Run submit asks nothing of the gate's own slot: admission is the
        authority for Runs, and it refuses on its own terms -- with the busy
        card that says what is running. The gate only has to keep a Run from
        starting behind a write from another door.
        """
        if self._facade.mutation_in_flight():
            return None
        return self._facade.submit(request)

    def preflight_submit(self) -> SubmitResult | None:
        """Return an immediate refusal before a submit can reach slow I/O.

        This observation neither reserves admission nor owns a second busy
        state. An admissible caller must still pass through ``submit()``,
        whose Host-side reserve repeats the authoritative check and closes
        the race between this observation and the lease decision.
        """
        kind, snapshot = self._facade.admission_observe()
        if kind == "admissible":
            return None
        return SubmitResult(kind=kind, snapshot=snapshot)

    def create_session(self) -> tuple[str | None, str | None]:
        """``(session id, refusal code)`` -- exactly one of the two is set.

        The refusal comes back as the authority's own word for why the gate
        did not open, passed through rather than reinterpreted: a caller
        that has to report the reason has to report the true one, and
        "busy" is not the same thing as "closed".
        """
        return self.execute(self._facade.create_session)

    def execute(self, operation):
        # RuntimeHost retains a claim before acquisition; legacy injected facades
        # keep their existing synchronous test protocol.
        execute = getattr(self._facade, "execute_mutation", None)
        if execute is not None:
            return execute(operation)
        reason = self._facade.try_begin_mutation()
        if reason is not None:
            return None, reason
        try:
            return operation(), None
        finally:
            self._facade.end_mutation()


class DashboardApi:
    """The API surface. Stateless: the Host owns every fact it reads."""

    def __init__(
        self, *, facade: DashboardFacade, gate: "MutationGate | None" = None,
        trace_root: Path | None = None,
    ):
        self._facade = facade
        self._trace_root = trace_root
        # One gate per process, shared by every write route. Injected so a
        # test can drive two writes at once without a socket.
        self._gate = gate if gate is not None else MutationGate(facade)

    def memory_read(self, params, *, mirrors=False):
        from agent_alfred.gateway.web.memory_api import serve_memory
        return serve_memory(self._facade, params=params, mirrors=mirrors)

    def memory_action(self, body):
        from agent_alfred.gateway.web.memory_api import serve_memory
        return serve_memory(self._facade, body=body)

    def memory_page_read(self, path, params):
        from agent_alfred.gateway.web.memory_api import serve_memory_read
        return serve_memory_read(self._facade, path, params)

    def memory_page_write(self, path, body):
        from agent_alfred.gateway.web.memory_api import serve_memory_write
        return serve_memory_write(self._facade, path, body)

    # -- writes ------------------------------------------------------------

    @_map_read_errors
    def accounting_read(self, path, params):
        from agent_alfred.gateway.web.accounting_api import read

        return read(self._facade, self._trace_root, path, params)

    @_map_read_errors
    def accounting_write(self, path, body):
        from agent_alfred.gateway.web.accounting_api import write

        return write(self._facade, path, body)

    @_map_read_errors
    def run_path(self, params: dict[str, str]) -> tuple[int, Any]:
        if "run_id" not in params:
            return 400, {"code": "missing_run_id"}
        if self._trace_root is None:
            return 503, {"code": "evidence_unavailable"}
        result = self._facade.read_run_path(
            params["run_id"], trace_root=self._trace_root
        )
        return (404, {"code": "unknown_run"}) if result is None else (200, result)

    @_map_read_errors
    def run_evidence(self, params: dict[str, str]) -> tuple[int, Any]:
        if "run_id" not in params:
            return 400, {"code": "missing_run_id"}
        if self._trace_root is None:
            return 503, {"code": "evidence_unavailable"}
        accounting = None
        if params.get("snapshot_id"):
            status, accounting = self.accounting_read("/api/ops/detail", params)
            if status != 200:
                return status, accounting
        if accounting is None:
            result = self._facade.read_run_evidence(
                params["run_id"], trace_root=self._trace_root
            )
        else:
            result = self._facade.read_run_evidence(
                params["run_id"],
                trace_root=self._trace_root,
                accounting_attempts=accounting["run"]["attempts"],
            )
        if result is None:
            return 404, {"code": "unknown_run"}
        if accounting is not None:
            result["attempts"] = accounting["run"]["attempts"]
            result["accounting_snapshot"] = accounting
        return 200, result

    def connections(self) -> tuple[int, Any]:
        try:
            return 200, self._facade.connections()
        except Exception:
            return 503, {"code": "connections_unavailable"}

    def endpoint_receipt(self, params) -> tuple[int, Any]:
        from agent_alfred.runtime.model_settings import ModelSettingsError

        if set(params) not in ({"request_id"}, {"endpoint_id"}):
            return 400, {"code": "invalid_endpoint_definition", "cause": "request_id"}
        try:
            if "endpoint_id" in params:
                return 200, self._facade.endpoint_identity(params["endpoint_id"])
            return 200, self._facade.endpoint_creation_receipt(params["request_id"])
        except ModelSettingsError as exc:
            return self._endpoint_failure(exc)

    def mutate_endpoints(self, body) -> tuple[int, Any]:
        from agent_alfred.runtime.model_settings import ModelSettingsError

        try:
            payload, reason = self._gate.execute(
                lambda: self._facade.apply_endpoint_settings(body)
            )
            if reason is not None:
                return self._mutation_refusal(reason)
            return 200, payload
        except ModelSettingsError as exc:
            return self._endpoint_failure(exc)

    def _endpoint_failure(self, exc):
        status = (
            409 if exc.code in {"settings_conflict", "create_request_conflict",
                               "endpoint_readonly", "endpoint_in_use", "pin_assigned"}
            else 404 if exc.code == "unknown_endpoint"
            else 410 if exc.code == "endpoint_deleted"
            else 503 if exc.code in {
                "settings_write_failed", "configuration_not_applied",
                "settings_write_uncertain", "create_receipt_unavailable",
                "endpoint_identity_unavailable",
                "connections_unavailable",
            } else 400
        )
        return status, {
            "code": exc.code, "cause": exc.cause,
            "save_state": exc.save_state, "application_state": exc.application_state,
            **(self._facade.settings_error_details(exc.details) if exc.details else {}),
        }

    def mcp_control(self, body):
        result = self._facade.mcp_control(body)
        if isinstance(result.get("error"), dict):
            code = result["error"]["code"]
            if code in ("admission_failed", "recording_unavailable"):
                return 503, {"code": code}
            if code in ("invalid_input", "invalid_server", "configuration_invalid"):
                return 400, {"code": code}
            return 409, {"code": code}
        return (202 if result["status"] == "running" else 200), result

    def mcp_operation(self, params):
        result = self._facade.mcp_operation(params.get("operation_id", ""))
        return (404 if isinstance(result.get("error"), dict) else 200), result

    def models(self, params: dict[str, str]) -> tuple[int, Any]:
        expand = params.get("expand")
        refresh = params.get("refresh") == "1"
        return 200, self._facade.models(expand=expand, refresh=refresh)

    def routing_statistics(self, window="7d", *, cancelled=None):
        from agent_alfred.routing_statistics.service import StatisticsError

        try:
            return 200, self._facade.routing_statistics(window, cancelled=cancelled)
        except StatisticsError as exc:
            from agent_alfred.resource_rollback import raise_if_rollback_pending

            raise_if_rollback_pending(exc)
            return exc.status, {"code": exc.code}

    def behaviour(self):
        return 200, self._facade.behaviour()

    def workflow_topology(self, params):
        workflow = params.get("workflow")
        if workflow not in {"message_routing", "manual_aggregation"}:
            return 400, {"code": "unknown_workflow"}
        try:
            return 200, self._facade.workflow_topology(workflow)
        except Exception:
            # No exception details, runtime body or credentials cross this seam.
            return 503, {"code": "topology_read_failed"}

    def mutate_behaviour(self, body):
        from agent_alfred.runtime.behaviour import BehaviourError

        try:
            payload, reason = self._gate.execute(
                lambda: self._facade.apply_behaviour(body)
            )
            if reason is not None:
                return self._mutation_refusal(reason)
            return 200, payload
        except BehaviourError as exc:
            status = (
                409
                if exc.code == "settings_conflict"
                else (503 if exc.code == "settings_write_failed" else 400)
            )
            return status, dict(
                code=exc.code, cause=exc.cause, backup_path=exc.backup_path
            )

    def mutate_settings(self, body: dict[str, Any]) -> tuple[int, Any]:
        from agent_alfred.runtime.model_settings import ModelSettingsError

        try:
            payload, reason = self._gate.execute(
                lambda: self._facade.apply_settings(body)
            )
            if reason is not None:
                return self._mutation_refusal(reason)
            return 200, payload
        except ModelSettingsError as exc:
            status, payload = self._endpoint_failure(exc)
            if exc.code not in {
                "settings_write_failed", "configuration_not_applied",
                "settings_write_uncertain",
            }:
                payload = {"code": exc.code}
                if exc.cause is not None:
                    payload["cause"] = exc.cause
            return status, payload

    @staticmethod
    def _mutation_refusal(reason):
        status = 503 if reason in {"recording_unavailable", "admission_failed"} else 409
        return status, {"code": reason}

    def reread_env(self) -> tuple[int, Any]:
        from agent_alfred.runtime.model_settings import ModelSettingsError
        def read():
            self._facade.reread_dotenv()
            return self._facade.connections()

        try:
            payload, reason = self._gate.execute(read)
            if reason is not None:
                return self._mutation_refusal(reason)
            return 200, payload
        except ModelSettingsError as exc:
            return self._endpoint_failure(exc)
        except RuntimeError as exc:
            code = str(exc)
            return 400, {
                "code": code
                if code in ("dotenv_unavailable", "dotenv_reload_failed")
                else "dotenv_reload_failed"
            }

    def probe_auth(self, body: dict[str, Any]) -> tuple[int, Any]:
        from agent_alfred.auth_probe import AuthProbeRefused

        if set(body) - {"endpoint_id"}:
            return 400, {"code": "unexpected_fields"}
        endpoint_id = body.get("endpoint_id")
        if type(endpoint_id) is not str or not endpoint_id:
            return 400, {"code": "invalid_endpoint"}

        def probe():
            self._facade.probe_auth(endpoint_id)
            return self._facade.connections()

        try:
            payload, reason = self._gate.execute(probe)
            if reason is not None:
                return self._mutation_refusal(reason)
            return 200, payload
        except AuthProbeRefused as exc:
            return exc.status, {"code": exc.code}

    def create_session(self) -> CreateSessionResult:
        # The id is minted by the server and never taken from the client: a
        # Session is not a label the caller gets to choose, and letting it
        # pick would let two Sessions collide into one.
        session_id, reason = self._gate.create_session()
        if session_id is None:
            # A held gate is a short-lived conflict; shutdown or a recording
            # failure has permanently closed admission for this Host.
            # Preserve the authority's code and distinguish those two facts.
            status = (
                503 if reason in {"recording_unavailable", "admission_failed"} else 409
            )
            return CreateSessionResult(status=status, code=reason)
        return CreateSessionResult(status=201, session_id=session_id)

    def submit(self, body: dict[str, Any]) -> SubmitOutcome:
        message = body.get("message")
        if not isinstance(message, str) or not message.strip():
            return SubmitOutcome(status=400, code="empty_message")
        purpose = body.get("purpose", "chat")
        if purpose not in PURPOSES:
            return SubmitOutcome(status=400, code="unknown_purpose")
        if purpose == "consolidation":
            return SubmitOutcome(status=400, code="unsupported_purpose")
        session_id = body.get("session_id")
        # A Web chat names its Session (#28). Absent -- the key missing or
        # JSON null -- is refused here, at this boundary, before the gate:
        # admission's own fallback for a Session-less chat exists for the
        # non-Web origins, and letting a Web request reach it would create a
        # Session behind the caller's back. ``is None`` is the test, never
        # truthiness: a historic Session id may be the empty string.
        if purpose in ("chat", "aggregation") and session_id is None:
            return SubmitOutcome(status=400, code="missing_session_id")
        if session_id is not None and not isinstance(session_id, str):
            return SubmitOutcome(status=400, code="bad_session_id")
        if purpose not in ("chat", "aggregation") and session_id is not None:
            return SubmitOutcome(status=400, code="unexpected_session_id")
        aggregation = None
        if purpose == "aggregation":
            from agent_alfred.aggregation import AggregationRequest
            try:
                aggregation = AggregationRequest(session_id, message,
                    body.get("keywords"), body.get("sources"))
            except (ValueError, TypeError) as error:
                return SubmitOutcome(status=400, code=str(error))
        endpoint_id = body.get("endpoint_id")
        model_id = body.get("model_id")
        if purpose == "inference_probe":
            if (
                type(endpoint_id) is not str
                or not endpoint_id
                or type(model_id) is not str
                or not model_id
            ):
                return SubmitOutcome(status=400, code="invalid_probe_target")
        else:
            endpoint_id = None
            model_id = None
        refusal = self._gate.preflight_submit()
        if refusal is not None:
            return self._outcome(refusal)
        if session_id is not None:
            try:
                exists = self._facade.session_exists(session_id)
            except RecordingUnavailable:
                return SubmitOutcome(status=503, code="recording_unavailable")
            if not exists:
                return SubmitOutcome(status=404, code="unknown_session")

        result = self._gate.submit(
            SubmitRequest(
                message=message,
                purpose=purpose,
                session_id=session_id,
                gateway="web",
                entry_surface_id="behaviour" if aggregation else "mainbar",
                aggregation=aggregation,
                wait_for_result=False,
                endpoint_id=endpoint_id,
                model_id=model_id,
            )
        )
        if result is None:
            # Another write is inside the gate. A conflict, answered at
            # once: nothing in this process is unavailable.
            return SubmitOutcome(status=409, code="mutation_in_flight")
        return self._outcome(result)

    def _outcome(self, result: SubmitResult) -> SubmitOutcome:
        """Map the coordinator's answer onto the four decided HTTP shapes.

        202 is reached only through ``kind == "accepted"``, which the
        admission path sets after the lease was reserved, the accepted
        transaction committed and the work item was handed to the single
        execution thread. A handoff failure is distinct from an earlier
        internal admission failure: it closes the committed Run and reports
        service unavailability without exposing its unreachable run id.
        """
        if result.kind == "accepted":
            return SubmitOutcome(
                status=202, run_id=result.run_id, session_id=result.session_id
            )
        if result.kind == "model_unsupported":
            return SubmitOutcome(status=409, code="model_unsupported")
        if result.kind == "endpoint_unconfigured":
            return SubmitOutcome(status=409, code="endpoint_unconfigured")
        if result.kind == "invalid_probe_target":
            return SubmitOutcome(status=400, code="invalid_probe_target")
        if result.kind == "handoff_failed":
            # The committed Run is unreachable, including through a busy-card
            # navigation target. Return before consulting a failed-recording
            # snapshot, which still carries that Run for local recovery.
            return SubmitOutcome(status=503, code="admission_failed")
        snapshot = result.snapshot or self._facade.snapshot()
        busy = busy_summary_from(snapshot)
        if result.kind == "run_in_progress":
            # Includes recording_pending: the Run still holds the lease until
            # its recording settles, and the card says so ("saving") instead
            # of showing a phase that has already ended.
            return SubmitOutcome(status=409, code="run_in_progress", busy=busy)
        if result.kind == "recording_unavailable":
            # Only ever returned once the coordinator has actually reached
            # recording_failed -- the state lands before the answer does.
            return SubmitOutcome(status=503, code="recording_unavailable", busy=busy)
        if result.kind == "mutation_in_flight":
            # The same conflict the gate reports, reached through admission
            # because the write arrived between the gate's question and the
            # reserve. One code for one fact, whichever door saw it first.
            return SubmitOutcome(status=409, code="mutation_in_flight", busy=busy)
        return SubmitOutcome(status=500, code="admission_failed", busy=busy)

    # -- reads -------------------------------------------------------------

    def _read_context(self, params):
        identity = params.get("process_instance_id")
        if (
            identity is not None
            and identity != self._facade.snapshot().process_instance_id
        ):
            return 409, {"code": "process_context_expired"}
        return None

    def _observed(self, params, payload):
        if "process_instance_id" in params:
            return {**payload, **self._facade.read_observation()}
        return payload

    def shared_read(self, path, params, *, cancelled=None):
        from agent_alfred.gateway.web.shared_reads import read

        return read(self._facade, path, params, cancelled=cancelled)

    @_map_read_errors
    def session_inbox(self, params: dict[str, str]) -> tuple[int, Any]:
        limit = _page_size(params, "limit")
        return 200, _inbox_payload(
            self._facade.list_sessions(limit=limit, cursor=params.get("cursor"))
        )

    @_map_read_errors
    def session_messages(
        self, session_id: str, params: dict[str, str]
    ) -> tuple[int, Any]:
        page_size = _page_size(params, "page_size")
        try:
            page = self._facade.open_session(
                session_id, page_size=page_size, cursor=params.get("cursor")
            )
        except SessionNotFound:
            return 404, {"code": "unknown_session"}
        return 200, _messages_payload(page)

    @_map_read_errors
    def runs_page(self, params: dict[str, str]) -> tuple[int, Any]:
        context_error = self._read_context(params)
        if context_error:
            return context_error
        filter_name = params.get("filter", "all")
        if filter_name not in RUN_FILTERS:
            return 400, {"code": "unknown_filter"}
        limit = _page_size(params, "limit")
        return 200, self._observed(params, _runs_payload(
            self._facade.list_runs(
                filter=filter_name, limit=limit, cursor=params.get("cursor")
            )
        ))

    @_map_read_errors
    def locate_run(self, run_id: str, params: dict[str, str]) -> tuple[int, Any]:
        limit = _page_size(params, "limit")
        context_error = self._read_context(params)
        if context_error:
            return context_error
        if "filter" in params and params["filter"] not in RUN_FILTERS:
            return 400, {"code": "unknown_filter"}
        try:
            page = self._facade.locate_run(
                run_id,
                limit=limit,
                **({"filter": params["filter"]} if "filter" in params else {}),
            )
        except runs.SourceFilterMismatch:
            return 409, {"code": "source_filter_mismatch"}
        if page is None:
            return 404, {"code": "unknown_run"}
        payload = _runs_payload(page)
        payload["target"] = {
            "anchor": run_id,
            "run_id": run_id,
            "placement": "pinned"
            if page.non_terminal is not None and page.non_terminal.run_id == run_id
            else "page",
        }
        return 200, self._observed(params, payload)

    @_map_read_errors
    def session_runs(self, params: dict[str, str]) -> tuple[int, Any]:
        # Same rule as the other Session-scoped reads: the Session is named
        # by the query parameter, verbatim, and only its absence is a bad
        # request -- the empty string is a value the database may hold.
        context_error = self._read_context(params)
        if context_error:
            return context_error
        session_id = params.get("session_id")
        if session_id is None:
            return 400, {"code": "missing_session_id"}
        limit = _page_size(params, "limit")
        try:
            page = self._facade.list_session_chat_runs(
                session_id=session_id, limit=limit, cursor=params.get("cursor")
            )
        except SessionNotFound:
            return 404, {"code": "unknown_session"}
        return 200, self._observed(params, _session_runs_payload(page))

    def recover_reply(self, params: dict[str, str]) -> tuple[int, Any]:
        """GET /api/reply: identity plus full text, never a recording receipt.

        409 asks the caller to synchronize with the new process. 503 permits
        a later content read without changing Run or recording state. Missing
        identity fields are 400; empty opaque Session/Run IDs remain values.
        """
        for field in ("process_instance_id", "session_id", "run_id"):
            if field not in params:
                return 400, {"code": f"missing_{field}"}
        try:
            reply = self._facade.recover_reply(
                process_instance_id=params["process_instance_id"],
                session_id=params["session_id"],
                run_id=params["run_id"],
            )
        except ReplyContextExpired:
            return 409, {"code": "reply_context_expired"}
        except ReplyWithheld:
            return 503, {
                "code": "reply_withheld",
                "reply_disposition": "reply_withheld",
            }
        except ReplyUnavailable:
            return 503, {"code": "reply_unavailable"}
        return 200, {
            "process_instance_id": reply.process_instance_id,
            "session_id": reply.session_id,
            "run_id": reply.run_id,
            "reply_text": reply.reply_text,
            **(
                {"reply_disposition": reply.reply_disposition}
                if reply.reply_disposition
                else {}
            ),
            **({"skill_notice": reply.skill_notice} if reply.skill_notice else {}),
        }

    @_map_read_errors
    def mainbar(self, params: dict[str, str]) -> tuple[int, Any]:
        # The MainBar answers one Session, named by the query parameter like
        # the messages read: absent and empty are different facts, and only
        # a missing parameter is a bad request.
        session_id = params.get("session_id")
        if session_id is None:
            return 400, {"code": "missing_session_id"}
        limit = _page_size(params, "limit")
        try:
            page = self._facade.mainbar_pairs(
                session_id=session_id, limit=limit, cursor=params.get("cursor")
            )
        except SessionNotFound:
            return 404, {"code": "unknown_session"}
        return 200, _mainbar_payload(page)


def _page_size(params: dict[str, str], key: str) -> int:
    """A bounded ASCII-decimal page size, clamped rather than trusted.

    An unclamped limit is a denial of service with one query parameter, and
    a non-numeric one is a client bug that must not become a 500. Compare the
    normalized text with the maximum before conversion so an arbitrarily long
    query never reaches Python's process-wide integer digit limit.
    """
    raw = params.get(key)
    if raw is None:
        return DEFAULT_PAGE_SIZE
    if not raw or any(character < "0" or character > "9" for character in raw):
        return DEFAULT_PAGE_SIZE
    normalized = raw.lstrip("0")
    if not normalized:
        return 1
    maximum = str(MAX_PAGE_SIZE)
    if len(normalized) > len(maximum) or (
        len(normalized) == len(maximum) and normalized > maximum
    ):
        return MAX_PAGE_SIZE
    return int(normalized)


def _inbox_payload(page: SessionInboxPage) -> dict[str, Any]:
    def summary_json(summary):
        return {
            "session_id": summary.session_id,
            "created_at": summary.created_at,
            "activity_revision": summary.activity_revision,
            "title": summary.title,
        }

    return {
        "sessions": [summary_json(summary) for summary in page.sessions],
        "non_terminal": (
            None if page.non_terminal is None else summary_json(page.non_terminal)
        ),
        "next_cursor": page.next_cursor,
    }


def _messages_payload(page: SessionMessagesPage) -> dict[str, Any]:
    return {
        "session_id": page.session_id,
        "title": page.title,
        "messages": [
            {
                "role": message.role,
                "blocks": [_block_json(block) for block in message.blocks],
                "source": message.source,
                "created_at": message.created_at,
                # Null for historic rows, and that is the point: a message
                # with no Run is never dressed up as one that had one.
                "run_id": message.run_id,
                "message_anchor": message.message_anchor,
            }
            for message in page.messages
        ],
        "next_cursor": page.next_cursor,
        "runs_pending": page.runs_pending,
    }


def _block_json(block) -> dict[str, Any]:
    from agent_alfred.messages import (
        TextBlock,
        ThinkingBlock,
        ToolCallBlock,
        ToolResultBlock,
    )

    # MainBar and the session view render text only; every other block is
    # reported as a type and a count, never as its contents (#30).
    if isinstance(block, TextBlock):
        return {"type": "text", "text": block.text}
    if isinstance(block, ThinkingBlock):
        return {"type": "thinking"}
    if isinstance(block, ToolCallBlock):
        return {"type": "tool_call"}
    if isinstance(block, ToolResultBlock):
        return {"type": "tool_result", "count": len(block.content)}
    return {"type": type(block).__name__}


def _runs_payload(page) -> dict[str, Any]:
    return {
        "filter": page.filter,
        "runs": [_run_json(run) for run in page.runs],
        # Deliberately outside ``runs``: the client pins it and folds it away
        # by run_id. A non-terminal Run keeps taking new revisions, so paging
        # over it would show it twice.
        "non_terminal": (
            None if page.non_terminal is None else _run_json(page.non_terminal)
        ),
        "next_cursor": page.next_cursor,
    }


def _run_json(run) -> dict[str, Any]:
    return {
        "run_id": run.run_id,
        # Purpose is display text on this HTTP surface. Escaping at the server
        # edge keeps future, unknown values visible without delegating markup
        # safety to every browser renderer; today's closed values are unchanged.
        "purpose": escape(run.purpose, quote=True),
        "filter": run.filter,
        "purpose_known": run.purpose_known,
        "admission_state": run.admission_state,
        "admission_label": {
            "pending": "准入处理中",
            "admitted": "已获准",
            "rejected": "未获准",
            "unconfirmed": "准入未确认",
        }[run.admission_state],
        "session_id": run.session_id,
        "gateway": run.gateway,
        "entry_surface_id": run.entry_surface_id,
        "prompt_preview": run.prompt_preview,
        "phase": run.phase,
        "outcome": run.outcome,
        "accepted_at": run.accepted_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "activity_revision": run.activity_revision,
        "recording_state": run.recording_state,
        "recording_source": run.recording_source,
        "aggregation": run.aggregation,
        **(
            {"state_revision": run.state_revision}
            if run.state_revision is not None
            else {}
        ),
    }


def _mainbar_payload(page) -> dict[str, Any]:
    return {
        "items": [_mainbar_item_json(item) for item in page.items],
        "next_cursor": page.next_cursor,
        "runs_pending": page.runs_pending,
    }


def _mainbar_item_json(item) -> dict[str, Any]:
    if isinstance(item, runs.MainBarRunPair):
        return {
            "type": "run_pair",
            "message_anchor": item.message_anchor,
            **({"aggregation": item.aggregation} if item.aggregation else {}),
            **({"reply_disposition": "no_reply"} if item.no_reply else {}),
            **({"skill_notice": item.skill_notice} if item.skill_notice else {}),
            "run_id": item.run_id,
            "activity_revision": item.activity_revision,
            "session_id": item.session_id,
            "created_at": item.created_at,
            "user": (
                None
                if item.user_message is None
                else [_block_json(block) for block in item.user_message.blocks]
            ),
            "assistant": (
                None
                if item.assistant_message is None
                else [_block_json(block) for block in item.assistant_message.blocks]
            ),
        }
    if not isinstance(item, runs.MainBarHistoricMessage):
        raise TypeError(f"unknown MainBar item: {type(item).__name__}")
    return {
        "type": "historic_message",
        "message_anchor": item.message_anchor,
        "run_id": item.run_id,
        "role": item.message.role,
        "blocks": [_block_json(block) for block in item.message.blocks],
        "source": item.source,
        "created_at": item.created_at,
    }


def _session_runs_payload(page) -> dict[str, Any]:
    return {
        "session_id": page.session_id,
        "runs": [
            {
                "run_id": run.run_id,
                "gateway": run.gateway,
                "phase": run.phase,
                "outcome": run.outcome,
                "accepted_at": run.accepted_at,
                "started_at": run.started_at,
                "finished_at": run.finished_at,
                "activity_revision": run.activity_revision,
                "reply_preview": run.reply_preview,
                "reply_source": run.reply_source,
                **{
                    key: _run_json(run)[key]
                    for key in (
                        "purpose",
                        "purpose_known",
                        "filter",
                        "session_id",
                        "entry_surface_id",
                        "prompt_preview",
                        "admission_state",
                        "recording_state",
                        "recording_source",
                        "aggregation",
                    )
                },
                **(
                    {"state_revision": run.state_revision}
                    if run.state_revision is not None
                    else {}
                ),
            }
            for run in page.runs
        ],
        "next_cursor": page.next_cursor,
    }
