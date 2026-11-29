"""Run the accepted work item on the single execution thread.

Execution touches the Host only through an :class:`ExecutionCoordinator` seam
(the running transition) plus the collaborators it is constructed with: the
clock, settings, redactor, assistant, event fan-out, the shared
:class:`~agent_alfred.runtime.recording.RecordingStore` database seam, the
recorder that settles the run, and the work queue. It never reads or writes
the Host's private state.
"""

from __future__ import annotations

import json
import queue
from dataclasses import replace
from typing import Protocol

from agent_alfred import schema
from agent_alfred.clock import Clock, format_instant
from agent_alfred.events import (
    EventEnvelope,
    EventPayload,
    FanOutSink,
    RunStarted,
    SequencedEvent,
    StepFinished,
    StepStarted,
)
from agent_alfred.loop.assistant import Assistant, AssistantEvents
from agent_alfred.loop.budget import RunBudget
from agent_alfred.messages import (
    Message,
    TextBlock,
    blocks_from_jsonable,
    text_message,
)
from agent_alfred.model import ModelClient, ModelRef, ModelRequest, ModelResult
from agent_alfred.outcomes import RunOutcome
from agent_alfred.redact import Redactor
from agent_alfred.runtime.memory import RunMemory
from agent_alfred.runtime.recording import RecordingStore, RunRecorder
from agent_alfred.runtime.snapshot import ActiveRunSummary
from agent_alfred.runtime.telemetry import AttemptObservationFailed
from agent_alfred.runtime.work import WorkItem
from agent_alfred.settings import CONTROLLED_FAILURE_TEXT, Settings
from agent_alfred.support_overrides import SupportRecorder


class ExecutionCoordinator(Protocol):
    """The execution-lifecycle transitions owned by the coordinator."""

    def execution_mark_running(
        self, started_at: str
    ) -> ActiveRunSummary | None: ...

    def execution_publish_step_started(
        self,
        fanout: FanOutSink,
        payload: StepStarted,
        envelope: EventEnvelope | None,
    ) -> SequencedEvent: ...

    def execution_mark_stopping(self) -> None:
        """Close admission before a control exception releases its lease."""


class _ExecutionEvents:
    """Publish Steps through the Host-owned visibility boundary.

    The FanOut remains the publication authority for domain events.  Only
    ``step.started`` advances the bounded active-Run snapshot at the same
    visibility boundary as its FanOut commit. All other events pass through
    unchanged.
    """

    def __init__(
        self, fanout: FanOutSink, coordinator: ExecutionCoordinator
    ) -> None:
        self._fanout = fanout
        self._coordinator = coordinator

    def emit(
        self, payload: EventPayload, envelope: EventEnvelope | None = None
    ) -> SequencedEvent:
        if isinstance(payload, StepStarted):
            return self._coordinator.execution_publish_step_started(
                self._fanout, payload, envelope
            )
        return self._fanout.emit(payload, envelope)

    def bind_origin(self, envelope: EventEnvelope | None) -> None:
        self._fanout.bind_origin(envelope)


# Process-control exceptions that keep unwinding after the Run is settled.
#
# SystemExit is the only one: it means the interpreter is going away, so
# nothing after it will ever run and hiding it would be a lie. It is re-raised
# from a finally-safe position -- the settle has already happened -- and the
# Host records that it has no execution thread left.
#
# KeyboardInterrupt is deliberately not in this set. Python delivers SIGINT
# to the main thread only, so a KeyboardInterrupt arriving here was raised by
# code, not by the user's Ctrl-C; cancelling the one execution thread over it
# would leave the Host silently unable to serve. It settles the Run as
# interrupted -- the outcome the index can prove -- and the Run's terminal
# state, not the exception's propagation, is what records it.
_CONTROL_EXCEPTIONS = (SystemExit,)


class AttemptLedger:
    """The Run's own record of every ModelResult the loop really produced.

    The Run settles from this rather than from the loop's return value. A
    BaseException escaping the loop takes the return value with it, and the
    Attempts behind it were real network round-trips that were really
    billed -- losing them would understate the Run's cost. It wraps the outer
    edge of the client chain, so one entry is one Step; the retries and the
    streaming fallback a Step spent are already inside ``ModelResult.attempts``.
    """

    def __init__(
        self, client: ModelClient, observe=None, records=None, conversation_id=None,
    ):
        self._observe = observe
        self._records = records
        self._client = client
        self._conversation_id = conversation_id
        self.model_results: tuple[ModelResult, ...] = ()

    def respond(
        self,
        request: ModelRequest,
        *,
        events: AssistantEvents | None = None,
        deadline: float | None = None,
    ) -> ModelResult:
        from agent_alfred.model import ModelCallInterrupted

        if self._conversation_id is not None:
            request = replace(request, conversation_id=self._conversation_id)
        failure = None
        try:
            result = self._client.respond(request, events=events, deadline=deadline)
        except ModelCallInterrupted as interrupted:
            result = interrupted.result
            failure = interrupted.cause
        try:
            result = self._record(result, request, events)
        except BaseException as observation:
            if failure is None:
                raise
            # Bookkeeping is fatal, but may not override pending process control.
            if isinstance(failure, (KeyboardInterrupt, SystemExit, GeneratorExit)):
                primary, secondary = failure, observation
            else:
                primary, secondary = observation, failure
            if primary is not secondary:
                # These failures arose in separate exception scopes. Preserve
                # their causes and append the old context without making a cycle.
                previous = primary.__context__
                tail = secondary
                seen = {id(primary), id(secondary)}
                while tail.__context__ is not None:
                    if id(tail.__context__) in seen:
                        break
                    tail = tail.__context__
                    seen.add(id(tail))
                tail.__context__ = (
                    previous if previous is not None and id(previous) not in seen
                    else None
                )
                primary.__context__ = secondary
            failure = primary
        if failure is not None:
            # Unwind outside the carrier's handler: preserve the original cause
            # chain rather than introducing a cycle through the carrier.
            raise failure
        return result

    def _record(self, result, request, events):
        result = replace(result, attempts=tuple(
            replace(attempt, model=request.model) for attempt in result.attempts
        ))
        self.model_results += (result,)
        if self._records is not None:
            self._records.append(result)
        if self._observe is not None:
            try:
                self._observe(result, events)
            except Exception as exc:
                raise AttemptObservationFailed(exc) from exc
        return result


class RunExecutor:
    def __init__(
        self,
        *,
        clock: Clock,
        settings: Settings,
        redactor: Redactor,
        assistant: Assistant,
        fanout: FanOutSink,
        store: RecordingStore,
        recorder: RunRecorder,
        coordinator: ExecutionCoordinator,
        work_queue: "queue.Queue[WorkItem | None]",
        support_recorder: SupportRecorder | None = None,
        memory_service=None,
        factory=None,
        tools=None,
        file_tools=None,
        persona_tools=None,
        skill_tools=None,
        chat_graph_factory=None,
        routing_fallback_checkpoint=None,
        aggregation_graph=None,
        aggregation_tools=None,
        aggregation_before_send=None,
    ):
        self._aggregation_before_send = aggregation_before_send
        self._aggregation_graph = aggregation_graph
        self._aggregation_tools = aggregation_tools
        self._chat_graph_factory = chat_graph_factory
        self._routing_fallback_checkpoint = routing_fallback_checkpoint
        self._memory_service = memory_service
        self._skill_tools = skill_tools
        self._persona_tools = persona_tools
        self._file_tools = file_tools
        self._tools = tools
        self._factory = factory
        self._support_recorder = support_recorder
        self._clock = clock
        self._settings = settings
        self._redactor = redactor
        self._assistant = assistant
        self._fanout = fanout
        self._store = store
        self._recorder = recorder
        self._coordinator = coordinator
        self._work_queue = work_queue
        self._events: AssistantEvents = _ExecutionEvents(fanout, coordinator)
        self._stopped_by: BaseException | None = None

    @property
    def stopped_by(self) -> BaseException | None:
        """The control exception that unwound the execution thread, if any.

        A Run that died this way was already settled; what is left is the
        fact that this Host has no thread left to execute anything, which
        admission needs in order to answer honestly instead of accepting
        Runs into a queue nobody drains.
        """
        return self._stopped_by

    def run_loop(self) -> None:
        try:
            while True:
                item = self._work_queue.get()
                if item is None:
                    return
                self.execute(item)
        except BaseException as exc:  # noqa: BLE001 - recorded, then re-raised
            self._stopped_by = exc
            raise

    def execute(self, item: WorkItem) -> None:
        outcome: RunOutcome = "interrupted"
        reply: Message | None = None
        error: str | None = None
        step_count = 0
        duration_ms = 0
        all_results = []
        fallback_start = None
        # A Session spans Runs and process restarts. Sessionless system Runs
        # get their own namespace; Step/Attempt identities never split it.
        conversation_id = (
            "session:" + item.session_id
            if item.session_id is not None
            else "run:" + item.run_id
        )
        ledger = AttemptLedger(
            item.client,
            lambda result, events: (
                self._support_recorder.observe(
                    item.snapshot, item.run_id, result, events
                )
                if self._support_recorder is not None
                else None
            ),
            records=all_results,
            conversation_id=conversation_id,
        )

        def gate_ledger(client, snapshot):
            wrapped = AttemptLedger(
                client,
                lambda result, events: (
                    self._support_recorder.observe(
                        snapshot, item.run_id, result, events
                    )
                    if self._support_recorder is not None
                    else None
                ),
                records=all_results,
                conversation_id=conversation_id,
            )
            return wrapped

        budget = RunBudget(
            1
            if item.request.purpose == "consolidation"
            else self._settings.max_steps
        )
        try:
            # The clock is an injected collaborator and therefore belongs
            # inside the same terminal ownership scope as every later Run
            # step.  A BaseException here must still reach ``settle``.
            run_started = self._clock.monotonic()
            overall_abs = (
                None
                if item.snapshot.overall_deadline_s is None
                else run_started + item.snapshot.overall_deadline_s
            )
            if self._file_tools is not None:
                self._file_tools.set_run_deadline(
                    run_started
                    + (
                        item.snapshot.overall_deadline_s
                        if item.snapshot.overall_deadline_s is not None
                        else 30.0
                    )
                )
            started_at = format_instant(self._clock.wall_utc())
            with self._store.transaction() as conn:
                revision = schema.allocate_activity_revision(conn)
                schema.update_run_phase(
                    conn,
                    run_id=item.run_id,
                    from_phase="accepted",
                    to_phase="running",
                    activity_revision=revision,
                    started_at=started_at,
                    session_id=item.session_id,
                )
                conn.commit()
            self._coordinator.execution_mark_running(started_at)
            envelope = EventEnvelope(
                ts=self._clock.monotonic(),
                run_id=item.run_id,
                session_id=item.session_id,
                step_index=None,
                attempt_id=None,
                node_id=None,
                source=item.request.gateway,
            )
            if item.request.purpose in (
                "inference_probe",
                "consolidation",
                "aggregation",
            ):
                working_memory: tuple[Message, ...] = ()
                working_groups = ()
                history_exclusions = {}
            else:
                working_memory, working_groups, history_exclusions = (
                    self._load_working_memory(item.session_id)
                )
            self._fanout.emit(
                RunStarted(
                    user_message=text_message(
                        "user", self._redactor.redact_text(item.request.message)
                    )
                    if item.request.purpose == "chat"
                    else None,
                    working_memory_message_count=len(working_memory),
                    purpose=item.request.purpose,
                ),
                envelope,
            )
            if item.request.purpose == "chat" and self._file_tools is not None:
                command_result = self._file_tools.handle_command(
                    item.request.message, item.run_id
                )
                if command_result is None and self._skill_tools is not None:
                    command_result = self._skill_tools.handle_command(
                        item.request.message
                    )
                if command_result is not None:
                    from agent_alfred.tools import ToolFailure

                    reply = text_message(
                        "assistant",
                        "\n".join(block.text for block in command_result.content),
                    )
                    outcome = (
                        "failed"
                        if isinstance(command_result, ToolFailure)
                        else "completed"
                    )
                    error = command_result.stop_reason
                    return
            memory = None
            skills = None
            task = item.request.message
            if item.request.purpose == "chat":
                from agent_alfred.skills.selection import RunSkills

                selection = RunSkills(
                    task,
                    self._skill_tools.catalog if self._skill_tools else None,
                    item.memory_telemetry,
                    self._redactor,
                )
                task = selection.control.task
            if item.request.purpose == "chat":
                memory = RunMemory(
                    item=item,
                    clock=self._clock,
                    settings=self._settings,
                    service=self._memory_service,
                    factory=self._factory,
                    ledger_factory=gate_ledger,
                    answer_ledger=ledger,
                    events=self._events,
                    working_history_groups=working_groups,
                    recording_store=self._store,
                    history_exclusions=history_exclusions,
                    model_results=all_results,
                    task=task,
                    skills=skills,
                )
            if memory is not None and self._memory_service is not None:
                from agent_alfred.runtime.memory import (
                    InputEvidenceError,
                    memory_context,
                )

                registered = self._memory_service.forgetting.register_group(
                    item.run_id,
                    kind="run",
                    container_id=item.session_id,
                    evidence="complete",
                    evidence_id="input-tracking:" + item.run_id,
                    occurred_at=item.accepted_at,
                    context=memory_context(item),
                )
                if "error" in registered:
                    raise InputEvidenceError("input_evidence_unavailable")
            if memory is not None:
                skills = selection.prepare(
                    lambda listing, entries: memory.select_skills(
                        listing,
                        entries,
                        budget,
                        working_memory,
                        overall_abs,
                    )
                )
                memory.set_skills(skills)
            if item.request.purpose == "chat" and self._file_tools is not None:
                self._file_tools.resume_pending(item.run_id)
                self._file_tools.set_run_deadline(
                    run_started + item.snapshot.overall_deadline_s
                    if item.snapshot.overall_deadline_s is not None
                    else float("inf")
                )
            if item.request.purpose == "aggregation":
                from agent_alfred.aggregation.execution import run_aggregation

                loop_result = run_aggregation(
                    item,
                    graph=self._aggregation_graph,
                    tools=self._aggregation_tools,
                    clock=self._clock,
                    events=self._events,
                    budget=budget,
                    deadline=overall_abs,
                    ledger=ledger,
                    assistant=self._assistant,
                    service=self._memory_service,
                    store=self._store,
                    before_send=self._aggregation_before_send,
                )
            elif item.request.purpose == "consolidation":
                loop_result = self._consolidate(item, ledger, run_started, budget)
            else:
                persona = self._persona_tools.current() if self._persona_tools else None
                model = ModelRef(item.snapshot.endpoint_id, item.snapshot.model_id)
                loop_result = None
                routing = item.routing if memory is not None else None
                graph_factory = self._chat_graph_factory
                if routing is not None and (
                    routing["settings"]["status"] != "ok" or routing["graph"] is None
                ):
                    from agent_alfred.events import Notice

                    item.memory_telemetry["routing"] = dict(
                        schema_version=1,
                        settings=routing["settings"],
                        graph_error=routing.get("graph_error"),
                        classification={"status": "not_started"},
                        fallback=dict(
                            decision="allowed",
                            reason="routing_unavailable",
                            entered=False,
                            model_requests=0,
                        ),
                        reply_disposition="reply",
                    )
                    self._events.emit(
                        Notice(
                            code="routing_unavailable",
                            detail=(
                                ("reason", "routing_unavailable"),
                                ("decision", "allowed"),
                            ),
                        ),
                        envelope,
                    )
                    graph_factory = None
                elif routing is not None and routing["graph"] is not None:

                    def graph_factory(**kw):
                        return routing["graph"]

                if memory is not None and graph_factory is not None:
                    from agent_alfred.runtime.chat_graph import run_chat_graph

                    loop_result = run_chat_graph(
                        graph_factory,
                        routing=routing,
                        assistant=self._assistant,
                        client=ledger,
                        model=model,
                        item=item,
                        task=task,
                        working_memory=working_memory,
                        memory=memory,
                        skills=skills,
                        persona=persona,
                        tools=self._tools,
                        clock=self._clock,
                        events=self._events,
                        budget=budget,
                        deadline=overall_abs,
                    )
                if loop_result is None:
                    fallback_start = len(all_results)
                    from agent_alfred.events import PathStage

                    routing_facts = item.memory_telemetry.get("routing")
                    if (
                        routing_facts is None
                        and graph_factory is None
                        and memory is not None
                    ):
                        self._events.emit(
                            PathStage(
                                "bypass",
                                "disabled_by_config",
                                True,
                            ),
                            envelope,
                        )
                    if routing_facts is not None:
                        if self._routing_fallback_checkpoint is not None:
                            self._routing_fallback_checkpoint("before")
                        routing_facts["fallback"]["entered"] = True
                        stage = (
                            "fallback"
                            if item.memory_telemetry.get("graph")
                            else "bypass"
                        )
                        self._events.emit(
                            PathStage(
                                stage,
                                routing_facts["fallback"].get("reason", "graph_failed"),
                                True,
                            ),
                            envelope,
                        )
                        stats = item.memory_telemetry.get("routing_statistics")
                        if stats is not None:
                            stats[
                                "fallback" if stats["graph_entered"] else "bypass"
                            ] = True
                        if self._routing_fallback_checkpoint is not None:
                            self._routing_fallback_checkpoint("entered")
                    loop_result = self._assistant.respond(
                        task,
                        client=ledger,
                        budget=budget,
                        working_memory=working_memory,
                        model=ModelRef(
                            endpoint_id=item.snapshot.endpoint_id,
                            model_id=item.snapshot.model_id,
                        ),
                        run_id=item.run_id,
                        session_id=item.session_id,
                        events=self._events,
                        source=item.request.gateway,
                        overall_deadline_s=(
                            None
                            if item.snapshot.overall_deadline_s is None
                            else max(
                                0.0,
                                item.snapshot.overall_deadline_s
                                - (self._clock.monotonic() - run_started),
                            )
                        ),
                        memory=memory,
                        skills=skills,
                        absolute_deadline=overall_abs,
                        memory_prepared=bool(graph_factory and memory),
                        tools=self._tools if item.request.purpose == "chat" else None,
                        tool_permission=item.memory_permission,
                        tool_state=item.memory_telemetry,
                        persona=(
                            self._persona_tools.current()
                            if self._persona_tools
                            else None
                        ),
                    )
            outcome = loop_result.outcome
            reply = loop_result.reply
            error = loop_result.error
            step_count = loop_result.step_count
            duration_ms = loop_result.duration_ms
        except KeyboardInterrupt:
            # Cancellation: the index cannot prove a business outcome for
            # this Run, so it settles interrupted and the Host keeps serving.
            # The settle below runs first, in the finally.
            outcome = "interrupted"
            error = "interrupted"
            reply = None
        except _CONTROL_EXCEPTIONS as exc:
            # The process is going away. settle() runs from the finally, so
            # the Run is decided and the lease released before the unwind.
            # Publish the doomed worker first: settle opens the admission
            # lease before this frame reaches run_loop's outer exception
            # handler, and accepting in that gap strands work in its queue.
            self._coordinator.execution_mark_stopping()
            outcome = "interrupted"
            error = type(exc).__name__
            reply = None
            raise
        except Exception as exc:
            if isinstance(exc, AttemptObservationFailed):
                exc = exc.cause
            from agent_alfred.runtime.input_budget import InputLimitExceeded
            from agent_alfred.runtime.memory import (
                InputDeadlineExceeded,
                InputEvidenceError,
                InputResolutionError,
            )

            outcome = "failed"
            error = type(exc).__name__
            from agent_alfred.tools.metering import MeteringError

            if isinstance(exc, MeteringError):
                error = str(exc)
                reply = text_message(
                    "assistant",
                    "工具计量未确认，本 Run 已停止后续工具与模型。"
                    "已发生动作不会自动重放，请核验账目并修复计量存储。",
                )
            if isinstance(exc, InputLimitExceeded):
                error = "input_limit_exceeded"
                reply = text_message("assistant", str(exc))
            from agent_alfred.stream_fallback import OverallDeadlineExceeded

            if isinstance(exc, OverallDeadlineExceeded):
                error = "overall_deadline"
                reply = text_message("assistant", "运行期限已到，未发送后续请求。")
            if isinstance(exc, InputDeadlineExceeded):
                error = "input_deadline_exceeded"
                reply = text_message("assistant", "本次请求期限已到，未发送该请求。")
            if isinstance(exc, InputResolutionError):
                error = "input_resolution_unavailable"
                reply = text_message(
                    "assistant", "输入登记待恢复，本次已停止；发送状态请查看运行详情。"
                )
                item.memory_telemetry["input_resolution_error"] = error
            if isinstance(exc, InputEvidenceError):
                error = "input_evidence_unavailable"
                reply = text_message(
                    "assistant",
                    "输入来源或读取登记暂不可确认，本次已停止；"
                    "请检查存储状态后重试。已执行的动作不会自动重跑。",
                )
                item.memory_telemetry["input_evidence_error"] = error
            from agent_alfred.skills.selection import SkillPreparationError

            if isinstance(exc, SkillPreparationError):
                error = "skill_preparation_failed"
                reply = text_message("assistant", self._redactor.redact_text(str(exc)))
            if reply is None:
                reply = text_message("assistant", CONTROLLED_FAILURE_TEXT)
            del exc
        except BaseException as exc:
            # Not a control signal and not an ordinary failure: settling it as
            # interrupted states what the index can prove, and the type name
            # rides in run.finished, so nothing is swallowed. It is not
            # re-raised because killing the only execution thread over an
            # unrecognised fault would silently disable the assistant for a
            # Run that has just been recorded honestly.
            outcome = "interrupted"
            error = type(exc).__name__
            reply = None
            del exc
        finally:
            try:
                try:
                    aggregation_facts = item.memory_telemetry.get("aggregation")
                    if aggregation_facts is not None:
                        if error:
                            aggregation_facts["error"] = error
                            if isinstance(aggregation_facts.get("fallback"), dict):
                                aggregation_facts["fallback"]["reason"] = error
                        try:
                            item.memory_telemetry["aggregation"] = (
                                self._redactor.redact_jsonable(aggregation_facts)
                            )
                        except Exception:
                            item.memory_telemetry.pop("aggregation", None)
                    routing_facts = item.memory_telemetry.get("routing")
                    if routing_facts is not None:
                        fallback = routing_facts["fallback"]
                        if fallback_start is not None and fallback.get("entered"):
                            fallback["model_requests"] = sum(
                                len(r.attempts) for r in all_results[fallback_start:]
                            )
                        if (
                            error
                            and not fallback["entered"]
                            and fallback["decision"] in ("not_needed", "allowed")
                        ):
                            reason = (
                                "cancelled"
                                if outcome == "interrupted"
                                else "overall_deadline"
                                if error
                                in ("overall_deadline", "input_deadline_exceeded")
                                else "input_evidence_unavailable"
                                if error
                                in (
                                    "input_evidence_unavailable",
                                    "input_resolution_unavailable",
                                    "input_limit_exceeded",
                                )
                                else "forced_stop"
                            )
                            fallback.update(decision="blocked", reason=reason)
                            stats = item.memory_telemetry.get("routing_statistics")
                            if stats is not None:
                                stats["blocked"] = reason
                            routing_facts.setdefault("error", error)
                except Exception:
                    pass
                try:
                    if self._file_tools is not None:
                        self._file_tools.set_run_deadline(float("inf"))
                except Exception:
                    pass
                try:
                    receipts = item.memory_telemetry.pop("system_receipts", [])
                    if receipts and outcome != "interrupted":
                        blocks = () if reply is None else reply.blocks
                        reply = Message(
                            "assistant",
                            (
                                *blocks,
                                TextBlock("\n\n系统操作回执：\n" + "\n".join(receipts)),
                            ),
                        )
                except Exception:
                    pass
                try:
                    record = getattr(
                        self._coordinator, "record_connection_observation", None
                    )
                    if callable(record):
                        record(item, outcome, error)
                except Exception:
                    pass
            finally:
                # The one thing no exception may skip. run.finished, the
                # durability barrier, the database finalizer and the lease
                # release all happen inside settle(); a Run that reached this
                # point is decided, whatever brought it here.
                self._recorder.settle(
                    item,
                    outcome=outcome,
                    reply=reply,
                    error=error,
                    step_count=max(step_count, budget.used),
                    duration_ms=duration_ms,
                    model_results=tuple(all_results),
                )

    def _consolidate(self, item, ledger, run_started, budget):
        from agent_alfred.loop.assistant import LoopResult
        from agent_alfred.loop.budget import StepBudgetExceeded
        from agent_alfred.model import ModelRef
        from agent_alfred.runtime.memory import InputEvidenceError, memory_context

        started = self._clock.monotonic()
        if self._memory_service is None:
            return LoopResult(
                outcome="failed",
                reply=None,
                error="unavailable",
                step_count=0,
                duration_ms=int((self._clock.monotonic() - started) * 1000),
            )
        context = memory_context(item)
        model = ModelRef(item.snapshot.endpoint_id, item.snapshot.model_id)
        begun = self._memory_service.consolidation.begin_generation(
            item.request.message,
            context=context,
            operation_id=(
                "begin:" + item.run_id if item.request.retry_batch_id is not None
                else item.request.operation_id or ("begin:" + item.run_id)
            ),
            model=model,
            generation_run_id=item.run_id,
            retry_batch_id=item.request.retry_batch_id,
            expected_revision=item.request.expected_revision,
        )
        if begun.get("status") != "running":
            code = None
            if "error" in begun:
                code = begun["error"].get("code")
            return LoopResult(
                outcome="completed" if code is None else "failed",
                reply=None,
                error=code or begun.get("status"),
                step_count=0,
                duration_ms=int((self._clock.monotonic() - started) * 1000),
            )
        pending: list[str] = []
        completed = False
        release_error_code = "storage_write_failed"
        try:
            lease = budget.reserve_step("consolidation")
            step_started = self._clock.monotonic()
            envelope = EventEnvelope(
                ts=step_started,
                run_id=item.run_id,
                session_id=item.session_id,
                step_index=lease.step_index,
                attempt_id=None,
                node_id="consolidation",
                source=item.request.gateway,
            )
            self._events.emit(
                StepStarted(step_index=lease.step_index),
                envelope,
            )
            stop_reason = "error"
            try:
                def preflight(attempt_id, deadline):
                    self._reject_expired_consolidation_deadline(
                        deadline, run_started, item
                    )
                    memories = tuple(
                        (ref["kind"], ref["id"], ref["version"])
                        for ref in begun.get("candidate_refs") or ()
                    )
                    registered = self._memory_service.forgetting.register_read(
                        item.run_id,
                        sources=tuple(begun.get("source_run_ids") or ()),
                        memories=memories,
                        attempt_id=attempt_id,
                        purpose="consolidation",
                        context=context,
                        input_explanation={
                            "step_index": lease.step_index,
                            "attempt_id": attempt_id,
                            "purpose": "consolidation",
                        },
                        provisional=True,
                    )
                    if "error" in registered:
                        raise InputEvidenceError("input_evidence_unavailable")
                    pending.append(attempt_id)
                    token = self._memory_service.forgetting.evaluate_automatic_records(
                        memories
                    )
                    if "error" in token:
                        raise InputEvidenceError("input_evidence_unavailable")
                    if token["denied"]:
                        raise InputEvidenceError("input_sources_changed")
                    consolidation = self._memory_service.consolidation
                    if not consolidation.generation_input_is_current(
                        begun["batch_id"], begun["revision"], item.run_id
                    ):
                        raise InputEvidenceError("input_sources_changed")
                    self._reject_expired_consolidation_deadline(
                        deadline, run_started, item
                    )

                request = self._memory_service.consolidation.thaw_request(
                    begun["request"], on_attempt_preflight=preflight
                )
                deadline = None
                if item.snapshot.overall_deadline_s is not None:
                    deadline = run_started + item.snapshot.overall_deadline_s
                self._events.bind_origin(envelope)
                try:
                    result = ledger.respond(
                        request, events=self._events, deadline=deadline
                    )
                    if result.response is not None:
                        stop_reason = result.response.stop_reason
                finally:
                    self._events.bind_origin(None)
            finally:
                self._events.emit(
                    StepFinished(
                        step_index=lease.step_index,
                        stop_reason=stop_reason,
                        duration_ms=max(
                            0, int((self._clock.monotonic() - step_started) * 1000)
                        ),
                    ),
                    envelope,
                )
            self._resolve_consolidation_inputs(item, context, pending, ledger)
            finished = self._memory_service.consolidation.finish_generation(
                begun["batch_id"],
                begun["revision"],
                result.response,
                context=context,
                operation_id="finish:" + item.run_id,
            )
            error = None
            if finished.get("status") in (
                "failed",
                "invalidated",
                "awaiting_approval",
                "succeeded",
            ):
                if finished.get("status") == "failed":
                    error = (finished.get("error") or {}).get("code")
                    outcome = "failed"
                elif "error" in finished:
                    error = finished["error"].get("code")
                    outcome = "failed"
                else:
                    outcome = "completed"
                completed = True
                return LoopResult(
                    outcome=outcome,
                    reply=None,
                    error=error,
                    step_count=lease.step_index + 1,
                    duration_ms=int((self._clock.monotonic() - started) * 1000),
                )
            error = (finished.get("error") or {}).get("code") or "storage_write_failed"
            release_error_code = error
            return LoopResult(
                outcome="failed",
                reply=None,
                error=error,
                step_count=lease.step_index + 1,
                duration_ms=int((self._clock.monotonic() - started) * 1000),
            )
        except StepBudgetExceeded:
            return LoopResult(
                outcome="max_steps",
                reply=None,
                error="max_steps",
                step_count=budget.used,
                duration_ms=int((self._clock.monotonic() - started) * 1000),
            )
        finally:
            if not completed:
                self._release_consolidation_generation(
                    item,
                    context,
                    pending,
                    ledger,
                    begun,
                    error_code=release_error_code,
                )

    def _reject_expired_consolidation_deadline(self, deadline, run_started, item):
        from agent_alfred.stream_fallback import OverallDeadlineExceeded

        overall = item.snapshot.overall_deadline_s
        if overall is not None and self._clock.monotonic() >= run_started + overall:
            raise OverallDeadlineExceeded()
        if deadline is not None and self._clock.monotonic() >= deadline:
            raise OverallDeadlineExceeded()

    def _release_consolidation_generation(
        self, item, context, pending, ledger, begun, *, error_code
    ):
        import sys

        from agent_alfred.resource_rollback import dominant_error, reraise_failure

        original = sys.exception()
        cleanup = None
        try:
            self._resolve_consolidation_inputs(item, context, pending, ledger)
        except BaseException as error:
            cleanup = error
        try:
            released = self._memory_service.consolidation.fail_generation(
                begun["batch_id"],
                begun["revision"],
                context=context,
                operation_id="fail:" + item.run_id,
                error_code=error_code,
            )
            if (
                released.get("status")
                not in ("failed", "invalidated", "awaiting_approval", "succeeded")
                and "error" in released
            ):
                from agent_alfred.runtime.memory import InputResolutionError

                raise InputResolutionError(
                    released["error"].get("code") or "storage_write_failed"
                )
        except BaseException as error:
            cleanup = dominant_error(cleanup, error)
        if cleanup is not None:
            primary = dominant_error(original, cleanup)
            secondary = cleanup if primary is original else original
            reraise_failure(primary, earlier=secondary)

    def _resolve_consolidation_inputs(self, item, context, pending, ledger):
        from agent_alfred.resource_rollback import dominant_error, reraise_failure
        from agent_alfred.runtime.memory import InputResolutionError

        actual = {
            attempt.attempt_id
            for result in ledger.model_results
            for attempt in result.attempts
        }
        failure = None
        for attempt_id in tuple(pending):
            sent = attempt_id in actual
            if not sent:
                unsent = item.memory_telemetry.setdefault(
                    "input_not_sent_attempts", []
                )
                if attempt_id not in unsent:
                    unsent.append(attempt_id)
            try:
                resolved = self._memory_service.forgetting.resolve_input_registration(
                    item.run_id,
                    attempt_id,
                    sent=sent,
                    context=context,
                )
                if "error" in resolved:
                    raise InputResolutionError("input_resolution_unavailable")
            except BaseException as error:
                failure = dominant_error(failure, error)
                continue
            pending.remove(attempt_id)
        if failure is not None:
            reraise_failure(failure)

    def _load_working_memory(
        self, session_id: str | None
    ) -> tuple[tuple[Message, ...], tuple[str, ...], dict[str, int]]:
        if session_id is None:
            return (), (), {}
        excluded = {"incomplete": 0, "unsafe": 0, "round_limit": 0}
        with self._store.reading() as conn:
            rows = conn.execute(
                """SELECT r.run_id, u.content, a.content, r.telemetry
                   FROM runs r
                   JOIN agent_log u ON u.run_id = r.run_id AND u.role = 'user'
                   JOIN agent_log a ON a.run_id = r.run_id AND a.role = 'assistant'
                   WHERE r.session_id = ? AND r.purpose = 'chat'
                     AND r.phase = 'finished'
                     AND r.outcome IN ('completed', 'failed', 'max_steps')
                     AND u.session_id = r.session_id
                     AND a.session_id = r.session_id
                   ORDER BY u.id DESC""",
                (session_id,),
            ).fetchall()
            total = conn.execute(
                "SELECT COUNT(*) FROM runs WHERE session_id=? AND purpose='chat' "
                "AND phase='finished'",
                (session_id,),
            ).fetchone()[0]
            legacy = conn.execute(
                "SELECT COUNT(*) FROM agent_log WHERE session_id=? AND run_id IS NULL",
                (session_id,),
            ).fetchone()[0]
            from agent_alfred.runtime.replies import intentional_no_reply

            no_reply = sum(
                intentional_no_reply(row[0])
                for row in conn.execute(
                    "SELECT telemetry FROM runs WHERE session_id=? AND purpose='chat' "
                    "AND phase='finished' AND outcome='completed' "
                    "AND admission_state='admitted'",
                    (session_id,),
                )
            )
            excluded["incomplete"] = total - len(rows) + legacy - no_reply
            if no_reply:
                excluded["intentional_no_reply"] = no_reply
        if self._memory_service is not None:
            from agent_alfred.runtime.memory import InputEvidenceError

            evaluated = self._memory_service.forgetting.evaluate_history(
                [row[0] for row in rows], purpose="working_window"
            )
            if "error" in evaluated:
                raise InputEvidenceError("input_evidence_unavailable")
            allowed = set(evaluated["allowed"])
            excluded["unsafe"] = len(rows) - len(allowed)
            rows = [row for row in rows if row[0] in allowed]
        excluded["round_limit"] = max(
            0, len(rows) - self._settings.working_memory_rounds
        )
        rows = rows[: self._settings.working_memory_rounds]
        messages: list[Message] = []
        groups: list[str] = []
        for run_id, user, assistant, telemetry in reversed(rows):
            groups.append(run_id)
            for role, content in (("user", user), ("assistant", assistant)):
                message = Message(
                    role=role, blocks=blocks_from_jsonable(json.loads(content))
                )
                if role == "user" and telemetry:
                    from agent_alfred.messages import message_plain_text
                    from agent_alfred.skills.selection import (
                        SkillPreparationError,
                        parse_control,
                    )

                    try:
                        parsed = json.loads(telemetry)
                    except ValueError, TypeError:
                        parsed = None
                    memory = parsed.get("memory") if isinstance(parsed, dict) else None
                    recorded = (
                        memory.get("skills") if isinstance(memory, dict) else None
                    )
                    if (
                        isinstance(recorded, dict)
                        and recorded.get("control_line_applied") is True
                    ):
                        try:
                            control = parse_control(message_plain_text(message))
                        except SkillPreparationError:
                            pass
                        else:
                            message = text_message("user", control.task)
                messages.append(message)
        return tuple(messages), tuple(groups), excluded
