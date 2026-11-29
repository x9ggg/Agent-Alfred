"""Execution source boundary. No production trust adapter is installed."""

from typing import Protocol

from agent_alfred.p2.proposal import (
    proposal as proposal,
)
from agent_alfred.p2.proposal import (
    validate_proposal_shape as validate_proposal_shape,
)


class AuthorityDispatch(Protocol):
    """The worker's bounded broker surface; no reserve or send ticket escapes."""

    def submit_job(self, proposal_ref): ...

    def invoke(self, job_id, role, attempt_id, request_descriptor): ...

    def finish(self, job_id, role): ...

    def status(self, job_id): ...


class UnconfiguredAuthority:
    """Production remains closed until a separately deployed trusted broker exists."""

    def submit_job(self, proposal_ref):
        raise ValueError("approval_source_unverifiable")

    def invoke(self, job_id, role, attempt_id, request_descriptor):
        raise ValueError("approval_source_unverifiable")

    def finish(self, job_id, role):
        raise ValueError("approval_source_unverifiable")

    def status(self, job_id):
        raise ValueError("approval_source_unverifiable")


def require_source(batch, *, store=None):
    """Local declarations, hashes and simulation issuers cannot authorize online IO."""
    if batch.get("simulation") is not True:
        UnconfiguredAuthority().submit_job(None)
    from .authorization_history import assess

    try:
        status = assess(batch, store=store)
    except OSError, ValueError:
        raise ValueError("authorization_ancestry_unverifiable") from None
    if status["validity"] == "INVALID":
        raise ValueError("execution_authorization_invalid")
    if "authorization_registry_unverifiable" in status["blockers"]:
        raise ValueError("authorization_registry_unverifiable")
    if batch.get("parent"):
        raise ValueError("authorization_ancestry_unverifiable")


def admit_simulation(batch, session, transport, store, operation):
    """Admit one bound operation; budget clients own the restricted transport."""
    import httpx2 as httpx

    from .simulation_authority import SimulationSession

    require_source(batch, store=store)
    if (
        type(session) is not SimulationSession
        or type(transport) is not httpx.MockTransport
    ):
        raise ValueError("simulation_mock_transport_required")
    if store is None:
        raise ValueError("candidate_and_store_required")
    session.bind(batch, operation=operation, output_scope=store.root)
