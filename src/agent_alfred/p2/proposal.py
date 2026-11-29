"""Unsigned execution proposal and batch binding shared by P2 and acceptance."""

import hashlib
import json
from copy import deepcopy
from os.path import abspath
from secrets import token_hex


def _digest(value):
    raw = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode()
    return hashlib.sha256(raw).hexdigest()


def binding(batch):
    value = {
        "batch_id": batch["batch_id"],
        "phase": batch["phase"],
        "candidate_id": batch["candidate_id"],
        "cases": _digest(batch["cases"]),
        "profiles": _digest(batch["profiles"]),
        "judge_profile": _digest(batch.get("judge_profile")),
        "rubric": _digest(batch["rubric"]),
    }

    if batch["schema_version"] in (3, 4):
        value.update(
            {
                key: _digest(batch.get(key))
                for key in (
                    "semantic_rubric",
                    "review_policy",
                    "aggregation_policy",
                    "seen_families",
                )
            }
        )
    if batch["schema_version"] == 4:
        value.update(
            {
                k: _digest(batch[k])
                for k in (
                    "manifest",
                    "seen_materials",
                    "judge_tests",
                    "summaries",
                    "user_decisions",
                )
            }
        )
    return value


def proposal(batch, *, output_scope, operations, nonce=None, fee_terms=None):
    """Describe an unsigned request; never copy executor-filled consent fields."""
    if not output_scope:
        raise ValueError("invalid_proposal_scope")
    if (
        not operations
        or set(operations) - {"product", "judge"}
        or len(set(operations)) != len(operations)
    ):
        raise ValueError("invalid_proposal_scope")
    nonce = token_hex(16) if nonce is None else nonce
    if (
        not isinstance(nonce, str)
        or len(nonce) != 32
        or any(c not in "0123456789abcdef" for c in nonce)
    ):
        raise ValueError("invalid_proposal_nonce")
    auth = batch.get("authorization") or {}
    candidate = batch.get("candidate") or {}
    package = {
        name: entry
        for name, entry in candidate.get("files", {}).items()
        if name.startswith("src/agent_alfred/")
    }
    output_fields = {
        "authorization",
        "results",
        "grades",
        "adjudications",
        "reviews",
        "review_adjudications",
        "gates",
        "requests",
        "request_history",
        "budget_started_at",
        "budget_scope",
        "stop_reason",
    }
    immutable_batch = {k: v for k, v in batch.items() if k not in output_fields}
    return {
        "version": 2,
        "state": "PENDING_USER_CONFIRMATION",
        "nonce": nonce,
        "binding": binding(batch),
        "batch_input_digest": _digest(immutable_batch),
        "candidate_manifest_digest": _digest(candidate),
        "runtime_package_digest": _digest(package),
        "output_scope": abspath(output_scope),
        "evidence_namespace": _digest(
            {"batch_id": batch["batch_id"], "output_scope": abspath(output_scope)}
        ),
        "worker_identity": None,
        "operations": list(operations),
        "request_roles": ["product", "auxiliary", "judge"]
        if "product" in operations and "judge" in operations
        else (["product", "auxiliary"] if "product" in operations else ["judge"]),
        "dispatch_policy": deepcopy(batch["profiles"][0].get("execution_policy")),
        "payload_policy": {
            "source": "controlled_worker_required",
            "independent_verification": "NOT_AVAILABLE",
        },
        "model_profiles": _digest(
            {"profiles": batch["profiles"], "judge_profile": batch.get("judge_profile")}
        ),
        "limits": {
            k: auth.get(k)
            for k in (
                "max_requests",
                "max_output_tokens",
                "total_seconds",
            )
        },
        "cost": deepcopy(auth.get("cost")),
        "fee_condition": {
            "mode": "hard_cap_required",
            "executor_claim": deepcopy(fee_terms),
            "broker_verified": False,
        },
        "subject": None,
        "confirmed_at": None,
        "cost_acceptance": None,
        "receipt": None,
    }


def validate_proposal_shape(request):
    """Reject executor attempts to pre-fill trust or weaken the fee boundary."""
    if (
        type(request) is not dict
        or request.get("version") != 2
        or request.get("state") != "PENDING_USER_CONFIRMATION"
        or type(request.get("fee_condition")) is not dict
        or request["fee_condition"].get("mode") != "hard_cap_required"
        or request["fee_condition"].get("broker_verified") is not False
        or request.get("worker_identity") is not None
        or request.get("payload_policy")
        != {
            "source": "controlled_worker_required",
            "independent_verification": "NOT_AVAILABLE",
        }
        or any(
            request.get(key) is not None
            for key in ("subject", "confirmed_at", "cost_acceptance", "receipt")
        )
        or not isinstance(request.get("nonce"), str)
        or len(request["nonce"]) != 32
        or any(c not in "0123456789abcdef" for c in request["nonce"])
        or any(
            not isinstance(request.get(key), str) or len(request[key]) != 64
            for key in (
                "batch_input_digest",
                "candidate_manifest_digest",
                "runtime_package_digest",
                "evidence_namespace",
                "model_profiles",
            )
        )
    ):
        raise ValueError("proposal_not_unsigned")
