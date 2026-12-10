"""Distinct nominal integer types for the five orthogonal revision/sequence clocks."""

from __future__ import annotations

from typing import NewType

# Publication linearization order for domain events within one RuntimeHost process.
EventSeq = NewType("EventSeq", int)

# In-process authoritative lifecycle snapshot counter (carried by state_patch).
StateRevision = NewType("StateRevision", int)

# Persistent SQLite clock ordering Run and Session lifecycle mutations.
ActivityRevision = NewType("ActivityRevision", int)

# Persistent SQLite clock ordering semantic/episodic/forget/mirror state mutations.
MemoryRevision = NewType("MemoryRevision", int)

# In-process redaction/secret protection rule version (invalidates diagnostic datasets).
ProtectionRevision = NewType("ProtectionRevision", int)

REVISION_AXIS_NAMES: frozenset[str] = frozenset(
    {
        "seq",
        "state_revision",
        "activity_revision",
        "memory_revision",
        "protection_revision",
    }
)
