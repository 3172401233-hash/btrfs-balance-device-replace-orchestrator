"""In-memory domain model.

The model mirrors the subset of btrfs semantics the orchestrator reasons
about: block devices grouped into failure domains, chunks replicated across
domains, and two background operations (device replace and balance).

Nothing in this module performs I/O; persistence lives in :mod:`journal` and
:mod:`backend`.
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass, field


class DeviceStatus(enum.Enum):
    ONLINE = "online"
    # A device under replace still serves reads/writes until the replace
    # finishes; it must never be removed while it hosts the only live replica.
    REPLACING = "replacing"
    FAILED = "failed"
    RETIRED = "retired"


class OperationType(enum.Enum):
    REPLACE = "replace"
    BALANCE = "balance"


class OperationState(enum.Enum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"


class ChunkState(enum.Enum):
    """Life-cycle of a single chunk migration step (durable state machine)."""

    PLANNED = "planned"
    LEASED = "leased"
    TARGET_ALLOCATED = "target_allocated"
    SYNCING = "syncing"
    SYNCED = "synced"
    PROMOTED = "promoted"
    SOURCE_DROPPED = "source_dropped"
    DONE = "done"


@dataclass
class Replica:
    """One physical copy of a chunk on one device."""

    chunk_id: str
    device_id: str
    is_stale: bool = False


@dataclass
class Device:
    device_id: str
    domain: str
    capacity_bytes: int
    used_bytes: int = 0
    status: DeviceStatus = DeviceStatus.ONLINE


@dataclass
class Chunk:
    chunk_id: str
    size_bytes: int
    # Ordered list of replicas; redundancy is always counted over domains.
    replicas: list[Replica] = field(default_factory=list)

    def live_replicas(self) -> list[Replica]:
        return [r for r in self.replicas if not r.is_stale]

    def live_domains(self, devices: dict[str, Device]) -> set[str]:
        domains: set[str] = set()
        for replica in self.live_replicas():
            device = devices.get(replica.device_id)
            if device is not None and device.status != DeviceStatus.FAILED:
                domains.add(device.domain)
        return domains


@dataclass(frozen=True)
class Policy:
    """Cluster-wide safety/scheduling policy.

    ``min_domain_copies`` is the hard redundancy floor: after every single
    backend action the chunk must have live replicas in at least that many
    distinct failure domains.
    """

    min_domain_copies: int = 2
    # Business write guarantee: migration traffic must leave at least this
    # fraction of the measured business baseline available.
    business_write_headroom: float = 0.8
    # A migration step that has started must finish within this many seconds;
    # the coordinator refuses to start one whose deadline is closer than this.
    max_step_seconds: float = 30.0
    lease_seconds: float = 60.0


@dataclass
class Operation:
    """A replace or balance request with durable identity and progress."""

    op_id: str
    op_type: OperationType
    state: OperationState
    created_at: float
    deadline: float
    # Replace only: (source device, target device).
    source_device_id: str | None = None
    target_device_id: str | None = None
    # chunk_id -> ChunkState; survives process restart.
    progress: dict[str, ChunkState] = field(default_factory=dict)
    updated_at: float = 0.0

    @staticmethod
    def new(
        op_type: OperationType,
        now: float,
        deadline: float,
        source_device_id: str | None = None,
        target_device_id: str | None = None,
    ) -> "Operation":
        return Operation(
            op_id=uuid.uuid4().hex,
            op_type=op_type,
            state=OperationState.PENDING,
            created_at=now,
            deadline=deadline,
            source_device_id=source_device_id,
            target_device_id=target_device_id,
            updated_at=now,
        )

    @property
    def is_replace(self) -> bool:
        return self.op_type is OperationType.REPLACE
