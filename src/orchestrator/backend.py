"""Storage backend protocol and an in-process btrfs-semantics simulator.

Real deployment would implement :class:`StorageBackend` against
``btrfs replace`` / ``btrfs balance`` via subprocess.  The simulator here is
faithful to the invariants the orchestrator depends on:

* replicas live on devices grouped into failure domains;
* a target allocation adds a (stale) replica without removing anything;
* data sync turns the target replica live;
* a source replica can only be dropped while redundancy stays at or above
  the policy floor, and never when it is the last live copy in a domain;
* every mutation is persisted atomically, and chaos hooks may raise
  :class:`InjectedCrash` *after* the durable mutation to model a kill whose
  backend side effect already reached disk.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Protocol, runtime_checkable

from .errors import BackendError, DurabilityError
from .journal import atomic_write_json
from .models import Chunk, Device, DeviceStatus, Policy, Replica

BACKEND_STATE_FILE = "backend-state.json"


@runtime_checkable
class StorageBackend(Protocol):
    def snapshot(self) -> tuple[dict[str, Device], dict[str, Chunk]]: ...

    def allocate_target(
        self, chunk_id: str, device_id: str, chaos_hook=None
    ) -> None: ...

    def sync_replica(
        self, chunk_id: str, device_id: str, num_bytes: int, io_budget, chaos_hook=None
    ) -> None: ...

    def drop_source(
        self,
        chunk_id: str,
        device_id: str,
        policy: Policy,
        chaos_hook=None,
    ) -> None: ...

    def mark_device(
        self, device_id: str, status: DeviceStatus, chaos_hook=None
    ) -> None: ...

    def fail_device(self, device_id: str) -> None: ...


class SimBackend:
    """Deterministic, persistent simulator used by the whole test suite."""

    def __init__(
        self,
        state_dir: str | os.PathLike[str],
        devices: dict[str, Device] | None = None,
        chunks: dict[str, Chunk] | None = None,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.state_dir / BACKEND_STATE_FILE
        self.devices: dict[str, Device] = {}
        self.chunks: dict[str, Chunk] = {}
        if self.state_path.exists():
            self._load()
        if devices is not None:
            if self.devices:
                raise BackendError("cannot seed backend that already has state")
            self.devices = dict(devices)
            self._persist()
        if chunks is not None:
            if self.chunks:
                raise BackendError("cannot seed backend that already has state")
            self.chunks = dict(chunks)
            self._persist()

    # ------------------------------------------------------------------ state
    def _to_json(self) -> dict:
        return {
            "devices": [
                {
                    "device_id": d.device_id,
                    "domain": d.domain,
                    "capacity_bytes": d.capacity_bytes,
                    "used_bytes": d.used_bytes,
                    "status": d.status.value,
                }
                for d in self.devices.values()
            ],
            "chunks": [
                {
                    "chunk_id": c.chunk_id,
                    "size_bytes": c.size_bytes,
                    "replicas": [
                        {
                            "device_id": r.device_id,
                            "is_stale": r.is_stale,
                        }
                        for r in c.replicas
                    ],
                }
                for c in self.chunks.values()
            ],
        }

    def _load(self) -> None:
        with open(self.state_path, "r", encoding="utf-8") as handle:
            raw = json.load(handle)
        self.devices = {
            d["device_id"]: Device(
                device_id=d["device_id"],
                domain=d["domain"],
                capacity_bytes=d["capacity_bytes"],
                used_bytes=d["used_bytes"],
                status=DeviceStatus(d["status"]),
            )
            for d in raw["devices"]
        }
        self.chunks = {}
        for c in raw["chunks"]:
            chunk = Chunk(
                chunk_id=c["chunk_id"],
                size_bytes=c["size_bytes"],
                replicas=[
                    Replica(
                        chunk_id=c["chunk_id"],
                        device_id=r["device_id"],
                        is_stale=r["is_stale"],
                    )
                    for r in c["replicas"]
                ],
            )
            self.chunks[chunk.chunk_id] = chunk

    def _persist(self) -> None:
        atomic_write_json(self.state_path, self._to_json())

    def snapshot(self) -> tuple[dict[str, Device], dict[str, Chunk]]:
        return dict(self.devices), dict(self.chunks)

    def _chunk(self, chunk_id: str) -> Chunk:
        try:
            return self.chunks[chunk_id]
        except KeyError as exc:
            raise BackendError(f"unknown chunk {chunk_id}") from exc

    def _device(self, device_id: str) -> Device:
        try:
            return self.devices[device_id]
        except KeyError as exc:
            raise BackendError(f"unknown device {device_id}") from exc

    # ---------------------------------------------------------------- actions
    def allocate_target(
        self, chunk_id: str, device_id: str, chaos_hook=None
    ) -> None:
        chunk = self._chunk(chunk_id)
        device = self._device(device_id)
        if device.status is DeviceStatus.FAILED:
            raise BackendError(f"device {device_id} has failed")
        if any(r.device_id == device_id for r in chunk.replicas):
            raise BackendError(
                f"chunk {chunk_id} already has a replica on {device_id}"
            )
        if device.used_bytes + chunk.size_bytes > device.capacity_bytes:
            raise BackendError(f"device {device_id} out of capacity")
        device.used_bytes += chunk.size_bytes
        # The new replica starts stale: it holds space but no current data.
        chunk.replicas.append(
            Replica(chunk_id=chunk_id, device_id=device_id, is_stale=True)
        )
        self._persist()
        if chaos_hook is not None:
            chaos_hook("allocate_target", chunk_id, device_id)

    def sync_replica(
        self,
        chunk_id: str,
        device_id: str,
        num_bytes: int,
        io_budget,
        chaos_hook=None,
    ) -> None:
        chunk = self._chunk(chunk_id)
        replica = next(
            (r for r in chunk.replicas if r.device_id == device_id), None
        )
        if replica is None:
            raise BackendError(
                f"no replica of {chunk_id} on {device_id} to sync"
            )
        # Throttle through the shared budget before the durable flip so a
        # crash while waiting cannot leave partial accounting behind.
        io_budget.charge(num_bytes)
        replica.is_stale = False
        self._persist()
        if chaos_hook is not None:
            chaos_hook("sync_replica", chunk_id, device_id)

    def drop_source(
        self,
        chunk_id: str,
        device_id: str,
        policy: Policy,
        chaos_hook=None,
    ) -> None:
        chunk = self._chunk(chunk_id)
        index = next(
            (
                i
                for i, replica in enumerate(chunk.replicas)
                if replica.device_id == device_id
            ),
            None,
        )
        if index is None:
            raise BackendError(
                f"no replica of {chunk_id} on {device_id} to drop"
            )
        candidate_domains = {
            self.devices[r.device_id].domain
            for r in chunk.live_replicas()
            if r.device_id != device_id
            and self.devices[r.device_id].status is not DeviceStatus.FAILED
        }
        if len(candidate_domains) < policy.min_domain_copies:
            raise DurabilityError(
                f"refusing to drop replica of {chunk_id} on {device_id}: "
                f"only {len(candidate_domains)} live domain(s) would remain, "
                f"policy requires {policy.min_domain_copies}"
            )
        removed = chunk.replicas.pop(index)
        self.devices[device_id].used_bytes -= chunk.size_bytes
        if self.devices[device_id].used_bytes < 0:
            # Defensive: accounting should never go negative.
            self.devices[device_id].used_bytes = 0
        self._persist()
        if chaos_hook is not None:
            chaos_hook("drop_source", chunk_id, removed.device_id)

    def mark_device(
        self, device_id: str, status: DeviceStatus, chaos_hook=None
    ) -> None:
        device = self._device(device_id)
        device.status = status
        self._persist()
        if chaos_hook is not None:
            chaos_hook("mark_device", device_id, status.value)

    def fail_device(self, device_id: str) -> None:
        """Test helper: simulate a hard device failure (no clean shutdown)."""
        device = self._device(device_id)
        device.status = DeviceStatus.FAILED
        self._persist()

    # ----------------------------------------------------------- redundancy
    def redundancy_ok(self, policy: Policy) -> bool:
        """Cluster-wide redundancy floor check used by tests and the planner."""
        for chunk in self.chunks.values():
            if len(chunk.live_domains(self.devices)) < policy.min_domain_copies:
                return False
        return True

    def chunk_domain_count(self, chunk_id: str) -> int:
        return len(self._chunk(chunk_id).live_domains(self.devices))

    def raise_if_unsafe(self, policy: Policy) -> None:
        if not self.redundancy_ok(policy):
            offending = [
                chunk.chunk_id
                for chunk in self.chunks.values()
                if len(chunk.live_domains(self.devices))
                < policy.min_domain_copies
            ]
            raise DurabilityError(
                "redundancy below policy floor for chunks: "
                + ", ".join(offending)
            )
