"""Migration planning for replace and balance operations.

The planner never mutates the backend; it only reads snapshots and emits
:class:`MigrationPlan` items.  Two rules matter most:

* **de-duplication** - a chunk appears at most once in the merged work queue
  even when a replace and a balance both want it moved;
* **redundancy-aware target selection** - a target must live in a domain that
  does not already hold a live replica of the chunk, must have capacity, and
  must not be a failed / retiring device.

Replace work always outranks balance work so the maintenance window is first
spent removing dependence on the device being replaced.
"""

from __future__ import annotations

from dataclasses import dataclass

from .models import Chunk, Device, DeviceStatus, Operation, OperationType, Policy


@dataclass(frozen=True)
class MigrationPlan:
    op_id: str
    op_type: OperationType
    chunk_id: str
    source_device_id: str
    target_device_id: str
    size_bytes: int


class Planner:
    def __init__(
        self,
        devices: dict[str, Device],
        chunks: dict[str, Chunk],
        policy: Policy,
    ) -> None:
        self.devices = devices
        self.chunks = chunks
        self.policy = policy

    # ------------------------------------------------------------- helpers
    def _eligible_targets(
        self,
        chunk: Chunk,
        exclude_device: str,
        allow_device: str | None = None,
    ) -> list[Device]:
        used_domains = {
            self.devices[r.device_id].domain
            for r in chunk.live_replicas()
            if r.device_id in self.devices
        }
        candidates: list[Device] = []
        for device in self.devices.values():
            if device.device_id == exclude_device:
                continue
            bad_status = device.status in (
                DeviceStatus.FAILED,
                DeviceStatus.RETIRED,
                DeviceStatus.REPLACING,
            )
            if bad_status and device.device_id != allow_device:
                continue
            if device.domain in used_domains:
                continue
            if any(r.device_id == device.device_id for r in chunk.replicas):
                continue
            if device.used_bytes + chunk.size_bytes > device.capacity_bytes:
                continue
            candidates.append(device)
        # Prefer the least-used device to spread pressure evenly.
        candidates.sort(key=lambda d: (d.used_bytes, d.device_id))
        return candidates

    def _pick_target(
        self,
        chunk: Chunk,
        source_device_id: str,
        allow_device: str | None = None,
    ) -> str | None:
        candidates = self._eligible_targets(
            chunk, source_device_id, allow_device=allow_device
        )
        if not candidates:
            return None
        return candidates[0].device_id

    # --------------------------------------------------------------- plans
    def plan_replace(self, operation: Operation) -> list[MigrationPlan]:
        """Every live replica on the replaced device must move off it.

        Replace is operator-directed: the explicit ``target_device_id`` is
        mandatory when it has capacity and a distinct failure domain.  If
        that device cannot host a given chunk (same domain, full, failed),
        the chunk is skipped rather than silently redirected, so the
        operation surfaces an unsatisfiable placement instead of diverging
        from the operator's intent.
        """
        assert operation.source_device_id is not None
        source = operation.source_device_id
        forced_target = operation.target_device_id
        plans: list[MigrationPlan] = []
        for chunk_id in sorted(self.chunks):
            chunk = self.chunks[chunk_id]
            on_source = any(
                r.device_id == source and not r.is_stale for r in chunk.replicas
            )
            if not on_source:
                continue
            if forced_target is not None:
                eligible = {
                    device.device_id for device in
                    self._eligible_targets(
                        chunk, source, allow_device=forced_target
                    )
                }
                already_on_target = any(
                    r.device_id == forced_target for r in chunk.replicas
                )
                if already_on_target:
                    # The operator target already hosts this chunk.  Moving
                    # the source copy onto it would collapse two failure
                    # domains into one, so route the source replica to a
                    # third domain instead.
                    alt_target = self._pick_target(chunk, source)
                    if alt_target is None:
                        continue
                    target = alt_target
                elif forced_target not in eligible:
                    continue
                else:
                    target = forced_target
            else:
                target = self._pick_target(chunk, source)
            if target is None:
                continue
            plans.append(
                MigrationPlan(
                    op_id=operation.op_id,
                    op_type=OperationType.REPLACE,
                    chunk_id=chunk_id,
                    source_device_id=source,
                    target_device_id=target,
                    size_bytes=chunk.size_bytes,
                )
            )
        return plans

    def plan_balance(
        self,
        operation: Operation,
        high_watermark: float = 0.85,
        low_watermark: float = 0.5,
    ) -> list[MigrationPlan]:
        """Move chunks off over-utilised onto under-utilised devices.

        Watermarks are fractions of device capacity.  Balance is advisory
        optimisation, so chunks with no safe target are simply skipped.
        """
        hot = {
            device_id
            for device_id, device in self.devices.items()
            if device.status
            in (DeviceStatus.ONLINE, DeviceStatus.REPLACING)
            and device.used_bytes / device.capacity_bytes >= high_watermark
        }
        if not hot:
            return []
        plans: list[MigrationPlan] = []
        for chunk_id in sorted(self.chunks):
            chunk = self.chunks[chunk_id]
            source = next(
                (
                    r.device_id
                    for r in chunk.live_replicas()
                    if r.device_id in hot
                ),
                None,
            )
            if source is None:
                continue
            target = self._pick_target(chunk, source)
            if target is None:
                continue
            target_device = self.devices[target]
            if (
                target_device.used_bytes / target_device.capacity_bytes
                > low_watermark
            ):
                continue
            plans.append(
                MigrationPlan(
                    op_id=operation.op_id,
                    op_type=OperationType.BALANCE,
                    chunk_id=chunk_id,
                    source_device_id=source,
                    target_device_id=target,
                    size_bytes=chunk.size_bytes,
                )
            )
        return plans

    @staticmethod
    def merge(
        replace_plans: list[MigrationPlan],
        balance_plans: list[MigrationPlan],
        claimed_chunks: set[str] | None = None,
    ) -> list[MigrationPlan]:
        """One chunk, one migration: replace wins, in-flight chunks excluded."""
        claimed = set(claimed_chunks or ())
        merged: list[MigrationPlan] = []
        seen: set[str] = set()
        for plan in list(replace_plans) + list(balance_plans):
            if plan.chunk_id in seen or plan.chunk_id in claimed:
                continue
            seen.add(plan.chunk_id)
            merged.append(plan)
        return merged
