"""Orchestration state machine.

The coordinator is the single decision maker.  It owns:

* the durable per-chunk migration state machine (see :class:`ChunkState`);
* per-chunk leases so a chunk can never be migrated by two operations at once;
* journal-ahead/after logging so every step survives a hard process kill;
* maintenance-window enforcement (no new step starts inside its safety
  margin, and nothing ever leaves a chunk with fewer live domains than the
  policy floor);
* I/O budget enforcement via :class:`IoBudget`.

Concurrency model: btrfs serialises replace and balance internally, so this
 coordinator likewise executes at most one chunk step at a time.  Multiple
operations may be *registered* concurrently; their plans are merged with
replace work taking priority and every chunk de-duplicated.
"""

from __future__ import annotations

import os
from pathlib import Path

from .backend import SimBackend, StorageBackend
from .errors import (
    DurabilityError,
    LeaseStaleError,
    ReplaceConflictError,
    WindowExceededError,
)
from .iobudget import Clock, IoBudget, SystemClock
from .journal import CoordinatorLock, Journal, ReplaceRegistry
from .models import (
    ChunkState,
    DeviceStatus,
    Operation,
    OperationState,
    OperationType,
    Policy,
)
from .planner import MigrationPlan, Planner


class Lease:
    """Exclusive, time-bounded ownership of one chunk migration."""

    def __init__(self, op_id: str, chunk_id: str, acquired_at: float, ttl: float):
        self.op_id = op_id
        self.chunk_id = chunk_id
        self.acquired_at = acquired_at
        self.ttl = ttl

    def valid_at(self, now: float) -> bool:
        return now < self.acquired_at + self.ttl


class Coordinator:
    def __init__(
        self,
        state_dir: str | os.PathLike[str],
        backend: StorageBackend | None = None,
        policy: Policy | None = None,
        clock: Clock | None = None,
        io_budget: IoBudget | None = None,
        chaos_hook=None,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.clock = clock or SystemClock()
        self.policy = policy or Policy()
        self.backend: StorageBackend = backend or SimBackend(self.state_dir)
        self.io_budget = io_budget
        self.chaos_hook = chaos_hook
        self.journal = Journal(self.state_dir)
        self.registry = ReplaceRegistry(self.state_dir)
        self.lock = CoordinatorLock(self.state_dir)
        self.operations: dict[str, Operation] = {}
        # chunk_id -> Lease, only for currently held (in-flight) leases
        self.leases: dict[str, Lease] = {}
        self._recover()

    # ------------------------------------------------------------ lifecycle
    def start(self) -> None:
        self.lock.acquire()

    def close(self) -> None:
        self.lock.release()

    def __enter__(self) -> "Coordinator":
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ------------------------------------------------------------- recovery
    def _recover(self) -> None:
        """Replay the journal and reconcile half-finished chunk steps."""
        for event in self.journal.read_all():
            self._apply_event(event.name, event.payload)
        now = self.clock.now()
        # Leases from a previous process cannot be trusted as active locks;
        # their chunks are reconciled instead of blindly re-run.
        self.leases.clear()
        for operation in self.operations.values():
            if operation.state is OperationState.RUNNING:
                operation.state = OperationState.PAUSED
        self._reconcile_all()
        # Rebuild leases only for chunks still actively in flight.
        for operation in self.operations.values():
            for chunk_id, state in operation.progress.items():
                if state in (
                    ChunkState.LEASED,
                    ChunkState.TARGET_ALLOCATED,
                    ChunkState.SYNCING,
                    ChunkState.SYNCED,
                    ChunkState.PROMOTED,
                ) and state is not ChunkState.DONE:
                    self.leases[chunk_id] = Lease(
                        op_id=operation.op_id,
                        chunk_id=chunk_id,
                        acquired_at=now,
                        ttl=self.policy.lease_seconds,
                    )

    def _apply_event(self, name: str, payload: dict) -> None:
        if name == "operation_registered":
            operation = Operation(
                op_id=payload["op_id"],
                op_type=OperationType(payload["op_type"]),
                state=OperationState(payload["state"]),
                created_at=payload["created_at"],
                deadline=payload["deadline"],
                source_device_id=payload.get("source_device_id"),
                target_device_id=payload.get("target_device_id"),
                progress={
                    chunk_id: ChunkState(state)
                    for chunk_id, state in payload.get("progress", {}).items()
                },
                updated_at=payload.get("updated_at", payload["created_at"]),
            )
            self.operations[operation.op_id] = operation
            return
        if name == "operation_state":
            operation = self.operations[payload["op_id"]]
            operation.state = OperationState(payload["state"])
            operation.updated_at = payload["at"]
            return
        if name == "window_extended":
            self.operations[payload["op_id"]].deadline = payload["deadline"]
            return
        if name == "chunk_step":
            operation = self.operations[payload["op_id"]]
            state = ChunkState(payload["state"])
            operation.progress[payload["chunk_id"]] = state
            operation.updated_at = payload["at"]
            chunk_id = payload["chunk_id"]
            if state in (ChunkState.DONE, ChunkState.SOURCE_DROPPED):
                self.leases.pop(chunk_id, None)
            elif payload.get("lease_owner") and state is not ChunkState.DONE:
                self.leases[chunk_id] = Lease(
                    op_id=payload["op_id"],
                    chunk_id=chunk_id,
                    acquired_at=payload["at"],
                    ttl=payload.get("lease_ttl", self.policy.lease_seconds),
                )
            return
        if name == "chunk_plan":
            # Persisted plan metadata; lease activation comes from chunk_step.
            return
        if name == "lease_released":
            self.leases.pop(payload["chunk_id"], None)
            return
        # Unknown events are ignored forward-compatibly rather than crashing.

    def _reconcile_all(self) -> None:
        """Bring every registered operation's chunks to a consistent state."""
        devices, chunks = self.backend.snapshot()
        for operation in self.operations.values():
            for chunk_id, state in list(operation.progress.items()):
                operation.progress[chunk_id] = self._reconcile_chunk(
                    operation, chunk_id, state, devices, chunks
                )

    def _reconcile_chunk(
        self, operation: Operation, chunk_id: str, state: ChunkState, devices, chunks
    ) -> ChunkState:
        chunk = chunks.get(chunk_id)
        if chunk is None:
            return ChunkState.DONE
        target_device_id = self._stored_target(operation, chunk_id)
        source_device_id = self._stored_source(operation, chunk_id)
        has_target = (
            target_device_id is not None
            and any(r.device_id == target_device_id for r in chunk.replicas)
        )
        target_live = (
            target_device_id is not None
            and any(
                r.device_id == target_device_id and not r.is_stale
                for r in chunk.replicas
            )
        )
        source_gone = (
            source_device_id is not None
            and not any(r.device_id == source_device_id for r in chunk.replicas)
        )
        if state is ChunkState.DONE or (has_target and target_live and source_gone):
            return ChunkState.DONE
        if has_target and target_live:
            # Data is safely on the target; only the source drop remains.
            return ChunkState.PROMOTED
        if has_target:
            # Allocation survived but sync did not: resume from sync.
            return ChunkState.TARGET_ALLOCATED
        # Nothing durable happened on the backend; restart from planning.
        return ChunkState.PLANNED

    # -------------------------------------------------------- plan metadata
    def _stored_target(self, operation: Operation, chunk_id: str) -> str | None:
        return self._stored_intent(operation, chunk_id, "target_device_id")

    def _stored_source(self, operation: Operation, chunk_id: str) -> str | None:
        return self._stored_intent(operation, chunk_id, "source_device_id")

    def _stored_intent(
        self, operation: Operation, chunk_id: str, field: str
    ) -> str | None:
        for event in self.journal.read_all():
            if (
                event.name == "chunk_plan"
                and event.payload.get("op_id") == operation.op_id
                and event.payload.get("chunk_id") == chunk_id
            ):
                return event.payload[field]
        return None

    # ---------------------------------------------------------- registration
    def register_replace(
        self,
        source_device_id: str,
        target_device_id: str,
        deadline: float,
    ) -> Operation:
        existing = self.registry.active_for_device(source_device_id)
        if existing is not None:
            raise ReplaceConflictError(
                f"device {source_device_id} already has active replace "
                f"{existing['op_id']}; finish it before starting another"
            )
        devices, _ = self.backend.snapshot()
        for device_id in (source_device_id, target_device_id):
            if device_id not in devices:
                raise ReplaceConflictError(f"unknown device {device_id}")
        if devices[source_device_id].domain == devices[target_device_id].domain:
            raise ReplaceConflictError(
                f"replace target {target_device_id} shares failure domain "
                f"{devices[source_device_id].domain} with source "
                f"{source_device_id}; redundancy cannot be preserved"
            )
        now = self.clock.now()
        operation = Operation.new(
            OperationType.REPLACE,
            now=now,
            deadline=deadline,
            source_device_id=source_device_id,
            target_device_id=target_device_id,
        )
        self._record_operation(operation)
        # Historical replace records are append-only; this never overwrites
        # records from earlier (possibly interrupted) replaces.
        self.registry.register(
            {
                "op_id": operation.op_id,
                "state": operation.state.value,
                "source_device_id": source_device_id,
                "target_device_id": target_device_id,
                "created_at": now,
                "deadline": deadline,
                "revision": 0,
                "progress": {},
            }
        )
        self.backend.mark_device(
            source_device_id,
            DeviceStatus.REPLACING,
            chaos_hook=self.chaos_hook,
        )
        return operation

    def register_balance(self, deadline: float) -> Operation:
        now = self.clock.now()
        operation = Operation.new(
            OperationType.BALANCE, now=now, deadline=deadline
        )
        self._record_operation(operation)
        return operation

    def extend_window(self, op_id: str, new_deadline: float) -> Operation:
        """Move an operation's deadline (e.g. a later maintenance slot)."""
        operation = self.operations[op_id]
        if new_deadline <= operation.deadline:
            raise WindowExceededError("window can only be extended")
        operation.deadline = new_deadline
        operation.updated_at = self.clock.now()
        self.journal.append(
            "window_extended",
            {
                "op_id": op_id,
                "deadline": new_deadline,
                "at": operation.updated_at,
            },
        )
        return operation

    def _record_operation(self, operation: Operation) -> None:
        self.journal.append(
            "operation_registered",
            {
                "op_id": operation.op_id,
                "op_type": operation.op_type.value,
                "state": operation.state.value,
                "created_at": operation.created_at,
                "deadline": operation.deadline,
                "source_device_id": operation.source_device_id,
                "target_device_id": operation.target_device_id,
                "progress": {},
                "updated_at": operation.updated_at,
            },
        )
        self.operations[operation.op_id] = operation

    def _set_operation_state(
        self, operation: Operation, state: OperationState
    ) -> None:
        operation.state = state
        operation.updated_at = self.clock.now()
        self.journal.append(
            "operation_state",
            {
                "op_id": operation.op_id,
                "state": state.value,
                "at": operation.updated_at,
            },
        )
        if operation.is_replace:
            self.registry.update_progress(
                operation.op_id,
                {k: v.value for k, v in operation.progress.items()},
                state.value,
            )

    # ------------------------------------------------------------- planning
    def build_queue(self) -> list[MigrationPlan]:
        devices, chunks = self.backend.snapshot()
        planner = Planner(devices, chunks, self.policy)
        replace_plans: list[MigrationPlan] = []
        balance_plans: list[MigrationPlan] = []
        for operation in self.operations.values():
            if operation.state in (
                OperationState.COMPLETED,
                OperationState.FAILED,
            ):
                continue
            if operation.is_replace:
                replace_plans.extend(planner.plan_replace(operation))
            else:
                balance_plans.extend(planner.plan_balance(operation))
        claimed = {
            chunk_id
            for chunk_id, lease in self.leases.items()
            if lease.valid_at(self.clock.now())
        }
        # Chunks already fully done in ANY operation must not be re-queued.
        # Also consult durable DONE events so a chunk finished by an operation
        # that no longer carries it in live progress stays excluded forever.
        done: set[str] = {
            chunk_id
            for operation in self.operations.values()
            for chunk_id, state in operation.progress.items()
            if state is ChunkState.DONE
        }
        for event in self.journal.read_all():
            if (
                event.name == "chunk_step"
                and event.payload.get("state") == ChunkState.DONE.value
            ):
                done.add(event.payload["chunk_id"])
        queue = Planner.merge(replace_plans, balance_plans, claimed | done)
        # In-flight chunks (leased, possibly from a previous process) need a
        # resumption plan; they were excluded above as claimed, so rebuild
        # their plan from durable intent and prepend replace-priority work.
        resume_plans = self._resume_plans(devices, chunks, done)
        queue = resume_plans + queue
        return queue

    def _resume_plans(
        self,
        devices: dict,
        chunks: dict,
        done: set[str],
    ) -> list[MigrationPlan]:
        plans: list[MigrationPlan] = []
        for operation in self.operations.values():
            if operation.state in (
                OperationState.COMPLETED,
                OperationState.FAILED,
            ):
                continue
            for chunk_id, state in operation.progress.items():
                if chunk_id in done or state is ChunkState.PLANNED:
                    continue
                if state is ChunkState.DONE:
                    continue
                source = self._stored_source(operation, chunk_id)
                target = self._stored_target(operation, chunk_id)
                chunk = chunks.get(chunk_id)
                if source is None or target is None or chunk is None:
                    continue
                plans.append(
                    MigrationPlan(
                        op_id=operation.op_id,
                        op_type=operation.op_type,
                        chunk_id=chunk_id,
                        source_device_id=source,
                        target_device_id=target,
                        size_bytes=chunk.size_bytes,
                    )
                )
        plans.sort(
            key=lambda plan: 0 if plan.op_type is OperationType.REPLACE else 1
        )
        return plans

    def _acquire_lease(self, plan: MigrationPlan) -> Lease:
        existing = self.leases.get(plan.chunk_id)
        now = self.clock.now()
        if existing is not None and existing.valid_at(now):
            if existing.op_id != plan.op_id:
                raise LeaseStaleError(
                    f"chunk {plan.chunk_id} leased by {existing.op_id}"
                )
            return existing
        lease = Lease(
            op_id=plan.op_id,
            chunk_id=plan.chunk_id,
            acquired_at=now,
            ttl=self.policy.lease_seconds,
        )
        self.leases[plan.chunk_id] = lease
        operation = self.operations[plan.op_id]
        operation.progress.setdefault(plan.chunk_id, ChunkState.LEASED)
        self.journal.append(
            "chunk_plan",
            {
                "op_id": plan.op_id,
                "op_type": plan.op_type.value,
                "chunk_id": plan.chunk_id,
                "source_device_id": plan.source_device_id,
                "target_device_id": plan.target_device_id,
                "size_bytes": plan.size_bytes,
                "at": now,
                "lease_ttl": lease.ttl,
            },
        )
        self._log_step(operation, plan.chunk_id, ChunkState.LEASED, lease)
        return lease

    def _log_step(
        self,
        operation: Operation,
        chunk_id: str,
        state: ChunkState,
        lease: Lease | None = None,
    ) -> None:
        at = self.clock.now()
        operation.progress[chunk_id] = state
        operation.updated_at = at
        payload = {
            "op_id": operation.op_id,
            "chunk_id": chunk_id,
            "state": state.value,
            "at": at,
        }
        if lease is not None:
            payload["lease_owner"] = lease.op_id
            payload["lease_ttl"] = lease.ttl
        self.journal.append("chunk_step", payload)
        if operation.is_replace:
            self.registry.update_progress(
                operation.op_id,
                {k: v.value for k, v in operation.progress.items()},
                operation.state.value,
            )

    # ------------------------------------------------------- step execution
    def _window_allows_new_step(self, operation: Operation) -> None:
        now = self.clock.now()
        if now + self.policy.max_step_seconds > operation.deadline:
            raise WindowExceededError(
                f"operation {operation.op_id} deadline {operation.deadline} "
                f"too close (now={now}); refusing to start a new step"
            )

    def run_step(self, plan: MigrationPlan) -> ChunkState:
        """Execute one chunk migration to completion (or resume it).

        The ordering is journal/backend interleaved so that a crash at any
        point is recoverable and redundancy never dips below the floor:
        lease -> allocate (adds stale copy) -> sync (copy goes live,
        redundancy rises) -> drop source only while still above the floor.
        """
        operation = self.operations[plan.op_id]
        self._window_allows_new_step(operation)
        if operation.state is not OperationState.RUNNING:
            self._set_operation_state(operation, OperationState.RUNNING)
        lease = self._acquire_lease(plan)
        state = operation.progress.get(plan.chunk_id, ChunkState.PLANNED)
        devices, chunks = self.backend.snapshot()
        live_chunk = chunks.get(plan.chunk_id)
        target_live = (
            live_chunk is not None
            and any(
                r.device_id == plan.target_device_id and not r.is_stale
                for r in live_chunk.replicas
            )
        )
        if target_live and state in (
            ChunkState.PLANNED,
            ChunkState.LEASED,
        ):
            # The target already holds a live replica (e.g. it was placed
            # there before the replace started); jump straight to drop.
            self._log_step(
                operation, plan.chunk_id, ChunkState.TARGET_ALLOCATED, lease
            )
            self._log_step(operation, plan.chunk_id, ChunkState.SYNCED, lease)
            self._log_step(
                operation, plan.chunk_id, ChunkState.PROMOTED, lease
            )
            state = ChunkState.PROMOTED

        if state in (ChunkState.PLANNED, ChunkState.LEASED):
            self.backend.allocate_target(
                plan.chunk_id,
                plan.target_device_id,
                chaos_hook=self.chaos_hook,
            )
            self._log_step(
                operation, plan.chunk_id, ChunkState.TARGET_ALLOCATED, lease
            )
            state = ChunkState.TARGET_ALLOCATED

        if state is ChunkState.TARGET_ALLOCATED:
            if self.io_budget is None:
                raise DurabilityError(
                    "IoBudget is required before any data sync can run"
                )
            self._log_step(operation, plan.chunk_id, ChunkState.SYNCING, lease)
            self.backend.sync_replica(
                plan.chunk_id,
                plan.target_device_id,
                plan.size_bytes,
                self.io_budget,
                chaos_hook=self.chaos_hook,
            )
            self._log_step(operation, plan.chunk_id, ChunkState.SYNCED, lease)
            state = ChunkState.SYNCED

        if state is ChunkState.SYNCED:
            self._log_step(operation, plan.chunk_id, ChunkState.PROMOTED, lease)
            state = ChunkState.PROMOTED

        if state is ChunkState.PROMOTED:
            # Hard backend guard: drop is refused if it would violate the
            # redundancy floor, so a single-replica domain can never happen.
            self.backend.drop_source(
                plan.chunk_id,
                plan.source_device_id,
                self.policy,
                chaos_hook=self.chaos_hook,
            )
            self._log_step(
                operation, plan.chunk_id, ChunkState.SOURCE_DROPPED, lease
            )
            state = ChunkState.SOURCE_DROPPED

        self._log_step(operation, plan.chunk_id, ChunkState.DONE)
        self.leases.pop(plan.chunk_id, None)
        self.journal.append(
            "lease_released",
            {"op_id": plan.op_id, "chunk_id": plan.chunk_id, "at": self.clock.now()},
        )
        return ChunkState.DONE

    # --------------------------------------------------------------- driver
    def run_until_window_closes(
        self,
        max_steps: int | None = None,
        max_iterations: int | None = None,
    ) -> dict:
        """Drain the merged queue, pausing safely when the window ends.

        Returns a small summary dict; operations that cannot finish before
        their deadline are left PAUSED (never half-migrated) so a later
        maintenance window can resume them.
        """
        summary = {"completed_steps": 0, "paused": [], "finished": []}
        steps = 0
        iterations = 0
        blocked_ops: set[str] = set()
        for operation in self.operations.values():
            if (
                operation.state is OperationState.PAUSED
                and self.clock.now() + self.policy.max_step_seconds
                <= operation.deadline
            ):
                self._set_operation_state(operation, OperationState.RUNNING)
        while True:
            if max_steps is not None and steps >= max_steps:
                break
            if max_iterations is not None and iterations >= max_iterations:
                break
            iterations += 1
            self._refresh_operation_completion()
            queue = self.build_queue()
            if not queue:
                break
            queue = [
                plan for plan in queue if plan.op_id not in blocked_ops
            ]
            if not queue:
                break
            plan = queue[0]
            operation = self.operations[plan.op_id]
            try:
                self.run_step(plan)
            except WindowExceededError:
                if operation.state in (
                    OperationState.RUNNING,
                    OperationState.PENDING,
                ):
                    self._set_operation_state(operation, OperationState.PAUSED)
                summary["paused"].append(operation.op_id)
                # This operation's window is closed; try another operation
                # that may still have time, but never spin on the same one.
                blocked_ops.add(operation.op_id)
                continue
            summary["completed_steps"] += 1
            steps += 1
            self._refresh_operation_completion()
        self._refresh_operation_completion()
        for operation in self.operations.values():
            if operation.state is OperationState.COMPLETED:
                summary["finished"].append(operation.op_id)
        return summary

    def _refresh_operation_completion(self) -> None:
        devices, chunks = self.backend.snapshot()
        for operation in self.operations.values():
            if operation.state in (
                OperationState.COMPLETED,
                OperationState.FAILED,
            ):
                continue
            if operation.is_replace:
                source = operation.source_device_id
                still_on_source = any(
                    any(r.device_id == source and not r.is_stale for r in c.replicas)
                    for c in chunks.values()
                )
                if not still_on_source:
                    self.backend.mark_device(
                        source,
                        DeviceStatus.RETIRED,
                        chaos_hook=self.chaos_hook,
                    )
                    self._set_operation_state(
                        operation, OperationState.COMPLETED
                    )
            else:
                # Balance completes when its queue is empty.
                if not Planner(devices, chunks, self.policy).plan_balance(operation):
                    self._set_operation_state(
                        operation, OperationState.COMPLETED
                    )

    # ------------------------------------------------------------- queries
    def active_lease_chunks(self) -> set[str]:
        now = self.clock.now()
        return {
            chunk_id
            for chunk_id, lease in self.leases.items()
            if lease.valid_at(now)
        }

    def assert_redundancy(self) -> None:
        """Fail loudly if any chunk violates the domain redundancy floor."""
        self.backend.raise_if_unsafe(self.policy)
