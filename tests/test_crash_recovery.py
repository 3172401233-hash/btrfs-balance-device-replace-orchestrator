"""Hard-kill recovery across replace and balance interleavings."""

from __future__ import annotations

import random
import tempfile
from pathlib import Path

from orchestrator.coordinator import Coordinator
from orchestrator.errors import InjectedCrash
from orchestrator.models import ChunkState, OperationState
from orchestrator.iobudget import IoBudget, SimLink, VirtualClock

from cluster import ClusterTestCase, make_chunks, make_devices
from orchestrator.backend import SimBackend
from orchestrator.models import Policy


class RestartableChaos:
    """Raise InjectedCrash for a chosen (phase, chunk) pair.

    The hook stays armed across coordinator restarts until it actually fires,
    so every restart that reaches the target phase crashes deterministically
    instead of silently running to completion on the second attempt.
    """

    def __init__(self, phase: str, chunk_id: str | None = None):
        self.phase = phase
        self.chunk_id = chunk_id
        self.fired = False

    def __call__(self, hook_name: str, chunk_id: str, *_args) -> None:
        if self.fired:
            return
        if hook_name != self.phase:
            return
        if self.chunk_id is not None and chunk_id != self.chunk_id:
            return
        self.fired = True
        raise InjectedCrash(f"crash in {hook_name} for {chunk_id}")


class CrashRecoveryTests(ClusterTestCase):
    def _restart(self, chaos_hook=None) -> Coordinator:
        # A fresh coordinator instance models a brand-new process: nothing is
        # cached in memory, journal and backend state come solely from disk.
        return self.new_coordinator(chaos_hook=chaos_hook)

    def test_crash_after_every_phase_resumes_safely(self) -> None:
        phases = [
            "allocate_target",
            "sync_replica",
            "drop_source",
        ]
        for phase in phases:
            with self.subTest(phase=phase):
                with tempfile.TemporaryDirectory() as tmp:
                    coordinator, backend = self._fresh_cluster(
                        Path(tmp), RestartableChaos(phase)
                    )
                    coordinator.register_replace(
                        "d00", "d31", deadline=coordinator.clock.now() + 100_000
                    )
                    with self.assertRaises(InjectedCrash):
                        coordinator.run_until_window_closes()
                    backend.raise_if_unsafe(coordinator.policy)

                    coordinator, backend = self._fresh_cluster(Path(tmp))
                    backend.raise_if_unsafe(coordinator.policy)
                    summary = coordinator.run_until_window_closes()
                    self.assertGreater(summary["completed_steps"], 0)
                    backend.raise_if_unsafe(coordinator.policy)
                    self._assert_all_replace_chunks_done(coordinator, backend)

    def _fresh_cluster(self, state_dir: Path, chaos_hook=None):
        policy = Policy(min_domain_copies=2)
        state_path = state_dir / "backend-state.json"
        if state_path.exists():
            # Restart: re-hydrate from durable state, never re-seed.
            backend = SimBackend(state_dir)
        else:
            devices = make_devices()
            chunks = make_chunks(devices)
            backend = SimBackend(state_dir, devices=devices, chunks=chunks)
        clock = VirtualClock(start=1_000.0)
        link = SimLink(capacity_bps=100_000.0)
        budget = IoBudget(
            clock, link, business_baseline_bps=40_000.0, headroom=0.8
        )
        coordinator = Coordinator(
            state_dir,
            backend=backend,
            policy=policy,
            clock=clock,
            io_budget=budget,
            chaos_hook=chaos_hook,
        )
        return coordinator, backend

    def _assert_all_replace_chunks_done(
        self, coordinator: Coordinator, backend=None
    ) -> None:
        backend = backend or self.backend
        replace_op = next(
            op
            for op in coordinator.operations.values()
            if op.is_replace
        )
        for chunk_id, state in replace_op.progress.items():
            self.assertEqual(
                state,
                ChunkState.DONE,
                f"{chunk_id} stuck at {state} after recovery",
            )
        # Source device hosts no live replica anymore.
        for chunk in backend.chunks.values():
            self.assertFalse(
                any(
                    r.device_id == "d00" and not r.is_stale
                    for r in chunk.replicas
                )
            )

    def test_repeated_interruptions_under_concurrent_operations(self) -> None:
        rng = random.Random(20261209)
        coordinator = self._restart()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 1_000_000
        )
        coordinator.register_balance(deadline=self.clock.now() + 1_000_000)

        interruptions = 0
        max_interruptions = 25
        while interruptions < max_interruptions:
            phase = rng.choice(
                [
                    "allocate_target",
                    "sync_replica",
                    "drop_source",
                    "mark_device",
                ]
            )
            chaos = RestartableChaos(phase)
            coordinator = self._restart(chaos_hook=chaos)
            try:
                summary = coordinator.run_until_window_closes(max_steps=1)
            except InjectedCrash:
                interruptions += 1
                continue
            self.assert_redundancy_intact()
            if summary["completed_steps"] == 0 and not coordinator.build_queue():
                break

        # Final clean restart drains everything.
        coordinator = self._restart()
        coordinator.run_until_window_closes()
        self.assert_redundancy_intact()
        self._assert_no_chunk_migrated_twice(coordinator)
        for operation in coordinator.operations.values():
            self.assertEqual(
                operation.state,
                OperationState.COMPLETED,
                f"{operation.op_id} did not complete",
            )

    def _assert_no_chunk_migrated_twice(
        self, coordinator: Coordinator
    ) -> None:
        # The journal may contain many chunk_step rows, but each chunk must
        # reach DONE exactly once, and no LEASED row may appear after the
        # DONE row.  Re-leasing *before* completion is the legitimate crash
        # recovery path.
        done_events: dict[str, int] = {}
        for event in coordinator.journal.read_all():
            if event.name != "chunk_step":
                continue
            chunk_id = event.payload["chunk_id"]
            if event.payload["state"] == ChunkState.DONE.value:
                done_events[chunk_id] = done_events.get(chunk_id, 0) + 1
        for chunk_id, count in done_events.items():
            self.assertEqual(count, 1, f"{chunk_id} completed {count} times")
        completed_at: dict[str, int] = {}
        for event in coordinator.journal.read_all():
            if event.name != "chunk_step":
                continue
            chunk_id = event.payload["chunk_id"]
            if event.payload["state"] == ChunkState.DONE.value:
                completed_at[chunk_id] = event.seq
            if (
                event.payload["state"] == ChunkState.LEASED.value
                and chunk_id in completed_at
            ):
                self.fail(f"{chunk_id} re-leased after completion")

    def test_replace_registry_keeps_history_across_restarts(self) -> None:
        coordinator = self._restart()
        first = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 1_000_000
        )
        coordinator.run_until_window_closes()

        # Simulate replacing the replacement target's neighbour slot later:
        # a brand-new process must still see the first historical record.
        coordinator = self._restart()
        records_before = coordinator.registry.all_records()
        self.assertEqual(len(records_before), 1)
        self.assertEqual(records_before[0]["op_id"], first.op_id)
        second = coordinator.register_replace(
            "d20", "d01", deadline=self.clock.now() + 1_000_000
        )
        coordinator.run_until_window_closes()
        coordinator = self._restart()
        records = coordinator.registry.all_records()
        self.assertEqual(len(records), 2)
        self.assertEqual(
            [r["op_id"] for r in records], [first.op_id, second.op_id]
        )
        self.assertTrue(all(r["state"] == "completed" for r in records))
        self.assert_redundancy_intact()

    def test_many_random_seeds_converge_with_full_redundancy(self) -> None:
        import random as _random

        phases = ["allocate_target", "sync_replica", "drop_source"]
        for seed in range(10):
            rng = _random.Random(seed)
            with tempfile.TemporaryDirectory() as tmp:
                state_dir = Path(tmp)
                coordinator, backend = self._fresh_cluster(state_dir)
                coordinator.register_replace(
                    "d00",
                    "d31",
                    deadline=coordinator.clock.now() + 10**9,
                )
                coordinator.register_balance(
                    deadline=coordinator.clock.now() + 10**9
                )
                crashes = 0
                # Fixed restart budget rather than a crash quota: a hook may
                # legitimately not fire if its phase never occurs that round.
                for _ in range(20):
                    phase = rng.choice(phases)
                    coordinator, backend = self._fresh_cluster(
                        state_dir, RestartableChaos(phase)
                    )
                    try:
                        coordinator.run_until_window_closes(max_steps=1)
                    except InjectedCrash:
                        crashes += 1
                    backend.raise_if_unsafe(coordinator.policy)
                coordinator, backend = self._fresh_cluster(state_dir)
                coordinator.run_until_window_closes()
                backend.raise_if_unsafe(coordinator.policy)
                self.assertEqual(
                    [op.state for op in coordinator.operations.values()],
                    [OperationState.COMPLETED]
                    * len(coordinator.operations),
                )
                self.assertEqual(coordinator.build_queue(), [])
                self.assertGreater(crashes, 0)


if __name__ == "__main__":
    import unittest

    unittest.main()
