"""Cross-cutting safety invariants under stress and misconfiguration."""

from __future__ import annotations

from orchestrator.errors import ReplaceConflictError
from orchestrator.models import OperationState

from cluster import ClusterTestCase


class SafetyInvariantTests(ClusterTestCase):
    def test_second_replace_on_busy_device_is_rejected(self) -> None:
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        with self.assertRaises(ReplaceConflictError):
            coordinator.register_replace(
                "d00", "d30", deadline=self.clock.now() + 10_000
            )

    def test_same_domain_target_is_rejected(self) -> None:
        coordinator = self.new_coordinator()
        # d00 and d01 both live in failure domain fd0.
        with self.assertRaises(ReplaceConflictError):
            coordinator.register_replace(
                "d00", "d01", deadline=self.clock.now() + 10_000
            )

    def test_no_step_ever_reduces_live_domain_count(self) -> None:
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 1_000_000
        )
        coordinator.register_balance(
            deadline=self.clock.now() + 1_000_000
        )
        while True:
            queue = coordinator.build_queue()
            if not queue:
                break
            plan = queue[0]
            before = {
                chunk_id: self.backend.chunk_domain_count(chunk_id)
                for chunk_id in self.backend.chunks
            }
            coordinator.run_step(plan)
            after = {
                chunk_id: self.backend.chunk_domain_count(chunk_id)
                for chunk_id in self.backend.chunks
            }
            for chunk_id, domains in after.items():
                self.assertGreaterEqual(
                    domains,
                    self.policy.min_domain_copies,
                    msg=f"{chunk_id} fell below redundancy floor",
                )
            # The migrated chunk specifically must not lose a domain either.
            self.assertGreaterEqual(
                after[plan.chunk_id], before[plan.chunk_id]
            )
        self.assert_redundancy_intact()

    def test_planner_respects_device_capacity(self) -> None:
        # Shrink the preferred target so it cannot accept another chunk.
        target = self.backend.devices["d31"]
        target.capacity_bytes = target.used_bytes + 1
        self.backend._persist()
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 1_000_000
        )
        queue = coordinator.build_queue()
        # Forced-target chunks that don't fit are skipped, never force-placed.
        for plan in queue:
            device = self.backend.devices[plan.target_device_id]
            chunk = self.backend.chunks[plan.chunk_id]
            self.assertLessEqual(
                device.used_bytes + chunk.size_bytes,
                device.capacity_bytes,
            )

    def test_balance_alone_drains_hot_devices_safely(self) -> None:
        hot = self.backend.devices["d10"]
        hot.used_bytes = int(hot.capacity_bytes * 0.95)
        self.backend._persist()
        coordinator = self.new_coordinator()
        op = coordinator.register_balance(
            deadline=self.clock.now() + 1_000_000
        )
        summary = coordinator.run_until_window_closes()
        self.assertGreater(summary["completed_steps"], 0)
        self.assertEqual(
            coordinator.operations[op.op_id].state,
            OperationState.COMPLETED,
        )
        self.assert_redundancy_intact()


if __name__ == "__main__":
    import unittest

    unittest.main()
