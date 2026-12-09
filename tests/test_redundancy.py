"""Redundancy floor and unsafe-drop protection."""

from __future__ import annotations

from orchestrator.errors import DurabilityError
from orchestrator.models import ChunkState, DeviceStatus

from cluster import ClusterTestCase


class RedundancyTests(ClusterTestCase):
    def test_cluster_starts_above_floor(self) -> None:
        self.assertTrue(self.backend.redundancy_ok(self.policy))
        for count in self.domain_counts().values():
            self.assertGreaterEqual(count, 2)

    def test_backend_refuses_drop_below_floor(self) -> None:
        chunk_id = next(iter(self.chunks))
        replica_device = self.chunks[chunk_id].live_replicas()[0].device_id
        # Sabotage the other replica so the drop would leave one domain.
        other = next(
            r
            for r in self.chunks[chunk_id].replicas
            if r.device_id != replica_device
        )
        other.is_stale = True
        self.backend._persist()
        with self.assertRaises(DurabilityError):
            self.backend.drop_source(
                chunk_id, replica_device, self.policy
            )

    def test_replace_keeps_two_live_domains_at_every_step(self) -> None:
        coordinator = self.new_coordinator()
        # d00 is in failure domain fd0.
        op = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        queue = coordinator.build_queue()
        self.assertTrue(queue)
        self.assertTrue(
            all(plan.source_device_id == "d00" for plan in queue)
        )
        for plan in queue:
            before = self.backend.chunk_domain_count(plan.chunk_id)
            coordinator.run_step(plan)
            after = self.backend.chunk_domain_count(plan.chunk_id)
            self.assertGreaterEqual(after, self.policy.min_domain_copies)
            self.assertEqual(before, after)
            self.assertEqual(
                coordinator.operations[op.op_id].progress[plan.chunk_id],
                ChunkState.DONE,
            )
        coordinator._refresh_operation_completion()
        self.assertEqual(self.device_status("d00"), DeviceStatus.RETIRED)
        self.assert_redundancy_intact()

    def test_device_failure_does_not_block_safe_migration(self) -> None:
        # A hard failure first degrades chunks on that device; the running
        # replace must still route around the failed device and, once its
        # work drains, never make the situation worse.
        self.backend.fail_device("d21")
        self.assertFalse(self.backend.redundancy_ok(self.policy))
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        summary = coordinator.run_until_window_closes()
        self.assertGreater(summary["completed_steps"], 0)
        for plan_target in (
            plan.target_device_id for plan in coordinator.build_queue()
        ):
            self.assertNotEqual(plan_target, "d21")
        # Every chunk still under policy control (not on the failed device)
        # retains its full domain redundancy.
        for chunk in self.backend.chunks.values():
            if not any(
                r.device_id == "d21" for r in chunk.replicas
            ):
                self.assertGreaterEqual(
                    self.backend.chunk_domain_count(chunk.chunk_id),
                    self.policy.min_domain_copies,
                )


if __name__ == "__main__":
    import unittest

    unittest.main()
