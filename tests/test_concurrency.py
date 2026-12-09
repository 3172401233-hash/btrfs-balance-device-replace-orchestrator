"""No chunk is ever migrated by two operations at the same time."""

from __future__ import annotations

from orchestrator.errors import LeaseStaleError
from orchestrator.models import ChunkState
from orchestrator.planner import Planner

from cluster import ClusterTestCase


class ConcurrencyTests(ClusterTestCase):
    def test_merge_deduplicates_shared_chunks(self) -> None:
        # Force a hot device so balance wants the same chunks as replace.
        hot = self.backend.devices["d00"]
        hot.used_bytes = int(hot.capacity_bytes * 0.95)
        self.backend._persist()
        coordinator = self.new_coordinator()
        replace_op = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        balance_op = coordinator.register_balance(
            deadline=self.clock.now() + 10_000
        )
        devices, chunks = self.backend.snapshot()
        planner = Planner(devices, chunks, self.policy)
        replace_plans = planner.plan_replace(replace_op)
        balance_plans = planner.plan_balance(balance_op)
        overlap = {p.chunk_id for p in replace_plans} & {
            p.chunk_id for p in balance_plans
        }
        self.assertTrue(overlap)
        merged = Planner.merge(replace_plans, balance_plans)
        chunk_ids = [plan.chunk_id for plan in merged]
        self.assertEqual(len(chunk_ids), len(set(chunk_ids)))
        # Replace wins for every overlapping chunk.
        for plan in merged:
            if plan.chunk_id in overlap:
                self.assertEqual(plan.op_id, replace_op.op_id)

    def test_lease_blocks_second_operation_on_same_chunk(self) -> None:
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        queue = coordinator.build_queue()
        plan = queue[0]
        coordinator._acquire_lease(plan)
        # Fabricate a competing plan for the same chunk from another op.
        balance_op = coordinator.register_balance(
            deadline=self.clock.now() + 10_000
        )
        competing = plan.__class__(
            op_id=balance_op.op_id,
            op_type=balance_op.op_type,
            chunk_id=plan.chunk_id,
            source_device_id=plan.source_device_id,
            target_device_id=plan.target_device_id,
            size_bytes=plan.size_bytes,
        )
        with self.assertRaises(LeaseStaleError):
            coordinator._acquire_lease(competing)

    def test_queue_excludes_done_and_resumes_leased_chunks(self) -> None:
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        first = coordinator.build_queue()
        coordinator.run_step(first[0])
        second = coordinator.build_queue()
        self.assertNotIn(first[0].chunk_id, [p.chunk_id for p in second])
        leased = coordinator._acquire_lease(second[0])
        self.assertIn(leased.chunk_id, coordinator.active_lease_chunks())
        third = coordinator.build_queue()
        # A leased chunk re-enters only as its own resumption plan, never as
        # a fresh migration belonging to another operation.
        resume = [
            plan
            for plan in third
            if plan.chunk_id == second[0].chunk_id
        ]
        self.assertEqual(len(resume), 1)
        self.assertEqual(resume[0].op_id, second[0].op_id)
        self.assertEqual(
            resume[0].target_device_id, second[0].target_device_id
        )

    def test_balance_does_not_repeat_replace_finished_work(self) -> None:
        coordinator = self.new_coordinator()
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        coordinator.run_until_window_closes()
        done_chunks = {
            chunk_id
            for op in coordinator.operations.values()
            for chunk_id, state in op.progress.items()
            if state is ChunkState.DONE
        }
        coordinator.register_balance(deadline=self.clock.now() + 10_000)
        queue = coordinator.build_queue()
        self.assertEqual(
            done_chunks & {plan.chunk_id for plan in queue}, set()
        )


if __name__ == "__main__":
    import unittest

    unittest.main()
