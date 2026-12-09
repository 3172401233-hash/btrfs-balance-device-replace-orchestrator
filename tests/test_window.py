"""Maintenance-window enforcement."""

from __future__ import annotations

from orchestrator.errors import WindowExceededError
from orchestrator.models import OperationState, Policy

from cluster import ClusterTestCase


class MaintenanceWindowTests(ClusterTestCase):
    def test_no_new_step_starts_inside_safety_margin(self) -> None:
        self.policy = Policy(
            min_domain_copies=2, max_step_seconds=30.0
        )
        coordinator = self.new_coordinator()
        # Deadline only 10s away while a step may need up to 30s.
        coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10
        )
        plan = coordinator.build_queue()[0]
        with self.assertRaises(WindowExceededError):
            coordinator.run_step(plan)

    def test_driver_pauses_instead_of_leaving_half_migration(self) -> None:
        self.policy = Policy(
            min_domain_copies=2, max_step_seconds=30.0
        )
        coordinator = self.new_coordinator()
        op = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10
        )
        summary = coordinator.run_until_window_closes()
        self.assertEqual(summary["completed_steps"], 0)
        self.assertEqual(
            coordinator.operations[op.op_id].state,
            OperationState.PAUSED,
        )
        # Nothing was allocated: redundancy and used bytes unchanged.
        self.assert_redundancy_intact()

    def test_resume_in_later_window_completes_work(self) -> None:
        self.policy = Policy(
            min_domain_copies=2, max_step_seconds=30.0
        )
        coordinator = self.new_coordinator()
        op = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10
        )
        coordinator.run_until_window_closes()
        self.assertEqual(
            coordinator.operations[op.op_id].state,
            OperationState.PAUSED,
        )
        # Extend the window as operations would in a new maintenance slot.
        coordinator.extend_window(op.op_id, self.clock.now() + 10_000)
        coordinator.run_until_window_closes()
        self.assertEqual(
            coordinator.operations[op.op_id].state,
            OperationState.COMPLETED,
        )
        self.assert_redundancy_intact()

    def test_in_flight_step_is_not_killed_at_window_boundary(self) -> None:
        # The deadline check happens only before starting a step; once
        # started, the chunk always reaches DONE rather than being stranded.
        coordinator = self.new_coordinator()
        op = coordinator.register_replace(
            "d00", "d31", deadline=self.clock.now() + 10_000
        )
        plan = coordinator.build_queue()[0]
        coordinator.run_step(plan)
        # Expire the window while other chunks remain.
        coordinator.journal.append(
            "window_extended",
            {
                "op_id": op.op_id,
                "deadline": self.clock.now() - 1,
                "at": self.clock.now(),
            },
        )
        op.deadline = self.clock.now() - 1
        summary = coordinator.run_until_window_closes()
        self.assertIn(op.op_id, summary["paused"])
        self.assert_redundancy_intact()


if __name__ == "__main__":
    import unittest

    unittest.main()
