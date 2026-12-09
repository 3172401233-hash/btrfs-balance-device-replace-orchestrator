"""Business I/O budget: migration must not cut business writes by >20%."""

from __future__ import annotations

from orchestrator.iobudget import IoBudget, SimLink, VirtualClock
import unittest


class BudgetMathTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = VirtualClock()

    def test_reservation_guarantees_80_percent_baseline(self) -> None:
        link = SimLink(capacity_bps=100_000.0)
        budget = IoBudget(
            self.clock, link, business_baseline_bps=50_000.0, headroom=0.8
        )
        # Business keeps 40k/s reserved, migration may use the other 60k/s.
        self.assertEqual(budget.business_reserve_bps, 40_000.0)
        self.assertEqual(budget.migration_cap_bps, 60_000.0)

    def test_observed_business_load_is_accounted_on_shared_link(self) -> None:
        link = SimLink(capacity_bps=100_000.0)
        budget = IoBudget(
            self.clock, link, business_baseline_bps=10_000.0, headroom=0.8
        )
        self.assertEqual(budget.migration_cap_bps, 92_000.0)
        # Actual business traffic spikes to 70k/s.
        link.charge_business(self.clock, 70_000)
        self.assertEqual(link.observed_business_bps(self.clock), 70_000.0)
        # The migration cap stays reservation-based so migration cannot
        # oscillate to a permanent zero when business briefly spikes.
        self.assertEqual(budget.migration_cap_bps, 92_000.0)

    def test_oversubscribed_baseline_pauses_all_migration(self) -> None:
        link = SimLink(capacity_bps=100_000.0)
        budget = IoBudget(
            self.clock, link, business_baseline_bps=200_000.0, headroom=0.8
        )
        self.assertEqual(budget.business_reserve_bps, 100_000.0)
        self.assertEqual(budget.migration_cap_bps, 0.0)

    def test_charge_spills_into_next_bucket_without_overrun(self) -> None:
        link = SimLink(capacity_bps=100_000.0)
        budget = IoBudget(
            self.clock, link, business_baseline_bps=50_000.0, headroom=0.8
        )
        # 150k of migration at 60k/s cap needs three buckets (60+60+30).
        budget.charge(150_000)
        self.assertGreaterEqual(self.clock.now(), 2.0)
        self.assertLess(self.clock.now(), 3.0)


class BusinessProtectionTests(unittest.TestCase):
    """End-to-end: heavy migration still leaves >=80% business throughput."""

    def test_business_writes_never_drop_below_headroom(self) -> None:
        import tempfile
        from pathlib import Path

        from orchestrator.backend import SimBackend
        from orchestrator.coordinator import Coordinator
        from orchestrator.models import Policy

        from cluster import make_chunks, make_devices

        with tempfile.TemporaryDirectory() as tmp:
            state_dir = Path(tmp)
            devices = make_devices(domains=5, per_domain=2)
            chunks = make_chunks(devices, count=20, size=20_000)
            backend = SimBackend(state_dir, devices=devices, chunks=chunks)
            clock = VirtualClock()
            link = SimLink(capacity_bps=200_000.0)
            baseline = 100_000.0
            budget = IoBudget(
                clock, link, business_baseline_bps=baseline, headroom=0.8
            )
            coordinator = Coordinator(
                state_dir,
                backend=backend,
                policy=Policy(),
                clock=clock,
                io_budget=budget,
            )
            coordinator.register_replace(
                "d00", "d41", deadline=clock.now() + 1_000_000
            )
            # Simulate steady business writes charged every bucket while the
            # coordinator drains the whole migration queue.
            observed_ratios = []

            def business_load(*_args):
                link.charge_business(clock, int(baseline))
                observed_ratios.append(
                    link.observed_business_bps(clock) / baseline
                )

            coordinator.chaos_hook = business_load
            coordinator.run_until_window_closes()
            self.assertTrue(observed_ratios)
            # Migration is throttled to the spare 120k/s; business always
            # manages its full baseline, i.e. zero degradation in-vitro.
            for ratio in observed_ratios:
                self.assertGreaterEqual(ratio, 0.8 - 1e-9)
            backend.raise_if_unsafe(coordinator.policy)


if __name__ == "__main__":
    unittest.main()
