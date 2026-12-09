"""Shared helpers to build multi-device, multi-domain test clusters."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from orchestrator.backend import SimBackend
from orchestrator.iobudget import IoBudget, SimLink, VirtualClock
from orchestrator.models import Chunk, Device, DeviceStatus, Policy, Replica


def make_devices(
    domains: int = 4,
    per_domain: int = 2,
    capacity: int = 100_000,
) -> dict[str, Device]:
    devices: dict[str, Device] = {}
    for domain_index in range(domains):
        for node in range(per_domain):
            device_id = f"d{domain_index}{node}"
            devices[device_id] = Device(
                device_id=device_id,
                domain=f"fd{domain_index}",
                capacity_bytes=capacity,
            )
    return devices


def make_chunks(
    devices: dict[str, Device],
    count: int = 12,
    size: int = 1_000,
    replicas: int = 2,
) -> dict[str, Chunk]:
    device_ids = list(devices)
    chunks: dict[str, Chunk] = {}
    for index in range(count):
        # Spread replicas across distinct failure domains deterministically.
        picked = [
            device_ids[(index + offset) % len(device_ids)]
            for offset in range(replicas)
        ]
        # Ensure distinct domains even when per_domain > 1 ordering collides.
        domains = {devices[device_id].domain for device_id in picked}
        if len(domains) < replicas:
            picked = []
            seen_domains: set[str] = set()
            for device_id in device_ids:
                domain = devices[device_id].domain
                if domain in seen_domains:
                    continue
                seen_domains.add(domain)
                picked.append(device_id)
                if len(picked) == replicas:
                    break
        chunk = Chunk(
            chunk_id=f"chunk{index}",
            size_bytes=size,
            replicas=[
                Replica(chunk_id=f"chunk{index}", device_id=device_id)
                for device_id in picked
            ],
        )
        chunks[chunk.chunk_id] = chunk
        for device_id in picked:
            devices[device_id].used_bytes += size
    return chunks


class ClusterTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        self.policy = Policy(min_domain_copies=2)
        self.devices = make_devices()
        self.chunks = make_chunks(self.devices)
        self.backend = SimBackend(
            self.state_dir,
            devices=self.devices,
            chunks=self.chunks,
        )
        self.clock = VirtualClock(start=1_000.0)
        self.link = SimLink(capacity_bps=100_000.0)
        self.budget = IoBudget(
            self.clock,
            self.link,
            business_baseline_bps=40_000.0,
            headroom=0.8,
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def new_coordinator(self, chaos_hook=None, io_budget=None) -> "Coordinator":  # type: ignore[name-defined]
        from orchestrator.coordinator import Coordinator

        # Always re-hydrate the backend from disk so a "restarted"
        # coordinator observes exactly what a real new process would.
        self.backend = SimBackend(self.state_dir)
        return Coordinator(
            self.state_dir,
            backend=self.backend,
            policy=self.policy,
            clock=self.clock,
            io_budget=io_budget or self.budget,
            chaos_hook=chaos_hook,
        )

    def assert_redundancy_intact(self) -> None:
        self.backend.raise_if_unsafe(self.policy)

    def domain_counts(self) -> dict[str, int]:
        return {
            chunk_id: self.backend.chunk_domain_count(chunk_id)
            for chunk_id in self.backend.chunks
        }

    def device_status(self, device_id: str) -> DeviceStatus:
        return self.backend.devices[device_id].status
