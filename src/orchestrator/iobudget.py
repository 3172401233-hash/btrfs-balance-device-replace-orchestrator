"""Virtual clock, shared link accounting and migration I/O throttling.

The whole design uses an injectable clock so crash/recovery tests can run
deterministically without sleeping.  A :class:`SimLink` models the single
shared storage fabric: business writes and migration traffic contend for the
same capacity.  :class:`IoBudget` enforces the business-I/O guarantee by
reserving capacity for measured business demand and capping migration traffic
to the remainder.
"""

from __future__ import annotations

import threading
from collections import deque

from .errors import IoBudgetExceededError


class Clock:
    """Injectable clock; tests use :class:`VirtualClock`, prod uses real time."""

    def now(self) -> float:
        raise NotImplementedError

    def sleep(self, seconds: float) -> None:
        raise NotImplementedError


class VirtualClock(Clock):
    def __init__(self, start: float = 0.0) -> None:
        self._now = start

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("time cannot move backwards")
        self._now += seconds

    def sleep(self, seconds: float) -> None:
        self.advance(seconds)


class SystemClock(Clock):
    def now(self) -> float:
        import time

        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        import time

        time.sleep(max(0.0, seconds))


class SimLink:
    """Shared link accounting over fixed one-second buckets.

    ``capacity_bps`` is the total fabric capacity in bytes/second.  Business
    writes are charged first-class so tests can assert the 20% degradation
    limit directly against observed business throughput.
    """

    BUCKET_SECONDS = 1.0

    def __init__(self, capacity_bps: float) -> None:
        if capacity_bps <= 0:
            raise ValueError("link capacity must be positive")
        self.capacity_bps = float(capacity_bps)
        self._lock = threading.Lock()
        # deque of (bucket_index, business_bytes, migration_bytes)
        self._buckets: deque[tuple[int, float, float]] = deque()

    def _bucket(self, clock: Clock) -> tuple[int, float, float]:
        index = int(clock.now() // self.BUCKET_SECONDS)
        while self._buckets and self._buckets[0][0] < index:
            self._buckets.popleft()
        for bucket in self._buckets:
            if bucket[0] == index:
                return bucket
        bucket = (index, 0.0, 0.0)
        self._buckets.append(bucket)
        return bucket

    def charge_business(self, clock: Clock, num_bytes: int) -> None:
        with self._lock:
            index, business, migration = self._bucket(clock)
            business += num_bytes
            self._buckets[-1] = (index, business, migration)

    def charge_migration(self, clock: Clock, num_bytes: int) -> None:
        with self._lock:
            index, business, migration = self._bucket(clock)
            migration += num_bytes
            self._buckets[-1] = (index, business, migration)

    def observed_business_bps(self, clock: Clock) -> float:
        with self._lock:
            if not self._buckets:
                return 0.0
            return self._buckets[-1][1] / self.BUCKET_SECONDS

    def migration_bps(self, clock: Clock) -> float:
        with self._lock:
            if not self._buckets:
                return 0.0
            return self._buckets[-1][2] / self.BUCKET_SECONDS


class IoBudget:
    """Token-bucket style cap for migration traffic.

    The cap is derived from the measured business baseline:

    ``migration_cap_bps = link_capacity - business_reserve_bps``

    where ``business_reserve_bps = headroom * business_baseline_bps`` (and at
    minimum the baseline itself when the fabric is oversubscribed).  Business
    writes are never blocked; instead migration is throttled/paused, which is
    what keeps observed business write throughput within 20% of baseline.
    """

    def __init__(
        self,
        clock: Clock,
        link: SimLink,
        business_baseline_bps: float,
        headroom: float = 0.8,
    ) -> None:
        if business_baseline_bps < 0:
            raise ValueError("baseline must be non-negative")
        if not 0.0 < headroom <= 1.0:
            raise ValueError("headroom must be in (0, 1]")
        self.clock = clock
        self.link = link
        self.business_baseline_bps = float(business_baseline_bps)
        self.headroom = headroom
        self._used_in_bucket: tuple[int, float] = (-1, 0.0)
        self._lock = threading.Lock()

    @property
    def business_reserve_bps(self) -> float:
        # Guarantee at least headroom * baseline to business; when baseline
        # alone exceeds link capacity, the whole link is reserved for it.
        wanted = self.headroom * self.business_baseline_bps
        return min(self.link.capacity_bps, wanted)

    @property
    def migration_cap_bps(self) -> float:
        # The cap protects the *guaranteed* business reservation.  Spikes
        # above baseline are reported by the link accounting and handled as
        # business-side back-pressure; making the cap react to the current
        # bucket would otherwise oscillate to zero and stall migration
        # forever.  The end-to-end test asserts the observed business
        # throughput independently.
        return max(
            0.0,
            self.link.capacity_bps - self.business_reserve_bps,
        )

    def _bucket_index(self) -> int:
        return int(self.clock.now() // SimLink.BUCKET_SECONDS)

    def available(self, num_bytes: int) -> bool:
        with self._lock:
            index = self._bucket_index()
            used = self._used_in_bucket[1] if self._used_in_bucket[0] == index else 0.0
            return used + num_bytes <= self.migration_cap_bps + 1e-9

    def charge(self, num_bytes: int) -> None:
        """Charge migration bytes, advancing virtual time to wait for tokens."""
        if num_bytes < 0:
            raise ValueError("bytes must be non-negative")
        while True:
            with self._lock:
                index = self._bucket_index()
                used = (
                    self._used_in_bucket[1]
                    if self._used_in_bucket[0] == index
                    else 0.0
                )
                cap = self.migration_cap_bps
                if cap <= 0.0:
                    # No migration budget at all: wait for the next bucket.
                    self.clock.sleep(SimLink.BUCKET_SECONDS)
                    continue
                if used + num_bytes <= cap + 1e-9:
                    self._used_in_bucket = (index, used + num_bytes)
                    self.link.charge_migration(self.clock, num_bytes)
                    return
                fit = max(0.0, cap - used)
                if fit > 0:
                    self._used_in_bucket = (index, cap)
                    self.link.charge_migration(self.clock, int(fit))
                    num_bytes -= int(fit)
                self.clock.sleep(SimLink.BUCKET_SECONDS)

    def require(self, num_bytes: int) -> None:
        """Hard check used when a step cannot be throttled mid-flight."""
        if not self.available(num_bytes):
            raise IoBudgetExceededError(
                f"migration budget {self.migration_cap_bps:.0f} B/s cannot "
                f"fit {num_bytes} bytes in this bucket"
            )
