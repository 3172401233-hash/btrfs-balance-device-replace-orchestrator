"""Journal replay, replace registry append-only rules and process lock."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from orchestrator.errors import CoordinatorLockedError, JournalError
from orchestrator.journal import CoordinatorLock, Journal, ReplaceRegistry


class JournalTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_seq_monotonic_across_reopen(self) -> None:
        journal = Journal(self.state_dir)
        journal.append("a", {"x": 1})
        journal.append("a", {"x": 2})
        del journal
        reopened = Journal(self.state_dir)
        event = reopened.append("a", {"x": 3})
        self.assertEqual(event.seq, 2)
        self.assertEqual([e.seq for e in reopened.read_all()], [0, 1, 2])

    def test_registry_is_append_only(self) -> None:
        registry = ReplaceRegistry(self.state_dir)
        record = {
            "op_id": "op1",
            "state": "running",
            "source_device_id": "d0",
            "target_device_id": "d1",
            "created_at": 0.0,
            "deadline": 10.0,
        }
        registry.register(record)
        with self.assertRaises(JournalError):
            registry.register(dict(record))
        registry.update_progress("op1", {"c1": "done"}, "completed")
        del registry
        reopened = ReplaceRegistry(self.state_dir)
        stored = reopened.get("op1")
        self.assertEqual(stored["state"], "completed")
        self.assertEqual(stored["revision"], 1)
        # Identity fields remain frozen after progress updates.
        self.assertEqual(stored["source_device_id"], "d0")
        self.assertEqual(len(reopened), 1)

    def test_active_replace_conflict_detection(self) -> None:
        registry = ReplaceRegistry(self.state_dir)
        registry.register(
            {
                "op_id": "op1",
                "state": "running",
                "source_device_id": "d0",
                "target_device_id": "d1",
                "created_at": 0.0,
                "deadline": 10.0,
            }
        )
        self.assertIsNotNone(registry.active_for_device("d0"))
        registry.update_progress("op1", {}, "completed")
        self.assertIsNone(registry.active_for_device("d0"))

    def test_coordinator_lock_is_exclusive(self) -> None:
        first = CoordinatorLock(self.state_dir)
        second = CoordinatorLock(self.state_dir)
        first.acquire()
        with self.assertRaises(CoordinatorLockedError):
            second.acquire()
        first.release()
        second.acquire()
        second.release()

    def test_torn_tail_record_is_reported_not_silently_ignored(self) -> None:
        journal = Journal(self.state_dir)
        journal.append("ok", {"v": 1})
        with open(journal.path, "a", encoding="utf-8") as handle:
            handle.write('{"seq": 1, "name": "broken", "payloa')
        del journal
        with self.assertRaises(JournalError):
            Journal(self.state_dir)


if __name__ == "__main__":
    unittest.main()
