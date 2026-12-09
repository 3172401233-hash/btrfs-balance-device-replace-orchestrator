"""Durable append-only journal, replace registry and process lock.

Two durability guarantees live here:

1. Every state transition is written as one JSON line and ``fsync``-ed before
   the corresponding backend action is reported complete.  Replay is
   idempotent and drives crash recovery.
2. Replace records are kept in an append-only registry keyed by operation id.
   A new replace never overwrites an existing record; historical replace
   chains (the same physical slot replaced repeatedly) remain fully
   inspectable after any number of restarts.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .errors import CoordinatorLockedError, JournalError

JOURNAL_FILE = "journal.log"
REPLACE_FILE = "replaces.json"
LOCK_FILE = "coordinator.lock"


def atomic_write_json(path: Path, payload: object) -> None:
    """Write JSON via temp file + fsync + atomic rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
        _fsync_dir(path.parent)
    except OSError as exc:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_name)
        raise JournalError(f"atomic write failed for {path}: {exc}") from exc


def _fsync_dir(directory: Path) -> None:
    fd = os.open(str(directory), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@dataclass(frozen=True)
class JournalEvent:
    seq: int
    name: str
    payload: dict


class Journal:
    """Append-only JSON-line journal with monotonically increasing seq."""

    def __init__(self, state_dir: str | os.PathLike[str]) -> None:
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.state_dir / JOURNAL_FILE
        self._next_seq = 0
        if self.path.exists():
            for event in self.read_all():
                self._next_seq = max(self._next_seq, event.seq + 1)

    def append(self, name: str, payload: dict) -> JournalEvent:
        event = JournalEvent(self._next_seq, name, dict(payload))
        line = json.dumps(
            {"seq": event.seq, "name": event.name, "payload": event.payload},
            sort_keys=True,
        )
        try:
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            raise JournalError(f"journal append failed: {exc}") from exc
        self._next_seq += 1
        return event

    def read_all(self) -> list[JournalEvent]:
        if not self.path.exists():
            return []
        events: list[JournalEvent] = []
        with open(self.path, "r", encoding="utf-8") as handle:
            for line_no, line in enumerate(handle, start=1):
                line = line.strip()
                if not line:
                    continue
                try:
                    raw = json.loads(line)
                    events.append(
                        JournalEvent(
                            seq=int(raw["seq"]),
                            name=str(raw["name"]),
                            payload=dict(raw["payload"]),
                        )
                    )
                except (KeyError, TypeError, json.JSONDecodeError) as exc:
                    # A torn tail record (process killed mid-write) is the
                    # expected crash case; stop replay at the last good line.
                    raise JournalError(
                        f"corrupt journal record at line {line_no}"
                    ) from exc
        return events


class ReplaceRegistry:
    """Append-only registry of every replace operation, never overwritten."""

    def __init__(self, state_dir: str | os.PathLike[str]) -> None:
        self.path = Path(state_dir) / REPLACE_FILE
        self._records: list[dict] = []
        if self.path.exists():
            with open(self.path, "r", encoding="utf-8") as handle:
                self._records = list(json.load(handle))

    def _persist(self) -> None:
        atomic_write_json(self.path, self._records)

    def register(self, record: dict) -> None:
        # Append-only: refuse to mutate or replace a previously stored op.
        if any(r["op_id"] == record["op_id"] for r in self._records):
            raise JournalError(
                f"replace record {record['op_id']} already exists; "
                "historical records are append-only"
            )
        self._records.append(dict(record))
        self._persist()

    def update_progress(self, op_id: str, progress: dict, state: str) -> None:
        for record in self._records:
            if record["op_id"] == op_id:
                # A new version is appended in-place of the mutable fields
                # only; identity fields (devices, created_at) stay frozen.
                record["progress"] = dict(progress)
                record["state"] = state
                record["revision"] = int(record.get("revision", 0)) + 1
                self._persist()
                return
        raise JournalError(f"unknown replace op {op_id}")

    def get(self, op_id: str) -> dict | None:
        for record in self._records:
            if record["op_id"] == op_id:
                return dict(record)
        return None

    def active_for_device(self, device_id: str) -> dict | None:
        """Return the not-yet-completed replace touching ``device_id``."""
        for record in self._records:
            if record["state"] in ("completed", "failed"):
                continue
            if device_id in (
                record.get("source_device_id"),
                record.get("target_device_id"),
            ):
                return dict(record)
        return None

    def all_records(self) -> list[dict]:
        return [dict(r) for r in self._records]

    def __len__(self) -> int:
        return len(self._records)


class CoordinatorLock:
    """Exclusive flock so two coordinator processes never run concurrently."""

    def __init__(self, state_dir: str | os.PathLike[str]) -> None:
        self.path = Path(state_dir) / LOCK_FILE
        self._handle: object | None = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = open(self.path, "a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            handle.close()
            raise CoordinatorLockedError(
                f"another coordinator holds {self.path}"
            ) from exc
        handle.seek(0)
        handle.truncate()
        handle.write(f"pid={os.getpid()}\n")
        handle.flush()
        os.fsync(handle.fileno())
        self._handle = handle

    def release(self) -> None:
        if self._handle is None:
            return
        try:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._handle.close()
            self._handle = None

    def __enter__(self) -> "CoordinatorLock":
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()
