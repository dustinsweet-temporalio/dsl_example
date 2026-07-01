"""
Status Sink — the interface which must be implemented to project workflow/activity
state into a separate datastore.

The interceptor talks to this interface only. Swap the reference in-memory impl
for a Postgres/Redis/whatever adapter without touching interceptor code.

Design notes:
  - All methods are async so the sink can use an async DB driver without
    blocking activity threads. If the DB client is sync, wrap it with
    asyncio.to_thread — but don't make the activity wait synchronously for
    slow writes.
  - Writes are idempotent by (workflow_id, run_id, activity_id, attempt).
    Retries and duplicate deliveries produce the same final row.
  - Failure of the sink MUST NOT fail the activity. The interceptor wraps
    every sink call in try/except and logs.

For the demo, the sink lives inside the status_server process and the
worker POSTs to it over HTTP (see interceptors.py -> HttpStatusSink). In
production this would be a shared DB, and both worker and UI backend would
read/write against that DB directly.
"""
from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Protocol


# ---------------------------------------------------------------------------
# Data model — what a row in the status store looks like.
# ---------------------------------------------------------------------------

@dataclass
class WorkflowStatus:
    workflow_id: str
    run_id: str
    workflow_type: str
    status: str  # "running" | "completed" | "failed" | "canceled" | "terminated"
    started_at: datetime
    ended_at: datetime | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        d = asdict(self)
        d["started_at"] = self.started_at.isoformat()
        if self.ended_at:
            d["ended_at"] = self.ended_at.isoformat()
        return d


@dataclass
class ActivityStatus:
    workflow_id: str
    run_id: str
    activity_id: str
    activity_type: str
    attempt: int
    status: str  # "scheduled" | "started" | "completed" | "failed"
    scheduled_at: datetime | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    error: str | None = None

    def to_dict(self) -> dict:
        d = asdict(self)
        for k in ("scheduled_at", "started_at", "ended_at"):
            v = getattr(self, k)
            d[k] = v.isoformat() if v else None
        return d


# ---------------------------------------------------------------------------
# The interface. Needs to be implemented against the real store.
# ---------------------------------------------------------------------------

class StatusSink(Protocol):
    async def workflow_started(self, s: WorkflowStatus) -> None: ...
    async def workflow_ended(self, s: WorkflowStatus) -> None: ...
    async def activity_started(self, s: ActivityStatus) -> None: ...
    async def activity_ended(self, s: ActivityStatus) -> None: ...


# ---------------------------------------------------------------------------
# Reference in-memory implementation, used by the status_server.
# ---------------------------------------------------------------------------

class InMemoryStatusSink:
    def __init__(self) -> None:
        self._workflows: dict[tuple[str, str], WorkflowStatus] = {}
        self._activities: dict[tuple[str, str, str, int], ActivityStatus] = {}
        self._lock = asyncio.Lock()
        # Subscribers for SSE. Each is an asyncio.Queue to receive events.
        self._subscribers: set[asyncio.Queue] = set()

    # ---- writes ----
    async def workflow_started(self, s: WorkflowStatus) -> None:
        async with self._lock:
            self._workflows[(s.workflow_id, s.run_id)] = s
        await self._broadcast({"kind": "workflow", "data": s.to_dict()})

    async def workflow_ended(self, s: WorkflowStatus) -> None:
        async with self._lock:
            existing = self._workflows.get((s.workflow_id, s.run_id))
            if existing:
                existing.status = s.status
                existing.ended_at = s.ended_at
                existing.error = s.error
                s = existing
            else:
                self._workflows[(s.workflow_id, s.run_id)] = s
        await self._broadcast({"kind": "workflow", "data": s.to_dict()})

    async def activity_started(self, s: ActivityStatus) -> None:
        async with self._lock:
            self._upsert_activity(s)
            merged = self._activities[(s.workflow_id, s.run_id, s.activity_id, s.attempt)]
        await self._broadcast({"kind": "activity", "data": merged.to_dict()})

    async def activity_ended(self, s: ActivityStatus) -> None:
        async with self._lock:
            self._upsert_activity(s)
            merged = self._activities[(s.workflow_id, s.run_id, s.activity_id, s.attempt)]
        await self._broadcast({"kind": "activity", "data": merged.to_dict()})

    def _upsert_activity(self, s: ActivityStatus) -> None:
        key = (s.workflow_id, s.run_id, s.activity_id, s.attempt)
        existing = self._activities.get(key)
        if existing is None:
            self._activities[key] = s
            return
        if s.scheduled_at and not existing.scheduled_at:
            existing.scheduled_at = s.scheduled_at
        if s.started_at and not existing.started_at:
            existing.started_at = s.started_at
        if s.ended_at:
            existing.ended_at = s.ended_at
        existing.status = s.status
        if s.error:
            existing.error = s.error

    # ---- reads ----
    async def list_workflows(self) -> list[WorkflowStatus]:
        async with self._lock:
            return sorted(
                self._workflows.values(),
                key=lambda w: w.started_at,
                reverse=True,
            )

    async def list_activities(self, workflow_id: str, run_id: str) -> list[ActivityStatus]:
        async with self._lock:
            return sorted(
                (v for k, v in self._activities.items()
                 if k[0] == workflow_id and k[1] == run_id),
                key=lambda a: (a.activity_id, a.attempt),
            )

    # ---- SSE plumbing ----
    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=1024)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    async def _broadcast(self, event: dict) -> None:
        for q in list(self._subscribers):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                # Slow subscriber — drop them rather than blocking the writer.
                self._subscribers.discard(q)


def now() -> datetime:
    """UTC timestamp helper."""
    return datetime.now(timezone.utc)
