"""
Reconciler — closes out workflow rows the interceptor never got to.

Workflow-side interceptors do NOT run for server-side terminal events:
  - Termination (via UI or terminate API)
  - Workflow timeout
  - Workflow task failure that exhausts retries and closes the workflow

The status service will have those workflows stuck as "running" forever
because no worker code executes on close. This reconciler sweeps stale
rows, calls DescribeWorkflowExecution against Temporal, and closes them
out if Temporal reports the workflow closed.

Design notes:
  - DescribeWorkflowExecution is NOT billed as an Action. Reconciling
    frequently is cheap; the only constraint is namespace RPS.
  - Reconciling an already-closed sink row is a no-op.
  - Run as its own process — or, ironically, as a Temporal Schedule.

For the demo this reads the status_server via HTTP and writes back via
the same ingest endpoints, keeping the story unified. In production the
reconciler would talk directly to the DB.
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import datetime, timedelta

import httpx
from temporalio.client import Client, WorkflowExecutionStatus

from status_sink import WorkflowStatus, now

log = logging.getLogger(__name__)

STATUS_SERVICE_URL = os.getenv("STATUS_SERVICE_URL", "http://localhost:8000")
STALE_AFTER = timedelta(minutes=15)
SWEEP_INTERVAL = timedelta(seconds=30)


_TERMINAL = {
    WorkflowExecutionStatus.COMPLETED: "completed",
    WorkflowExecutionStatus.FAILED: "failed",
    WorkflowExecutionStatus.CANCELED: "canceled",
    WorkflowExecutionStatus.TERMINATED: "terminated",
    WorkflowExecutionStatus.TIMED_OUT: "timed_out",
}


async def find_stale(http: httpx.AsyncClient) -> list[dict]:
    r = await http.get(f"{STATUS_SERVICE_URL}/api/workflows")
    r.raise_for_status()
    rows = r.json()
    cutoff = now() - STALE_AFTER
    stale = []
    for row in rows:
        if row["status"] != "running":
            continue
        started = datetime.fromisoformat(row["started_at"])
        if started < cutoff:
            stale.append(row)
    return stale


async def reconcile_one(client: Client, http: httpx.AsyncClient, row: dict) -> None:
    workflow_id = row["workflow_id"]
    run_id = row["run_id"]
    try:
        handle = client.get_workflow_handle(workflow_id, run_id=run_id or None)
        desc = await handle.describe()
    except Exception as e:  # noqa: BLE001
        log.warning("describe failed for %s/%s: %r", workflow_id, run_id, e)
        return

    if desc.status not in _TERMINAL:
        return  # still running per Temporal — leave the row alone

    mapped = _TERMINAL[desc.status]
    log.info(
        "reconciler: closing %s/%s (temporal=%s -> %s)",
        workflow_id, run_id, desc.status.name, mapped,
    )
    ended = desc.close_time or now()
    await http.post(
        f"{STATUS_SERVICE_URL}/ingest/workflow",
        json=WorkflowStatus(
            workflow_id=workflow_id,
            run_id=run_id,
            workflow_type=row["workflow_type"],
            status=mapped,
            started_at=datetime.fromisoformat(row["started_at"]),
            ended_at=ended,
        ).to_dict(),
    )


async def sweep(client: Client, http: httpx.AsyncClient) -> None:
    stale = await find_stale(http)
    if not stale:
        return
    log.info("reconciler: sweeping %d stale rows", len(stale))
    sem = asyncio.Semaphore(20)

    async def bounded(row: dict) -> None:
        async with sem:
            try:
                await reconcile_one(client, http, row)
            except Exception as e:  # noqa: BLE001
                log.warning("reconcile failed: %r", e)

    await asyncio.gather(*(bounded(r) for r in stale))


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    client = await Client.connect("localhost:7233")
    log.info("reconciler running; sweep every %s", SWEEP_INTERVAL)
    async with httpx.AsyncClient(timeout=5.0) as http:
        while True:
            try:
                await sweep(client, http)
            except Exception as e:  # noqa: BLE001
                log.warning("sweep failed: %r", e)
            await asyncio.sleep(SWEEP_INTERVAL.total_seconds())


if __name__ == "__main__":
    asyncio.run(main())
