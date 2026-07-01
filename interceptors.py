"""
Interceptors for projecting workflow/activity lifecycle into an external
status store.

Two interceptor surfaces are wired in here:

  1. WorkflowOutboundInterceptor.start_activity
       - Runs in the workflow sandbox. Adds `scheduled_at` to headers so the
         activity side knows when the workflow decided to schedule this
         attempt. NEVER writes to a DB from here — workflow-side interceptors
         run during replay and any I/O would be a non-determinism trap.

  2. ActivityInboundInterceptor.execute_activity
       - Runs in the activity context on the worker. NOT affected by replay.
         Writes the "started" event to the status sink the instant the worker
         picks up the task, then wraps `next.execute_activity(input)` in
         try/except so both success and failure paths record an "ended" row.
         Exceptions are re-raised unchanged so Temporal's retry/failure
         semantics are preserved exactly.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime

import httpx
from temporalio import activity, workflow
from temporalio.api.common.v1 import Payload
from temporalio.converter import default
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    ExecuteWorkflowInput,
    Interceptor,
    StartActivityInput,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
    WorkflowOutboundInterceptor,
)

from status_sink import ActivityStatus, StatusSink, now

log = logging.getLogger(__name__)

# Header key used to propagate the scheduled-at timestamp from workflow to
# activity. Namespaced so it doesn't collide with tracing headers or user
# headers.
SCHEDULED_AT_HEADER = "workflow.status.scheduled_at"


# ---------------------------------------------------------------------------
# HTTP sink — how the worker talks to the status_server in the demo.
#
# In production this would be a direct DB client (asyncpg, aioredis, etc.).
# The interface is identical, which is the point of the StatusSink protocol.
# ---------------------------------------------------------------------------

class HttpStatusSink:
    """StatusSink impl that POSTs events to the demo status_server."""

    def __init__(self, base_url: str | None = None):
        self._base = base_url or os.getenv("STATUS_SERVICE_URL", "http://localhost:8000")
        # Short timeout — the status sink is best-effort, not on the critical path.
        self._client = httpx.AsyncClient(timeout=2.0)

    async def workflow_started(self, s) -> None:
        await self._post("/ingest/workflow", s.to_dict())

    async def workflow_ended(self, s) -> None:
        await self._post("/ingest/workflow", s.to_dict())

    async def activity_started(self, s) -> None:
        await self._post("/ingest/activity", s.to_dict())

    async def activity_ended(self, s) -> None:
        await self._post("/ingest/activity", s.to_dict())

    async def _post(self, path: str, payload: dict) -> None:
        await self._client.post(f"{self._base}{path}", json=payload)

    async def close(self) -> None:
        await self._client.aclose()


# ---------------------------------------------------------------------------
# Activity-inbound interceptor — the important one. Writes to the sink.
# ---------------------------------------------------------------------------

class _StatusActivityInboundInterceptor(ActivityInboundInterceptor):
    def __init__(self, next_i: ActivityInboundInterceptor, sink: StatusSink):
        super().__init__(next_i)
        self._sink = sink

    async def execute_activity(self, input: ExecuteActivityInput):
        info = activity.info()
        scheduled_at = _read_scheduled_at_header(input)

        started = ActivityStatus(
            workflow_id=info.workflow_id,
            run_id=info.workflow_run_id,
            activity_id=info.activity_id,
            activity_type=info.activity_type,
            attempt=info.attempt,
            status="started",
            scheduled_at=scheduled_at,
            started_at=now(),
        )
        await _safe(self._sink.activity_started(started))

        try:
            result = await self.next.execute_activity(input)
        except BaseException as e:
            # Record the failure, then re-raise unchanged. Temporal decides
            # whether this is retryable based on the original exception type.
            await _safe(self._sink.activity_ended(ActivityStatus(
                workflow_id=info.workflow_id,
                run_id=info.workflow_run_id,
                activity_id=info.activity_id,
                activity_type=info.activity_type,
                attempt=info.attempt,
                status="failed",
                scheduled_at=scheduled_at,
                started_at=started.started_at,
                ended_at=now(),
                error=repr(e),
            )))
            raise

        await _safe(self._sink.activity_ended(ActivityStatus(
            workflow_id=info.workflow_id,
            run_id=info.workflow_run_id,
            activity_id=info.activity_id,
            activity_type=info.activity_type,
            attempt=info.attempt,
            status="completed",
            scheduled_at=scheduled_at,
            started_at=started.started_at,
            ended_at=now(),
        )))
        return result


# ---------------------------------------------------------------------------
# Workflow-outbound interceptor — tag headers only. No I/O.
# ---------------------------------------------------------------------------

class _StatusWorkflowOutboundInterceptor(WorkflowOutboundInterceptor):
    """Adds a scheduled_at header to every outbound activity start.

    Runs INSIDE THE WORKFLOW SANDBOX. Do not put I/O, DB access, network
    calls, or non-deterministic operations here — this code executes during
    replay and any side effects would corrupt history.
    """

    def start_activity(self, input: StartActivityInput):
        # workflow.now() is replay-safe; datetime.now() is NOT.
        scheduled_at = workflow.now()
        input.headers = {
            **input.headers,
            SCHEDULED_AT_HEADER: default().payload_converter.to_payloads(
                [scheduled_at.isoformat()]
            )[0],
        }
        return self.next.start_activity(input)


# ---------------------------------------------------------------------------
# Workflow-inbound interceptor — SDK metrics only, no DB writes.
#
# Writing workflow-lifecycle rows to the sink from workflow-side code is a
# replay-safety trap. Two clean alternatives:
#
#   (a) The outer job workflow (the one that always wraps InnerWorkflow)
#       schedules a `record_workflow_status` activity in its finally block.
#       That activity writes to the sink. It runs even on failure paths.
#
#   (b) Rely on the reconciler (see reconciler.py) to pick up terminal
#       workflow states by calling DescribeWorkflowExecution periodically.
#
# The template here shows the hook exists and emits an SDK metric so
# operators see workflow-start rates in Prometheus, but does no DB I/O.
# For the demo, starter.py POSTs the initial workflow row to the status
# service directly (client-side), which is the same client-driven pattern
# used by many production systems.
# ---------------------------------------------------------------------------

class _StatusWorkflowInboundInterceptor(WorkflowInboundInterceptor):
    def init(self, outbound):
        self.next.init(_StatusWorkflowOutboundInterceptor(outbound))

    async def execute_workflow(self, input: ExecuteWorkflowInput):
        info = workflow.info()
        meter = workflow.metric_meter()
        meter.create_counter(
            "workflow_started",
            description="Workflows started, tagged by type",
        ).add(1, {"workflow_type": info.workflow_type})
        try:
            result = await self.next.execute_workflow(input)
            meter.create_counter(
                "workflow_completed",
                description="Workflows completed successfully",
            ).add(1, {"workflow_type": info.workflow_type})
            return result
        except BaseException:
            meter.create_counter(
                "workflow_failed",
                description="Workflows that raised out",
            ).add(1, {"workflow_type": info.workflow_type})
            raise


# ---------------------------------------------------------------------------
# The top-level Interceptor that wires the two together.
# ---------------------------------------------------------------------------

class StatusInterceptor(Interceptor):
    """Wires status projection into a Temporal worker.

    Usage:
        sink = HttpStatusSink()  # or your Postgres/Redis impl
        worker = Worker(client, task_queue=..., interceptors=[StatusInterceptor(sink)])
    """

    def __init__(self, sink: StatusSink):
        self._sink = sink

    def intercept_activity(
        self, next_i: ActivityInboundInterceptor
    ) -> ActivityInboundInterceptor:
        return _StatusActivityInboundInterceptor(next_i, self._sink)

    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor]:
        return _StatusWorkflowInboundInterceptor


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def _safe(coro) -> None:
    """Run a sink coroutine, swallowing exceptions with a log line.

    The status projection is best-effort. A sink outage must NEVER fail the
    activity — that would create a real production incident over what is
    fundamentally an observability feature.
    """
    try:
        await coro
    except Exception as e:  # noqa: BLE001 — intentional broad catch
        log.warning("status sink write failed: %r", e)


def _read_scheduled_at_header(input: ExecuteActivityInput) -> datetime | None:
    payload: Payload | None = input.headers.get(SCHEDULED_AT_HEADER)
    if payload is None:
        return None
    try:
        [value] = default().payload_converter.from_payloads([payload])
        return datetime.fromisoformat(value)
    except Exception as e:  # noqa: BLE001
        log.warning("could not decode scheduled_at header: %r", e)
        return None
