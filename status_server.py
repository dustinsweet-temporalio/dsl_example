"""
Status Server — the pane-of-glass backend.

Two responsibilities:
  1. Ingest lifecycle events from the worker (POST /ingest/*).
  2. Stream them to the UI over Server-Sent Events (GET /events).

For the demo the store is in-memory. In production this is the layer that
would write to Postgres (or Redis, or a stream like Kafka) and the UI
would read from a proper query interface. The SSE fan-out pattern here
maps cleanly onto Postgres LISTEN/NOTIFY or a Redis pub/sub if you want to
keep the same shape but with a real DB behind it.

Run: python status_server.py
"""
from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

from status_sink import ActivityStatus, InMemoryStatusSink, WorkflowStatus

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("status_server")

app = FastAPI()
sink = InMemoryStatusSink()

WEB_DIR = Path(__file__).parent / "web"


# ---------------------------------------------------------------------------
# Ingest — worker POSTs lifecycle events here.
# ---------------------------------------------------------------------------

def _parse_workflow(payload: dict) -> WorkflowStatus:
    from datetime import datetime
    return WorkflowStatus(
        workflow_id=payload["workflow_id"],
        run_id=payload["run_id"],
        workflow_type=payload["workflow_type"],
        status=payload["status"],
        started_at=datetime.fromisoformat(payload["started_at"]),
        ended_at=datetime.fromisoformat(payload["ended_at"]) if payload.get("ended_at") else None,
        error=payload.get("error"),
    )


def _parse_activity(payload: dict) -> ActivityStatus:
    from datetime import datetime
    def _dt(k):
        v = payload.get(k)
        return datetime.fromisoformat(v) if v else None
    return ActivityStatus(
        workflow_id=payload["workflow_id"],
        run_id=payload["run_id"],
        activity_id=payload["activity_id"],
        activity_type=payload["activity_type"],
        attempt=payload["attempt"],
        status=payload["status"],
        scheduled_at=_dt("scheduled_at"),
        started_at=_dt("started_at"),
        ended_at=_dt("ended_at"),
        error=payload.get("error"),
    )


@app.post("/ingest/workflow")
async def ingest_workflow(payload: dict) -> dict:
    s = _parse_workflow(payload)
    if s.ended_at:
        await sink.workflow_ended(s)
    else:
        await sink.workflow_started(s)
    return {"ok": True}


@app.post("/ingest/activity")
async def ingest_activity(payload: dict) -> dict:
    s = _parse_activity(payload)
    if s.status in ("completed", "failed"):
        await sink.activity_ended(s)
    else:
        await sink.activity_started(s)
    return {"ok": True}


# ---------------------------------------------------------------------------
# Reads — the UI's initial page load and drill-in queries.
# ---------------------------------------------------------------------------

@app.get("/api/workflows")
async def list_workflows() -> JSONResponse:
    rows = await sink.list_workflows()
    return JSONResponse([r.to_dict() for r in rows])


@app.get("/api/workflows/{workflow_id}/{run_id}/activities")
async def list_activities(workflow_id: str, run_id: str) -> JSONResponse:
    rows = await sink.list_activities(workflow_id, run_id)
    return JSONResponse([r.to_dict() for r in rows])


# ---------------------------------------------------------------------------
# SSE — the live channel.
#
# Each connected browser opens one GET /events stream. When any worker
# POSTs an event, the sink broadcasts it into every subscriber queue and
# this generator yields it to the browser. Simple, no polling.
# ---------------------------------------------------------------------------

@app.get("/events")
async def events(request: Request) -> StreamingResponse:
    async def stream():
        queue = sink.subscribe()
        try:
            # Send a hello event so the client knows the connection is live.
            yield "event: hello\ndata: {}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"event: {event['kind']}\ndata: {json.dumps(event['data'])}\n\n"
                except asyncio.TimeoutError:
                    # Heartbeat comment to keep the connection open through proxies.
                    yield ": keepalive\n\n"
        finally:
            sink.unsubscribe(queue)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # disable buffering in nginx if present
        },
    )


# ---------------------------------------------------------------------------
# Static UI.
# ---------------------------------------------------------------------------

@app.get("/")
async def index() -> FileResponse:
    return FileResponse(WEB_DIR / "index.html")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
