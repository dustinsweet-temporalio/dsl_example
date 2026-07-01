"""
Web listener backend.

A browser can't talk to Temporal directly, so this thin FastAPI app is the
bridge: it lists InnerWorkflow executions for the dropdown, and for a selected
Workflow Id it subscribes to that Workflow's "status" stream and forwards each
event to the browser as Server-Sent Events (SSE).

Run it (in its own terminal, after the worker):
    pip install "temporalio>=1.27.0" fastapi uvicorn
    python web_server.py
Then open http://localhost:8000
"""
import asyncio
import json
from pathlib import Path

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse, StreamingResponse
from temporalio.client import Client
from temporalio.contrib.workflow_streams import WorkflowStreamClient

from inner_workflow import StatusEvent

app = FastAPI()
_client: Client | None = None


async def temporal() -> Client:
    global _client
    if _client is None:
        _client = await Client.connect("localhost:7233")
    return _client


@app.get("/")
async def index():
    return FileResponse(Path(__file__).parent / "index.html")


@app.get("/workflows")
async def workflows():
    """List InnerWorkflow executions so the UI can offer them for selection."""
    client = await temporal()
    out = []
    async for wf in client.list_workflows("WorkflowType = 'InnerWorkflow'"):
        out.append({"id": wf.id, "status": wf.status.name})
    return out


@app.get("/stream/{workflow_id}")
async def stream(workflow_id: str):
    """Subscribe to a Workflow's status stream and relay it as SSE."""
    client = await temporal()

    async def events():
        stream_client = WorkflowStreamClient.create(client, workflow_id=workflow_id)
        try:
            # from_offset=0 so a UI that connects late still replays the whole run.
            async for item in stream_client.subscribe(
                ["status"], from_offset=0, result_type=StatusEvent
            ):
                evt: StatusEvent = item.data
                yield f"data: {json.dumps(evt.__dict__)}\n\n"
                if evt.state == "Finished":
                    break
        except Exception as e:
            yield f"data: {json.dumps({'state': 'Error', 'activity': str(e)})}\n\n"

    return StreamingResponse(events(), media_type="text/event-stream")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
