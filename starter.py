"""
Starter — loads job_config.json and submits it to the InnerWorkflow.

Also POSTs the initial workflow row to the status service so the pane-of-
glass shows the workflow as "running" from t=0. This is the
"client-driven lifecycle write" alternative to writing workflow lifecycle
from a workflow-side interceptor — safer because it's outside the workflow
sandbox and can be done with normal I/O.
"""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path

import httpx
from temporalio.client import Client

from inner_workflow import InnerWorkflow, JobConfig, StepConfig
from status_sink import WorkflowStatus, now

TASK_QUEUE = "inner-workflow-queue"
STATUS_SERVICE_URL = os.getenv("STATUS_SERVICE_URL", "http://localhost:8000")


async def main() -> None:
    config_path = Path(__file__).parent / "job_config.json"
    with open(config_path) as f:
        raw = json.load(f)

    config = JobConfig(
        job_id=raw["job_id"],
        steps=[
            StepConfig(
                activity=step["activity"],
                args=step.get("args", {}),
                timeout_seconds=step.get("timeout_seconds", 300),
            )
            for step in raw["steps"]
        ],
    )

    client = await Client.connect("localhost:7233")

    workflow_id = f"inner-wf-{config.job_id}-{uuid.uuid4()}"
    print(f"Starting workflow: {workflow_id}")

    # Fire-and-forget style: start the workflow, get the handle so we can
    # capture the run_id, then write the "running" row to the status service.
    handle = await client.start_workflow(
        InnerWorkflow.run,
        config,
        id=workflow_id,
        task_queue=TASK_QUEUE,
    )
    async with httpx.AsyncClient(timeout=2.0) as http:
        await http.post(
            f"{STATUS_SERVICE_URL}/ingest/workflow",
            json=WorkflowStatus(
                workflow_id=workflow_id,
                run_id=handle.result_run_id or handle.first_execution_run_id or "",
                workflow_type="InnerWorkflow",
                status="running",
                started_at=now(),
            ).to_dict(),
        )
    print(f"Started. Watch it live at {STATUS_SERVICE_URL}")

    # Wait for completion so the demo prints the final result.
    result = await handle.result()
    print(json.dumps(result, indent=2, default=str))

    # Mark it complete in the status service so the UI reflects the final state.
    async with httpx.AsyncClient(timeout=2.0) as http:
        await http.post(
            f"{STATUS_SERVICE_URL}/ingest/workflow",
            json=WorkflowStatus(
                workflow_id=workflow_id,
                run_id=handle.result_run_id or handle.first_execution_run_id or "",
                workflow_type="InnerWorkflow",
                status="completed",
                started_at=now(),
                ended_at=now(),
            ).to_dict(),
        )


if __name__ == "__main__":
    asyncio.run(main())
