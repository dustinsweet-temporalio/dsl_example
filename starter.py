"""
Starter — loads job_config.json and submits it to the InnerWorkflow.

In production this is what the job workflow calls after the scheduler
hands off a rendered DSL config. The JSON came from the DSL renderer;
this code just deserializes it and fires the workflow.
"""
import asyncio
import json
import uuid
from temporalio.client import Client

from inner_workflow import InnerWorkflow, JobConfig, StepConfig

TASK_QUEUE = "inner-workflow-queue"


async def main():
    # Load the rendered job config.
    # In production: the DSL renderer writes this; the job workflow passes it in.
    with open("job_config.json") as f:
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

    result = await client.execute_workflow(
        InnerWorkflow.run,
        config,
        id=f"inner-wf-{config.job_id}-{uuid.uuid4()}",
        task_queue=TASK_QUEUE,
    )

    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
