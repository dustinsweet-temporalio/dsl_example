"""
Worker process.

Registers the InnerWorkflow and all known activities against the task queue.
This is the only place where activity functions need to be explicitly listed.
When a new activity is added to the library, add it here too.
"""
import asyncio
import concurrent.futures
from temporalio.client import Client
from temporalio.worker import Worker

from build_activities import (
    call_build_service,
    config_resources,
    pack_artifacts,
    unpack_objects,
    wait_for_result,
)
from inner_workflow import InnerWorkflow

TASK_QUEUE = "inner-workflow-queue"


async def main():
    client = await Client.connect("localhost:7233")

    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as activity_executor:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[InnerWorkflow],
            activities=[
                unpack_objects,
                config_resources,
                call_build_service,
                wait_for_result,
                pack_artifacts,
            ],
            activity_executor=activity_executor,
        )
        print(f"Worker running on task queue: {TASK_QUEUE}")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
