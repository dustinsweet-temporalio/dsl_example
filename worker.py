"""
Worker process.

The only change vs the original dsl_example worker is the addition of
`interceptors=[StatusInterceptor(...)]` and the sink construction. Every
`execute_activity` call in every workflow this worker hosts will now be
observed and projected into the status service.
"""
from __future__ import annotations

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from build_activities import ALL_ACTIVITIES
from inner_workflow import InnerWorkflow
from interceptors import HttpStatusSink, StatusInterceptor

TASK_QUEUE = "inner-workflow-queue"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


async def main() -> None:
    client = await Client.connect("localhost:7233")

    # The sink is the one line to change for production. Swap
    # HttpStatusSink for your Postgres/Redis/DynamoDB implementation of
    # the StatusSink protocol.
    sink = HttpStatusSink()

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[InnerWorkflow],
        activities=ALL_ACTIVITIES,
        interceptors=[StatusInterceptor(sink=sink)],
    )
    print(f"Worker running on task queue: {TASK_QUEUE}")
    try:
        await worker.run()
    finally:
        await sink.close()


if __name__ == "__main__":
    asyncio.run(main())
