"""
Inner workflow — the dynamic interpreter.

This is the adapter between the job API (defined by the scheduler/DB schema)
and whatever activities need to run. It receives a JobConfig whose steps list
was rendered from the DSL by an external tool. It does not know or care which
activities are in the list — it just dispatches them by name.

Determinism note: the step list comes from workflow input, which is fixed in
the first event in history. Iterating over it and calling execute_activity in
the same order on every replay is fully deterministic.

Streaming note: the workflow also hosts a Workflow Stream (Public Preview,
temporalio>=1.27.0) and publishes a "Starting"/"Completed" status event around
each activity. External subscribers (the web UI in web_server.py) follow the
job's progress in real time by long-polling the stream by Workflow Id.
"""
import asyncio
from dataclasses import dataclass, field
from datetime import timedelta
from temporalio import workflow
from temporalio.contrib.workflow_streams import WorkflowStream


@dataclass
class StepConfig:
    activity: str           # matches the @activity.defn function name
    args: dict = field(default_factory=dict)
    timeout_seconds: int = 300


@dataclass
class JobConfig:
    job_id: str
    steps: list[StepConfig]


# --- Workflow Streams: event type published on the "status" topic ---
# One event per activity boundary. The UI renders `f"{state}: {activity}"`,
# e.g. "Starting: unpack_objects", "Completed: unpack_objects".
@dataclass
class StatusEvent:
    state: str              # "Starting" | "Completed" | "Finished"
    activity: str = ""      # activity name; empty on the terminal "Finished" event
    step: int = 0
    total: int = 0


# How long to keep the stream's handlers alive after the last event, so a
# connected subscriber has time to long-poll the terminal event before the
# Workflow closes (a closed Workflow can no longer serve stream Updates).
STREAM_DRAIN = timedelta(seconds=10)


@workflow.defn
class InnerWorkflow:
    # --- Workflow Streams: construct the stream in @workflow.init, not @workflow.run.
    # The stream's Signal/Update/Query handlers must be registered before the first
    # publish Signal can arrive. The init signature mirrors the run signature.
    @workflow.init
    def __init__(self, config: JobConfig) -> None:
        self.stream = WorkflowStream()
        self.status = self.stream.topic("status", type=StatusEvent)

    @workflow.run
    async def run(self, config: JobConfig) -> dict:
        results = []
        total = len(config.steps)

        for i, step in enumerate(config.steps):
            workflow.logger.info(
                f"[{config.job_id}] step {i + 1}/{total}: {step.activity}"
            )

            # --- Workflow Streams: announce the activity is starting.
            # publish() appends synchronously to the in-memory log; it's
            # immediately available to subscribers on their next poll.
            self.status.publish(
                StatusEvent(state="Starting", activity=step.activity, step=i + 1, total=total)
            )

            # The key line: execute an activity by its string name.
            # The workflow has no import-time knowledge of these functions.
            # The step list drives everything — this is the dynamic dispatch.
            result = await workflow.execute_activity(
                step.activity,                              # <-- name as string
                args=[step.args],
                start_to_close_timeout=timedelta(seconds=step.timeout_seconds),
            )

            # --- Workflow Streams: announce the activity completed.
            self.status.publish(
                StatusEvent(state="Completed", activity=step.activity, step=i + 1, total=total)
            )

            results.append({
                "step": i + 1,
                "activity": step.activity,
                "result": result,
            })

        # --- Workflow Streams: terminal event, then a short drain window so a
        # connected UI reliably receives it before the Workflow closes.
        self.status.publish(StatusEvent(state="Finished", step=total, total=total))
        await asyncio.sleep(STREAM_DRAIN.total_seconds())

        return {
            "job_id": config.job_id,
            "status": "complete",
            "steps_completed": len(results),
            "results": results,
        }
