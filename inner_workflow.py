"""
Inner workflow — the dynamic interpreter.

This is the adapter between the job API (defined by the scheduler/DB schema)
and whatever activities need to run. It receives a JobConfig whose steps list
was rendered from the DSL by an external tool. It does not know or care which
activities are in the list — it just dispatches them by name.

Determinism note: the step list comes from workflow input, which is fixed in
the first event in history. Iterating over it and calling execute_activity in
the same order on every replay is fully deterministic.
"""
from dataclasses import dataclass, field
from datetime import timedelta
from temporalio import workflow


@dataclass
class StepConfig:
    activity: str           # matches the @activity.defn function name
    args: dict = field(default_factory=dict)
    timeout_seconds: int = 300


@dataclass
class JobConfig:
    job_id: str
    steps: list[StepConfig]


@workflow.defn
class InnerWorkflow:
    @workflow.run
    async def run(self, config: JobConfig) -> dict:
        results = []

        for i, step in enumerate(config.steps):
            workflow.logger.info(
                f"[{config.job_id}] step {i + 1}/{len(config.steps)}: {step.activity}"
            )

            # The key line: execute an activity by its string name.
            # The workflow has no import-time knowledge of these functions.
            # The step list drives everything — this is the dynamic dispatch.
            result = await workflow.execute_activity(
                step.activity,                              # <-- name as string
                args=[step.args],
                start_to_close_timeout=timedelta(seconds=step.timeout_seconds),
            )

            results.append({
                "step": i + 1,
                "activity": step.activity,
                "result": result,
            })

        return {
            "job_id": config.job_id,
            "status": "complete",
            "steps_completed": len(results),
            "results": results,
        }
