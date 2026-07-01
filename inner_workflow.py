"""
InnerWorkflow — the DSL interpreter.

Unchanged from dsl_example. This workflow does not know at compile time
which activities it will invoke; it dispatches them by string name at
runtime, reading the step list from the JobConfig it receives as input.

Determinism note: the step list comes from workflow input, which is fixed
in the first event of history. Iterating in the same order on every replay
yields the same sequence of execute_activity commands. The dispatch is
fully deterministic despite being "dynamic" from the developer's perspective.

The interceptor sees these `execute_activity` calls generically — nothing
in this workflow changes to enable status projection.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow


@dataclass
class StepConfig:
    activity: str  # matches the @activity.defn function name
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
        results: list[dict] = []

        for i, step in enumerate(config.steps):
            workflow.logger.info(
                f"[{config.job_id}] step {i + 1}/{len(config.steps)}: {step.activity}"
            )
            result = await workflow.execute_activity(
                step.activity,
                args=[step.args],
                start_to_close_timeout=timedelta(seconds=step.timeout_seconds),
            )
            results.append(
                {"step": i + 1, "activity": step.activity, "result": result}
            )

        return {
            "job_id": config.job_id,
            "status": "complete",
            "steps_completed": len(results),
            "results": results,
        }
