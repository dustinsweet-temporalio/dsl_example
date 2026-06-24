# DSL/Dynamic Workflow — Basic Example

A minimal demonstration of dynamic activity dispatch in Temporal Python.

## The Core Idea

The inner workflow doesn't know which activities it will run at compile time.
It receives a step list as input and dispatches each activity by name at runtime.

```
DSL renderer  →  job_config.json  →  InnerWorkflow  →  activities (by name)
```

## Run It

```bash
# 1. Install dependencies
pip install temporalio

# 2. Start local Temporal server
temporal server start-dev

# 3. Start the worker (in a separate terminal)
python worker.py

# 4. Submit the workflow
python starter.py
```

## The Key Line

In `workflows/inner_workflow.py`:

```python
result = await workflow.execute_activity(
    step.activity,   # <-- string name, resolved at runtime
    args=[step.args],
    start_to_close_timeout=timedelta(seconds=step.timeout_seconds),
)
```

This is fully deterministic because `step.activity` comes from workflow input,
which is fixed in the first event in history. The same list produces the same
sequence of `execute_activity` calls on every replay.

## Adding a New Activity

1. Define it in `activities/build_activities.py` with `@activity.defn`
2. Register it in `worker.py`
3. Reference it by name in the JSON step config

**No changes to the workflow code.**

## What This Doesn't Cover Yet

- Passing the result of step N as input to step N+1
- Conditional branching (if step 3 fails, skip to step 5)
- Parallel step execution
- Activities written in a different language (separate worker pool required)
