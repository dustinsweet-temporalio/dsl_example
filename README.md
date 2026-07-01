# DSL/Dynamic Workflow — Basic Example

A minimal demonstration of dynamic activity dispatch in Temporal Python.

## The Core Idea

The inner workflow doesn't know which activities it will run at compile time.
It receives a step list as input and dispatches each activity by name at runtime.

```
DSL renderer  →  job_config.json  →  InnerWorkflow  →  activities (by name)
```

It also hosts a **Workflow Stream** (Public Preview, `temporalio>=1.27.0`) and
publishes a `Starting`/`Completed` status event around each activity, so an
external UI can follow the job in real time by long-polling the stream.

## Run It

```bash
# 1. Install dependencies
pip install "temporalio>=1.27.0"

# 2. Start local Temporal server
temporal server start-dev

# 3. Start the worker (in a separate terminal)
python worker.py

# 4. Submit the workflow
python starter.py
```

### Watch it stream (web UI)

```bash
# In another terminal:
pip install "temporalio>=1.27.0" fastapi uvicorn
python web_server.py
# Open http://localhost:8000, pick a workflow, click Connect.
```

Run `python starter.py` again while the page is open to watch the events pop in.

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

## Streaming Status

`InnerWorkflow` constructs a `WorkflowStream` in `@workflow.init` (handlers must
be registered before the first publish arrives) and publishes on the `status`
topic around each dispatch:

```python
self.status.publish(StatusEvent(state="Starting",  activity=step.activity, ...))
result = await workflow.execute_activity(step.activity, ...)
self.status.publish(StatusEvent(state="Completed", activity=step.activity, ...))
```

`web_server.py` subscribes with `WorkflowStreamClient.create(client, workflow_id)`
and relays each event to the browser over SSE. Events are published from the
**workflow** because it observes activity start/end boundaries directly and our
activities are synchronous — no async bridging needed.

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
- Intermediate progress from *inside* an activity (e.g. per-poll updates in
  `wait_for_result`). That uses `WorkflowStreamClient.from_within_activity()`
  from within the activity; here we only stream activity start/end boundaries,
  which the workflow already sees.
