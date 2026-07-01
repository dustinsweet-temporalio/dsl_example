# Temporal Status Projection

Project Temporal workflow and activity lifecycle into an external status store using an SDK interceptor, and view it live in a browser over Server-Sent Events.

The interceptor observes activity execution on the worker itself, which means "started" is captured the instant the worker picks up the task — not when the activity closes, which is when `ActivityTaskStarted` gets written to Event History. The pane-of-glass UI reads from the status store and never calls Temporal.

## Contents

| File | Purpose |
|---|---|
| `interceptors.py` | Activity and workflow interceptors |
| `status_sink.py` | `StatusSink` protocol + in-memory reference implementation |
| `status_server.py` | FastAPI service: HTTP ingest + SSE broadcast + static UI |
| `web/index.html` | Live-updating dashboard |
| `inner_workflow.py` | DSL interpreter workflow (dispatches activities by name) |
| `build_activities.py` | Sample activity library |
| `worker.py` | Worker that registers the interceptor |
| `starter.py` | Submits a workflow from `job_config.json` |
| `reconciler.py` | Periodic sweep that closes out server-side-terminated workflows |
| `job_config.json` | Sample DSL job config |

## How it works

```
      ┌───────────────┐          ┌───────────────────┐          ┌─────────┐
      │    Worker     │  events  │  Status Service   │   SSE    │   UI    │
      │ + Interceptor │ ───────▶ │ (in-memory sink)  │ ───────▶ │ browser │
      └───────────────┘          └───────────────────┘          └─────────┘
              ▲
              │ polls task queue
              ▼
      ┌───────────────┐
      │   Temporal    │
      └───────────────┘
```

- The interceptor wraps every `execute_activity` call. On entry it writes a `started` row to the sink; on exit (success or exception) it writes a terminal row.
- The workflow-outbound interceptor tags each activity's `scheduled_at` timestamp into headers so the activity side can record when the workflow decided to schedule it. No I/O happens on the workflow side.
- The status service exposes `/ingest/*` for the worker and streams events to the UI over `/events`.
- The reconciler closes out workflow rows for cases the interceptor never observes — server-side terminations and timeouts.

The `StatusSink` protocol lets you swap the in-memory reference implementation for a real datastore (Postgres, Redis, DynamoDB, a Kafka producer) without changing the interceptor.

## Install

```bash
pip install -r requirements.txt
```

Requires Python 3.10+ and the Temporal CLI for the local dev server.

## Run

Four processes:

```bash
# 1. Temporal dev server
temporal server start-dev

# 2. Status service + UI
python status_server.py
# Open http://localhost:8000

# 3. Worker
python worker.py

# 4. Submit a job
python starter.py
```

The sample job includes a deliberately flaky activity that fails once and retries. Each attempt appears as a distinct row in the UI, keyed by `(workflow_id, run_id, activity_id, attempt)`.

## Configuration

| Environment variable | Default | Description |
|---|---|---|
| `STATUS_SERVICE_URL` | `http://localhost:8000` | Where the worker POSTs events and the reconciler reads/writes |

The status server binds `0.0.0.0:8000`. Edit `status_server.py` to change.

## Adding an activity

1. Define it in `build_activities.py` with `@activity.defn`.
2. Add it to `ALL_ACTIVITIES` so the worker registers it.
3. Reference it by name in `job_config.json`.

The workflow needs no changes — dispatch is by string name — and the interceptor picks up the new activity automatically.

## Notes

- The reference `InMemoryStatusSink` is process-local and resets on restart. For anything beyond the demo, implement `StatusSink` against a persistent store.
- The interceptor swallows sink errors and logs them. A sink outage never fails an activity.
- Workflow-side interceptor methods run during workflow replay. Only the header-tagging happens there; all DB-facing writes are on the activity side.

## License

MIT
