"""
Build activity library.

Each function here is a Temporal activity — a unit of fallible, non-deterministic
work. The inner workflow dispatches these by name at runtime. Adding a new activity
to the library means:
  1. Define it here with @activity.defn
  2. Register it on the worker in worker.py
  3. Reference it by name in the JSON step config

No workflow code changes required.

Demo note: each activity honors an optional `delay_seconds` arg (default 0) so
the stream demo paces one event at a time. Set it in job_config.json.
"""
import time
from temporalio import activity


@activity.defn
def unpack_objects(args: dict) -> dict:
    """Unpacks a git ref / object store ref into the workspace."""
    time.sleep(args.get("delay_seconds", 0))
    ref = args.get("ref", "")
    target_dir = args.get("target_dir", "/tmp")
    activity.logger.info(f"Unpacking ref={ref} to {target_dir}")
    # Real impl: gRPC call to storage service
    return {"status": "unpacked", "path": target_dir, "ref": ref}


@activity.defn
def config_resources(args: dict) -> dict:
    """Allocates and configures a VM for this job."""
    time.sleep(args.get("delay_seconds", 0))
    cpu = args.get("cpu_cores", 2)
    mem = args.get("memory_gb", 8)
    image = args.get("vm_image", "ubuntu-22.04")
    activity.logger.info(f"Configuring VM: {cpu} CPU, {mem}GB RAM, image={image}")
    # Real impl: call resource allocator, get back VM address
    return {"status": "ready", "vm_id": "vm-xyz789", "address": "10.0.1.42"}


@activity.defn
def call_build_service(args: dict) -> dict:
    """Fires the async gRPC to the build service. Returns a result handle."""
    time.sleep(args.get("delay_seconds", 0))
    target = args.get("build_target", "debug")
    flags = args.get("flags", [])
    activity.logger.info(f"Calling build service: target={target}, flags={flags}")
    # Real impl: send gRPC, get back an async handle to poll
    return {"status": "started", "handle": "build-handle-abc123"}


@activity.defn
def wait_for_result(args: dict) -> dict:
    """
    Polls the build service until the job completes.

    Heartbeats on each poll so Temporal knows we're alive — critical for
    long-running waits. If the worker dies mid-poll, the next attempt
    resumes from the last heartbeat detail.
    """
    poll_interval = args.get("poll_interval_seconds", 10)
    activity.logger.info(f"Waiting for result (polling every {poll_interval}s)")

    # Simplified: real impl loops until the async handle reports done
    for attempt in range(3):
        time.sleep(poll_interval)
        activity.heartbeat({"attempt": attempt + 1, "stage": "waiting"})

    return {"status": "complete", "exit_code": 0, "artifact_path": "/build/output"}


@activity.defn
def pack_artifacts(args: dict) -> dict:
    """Collects build output and pushes it to object storage."""
    time.sleep(args.get("delay_seconds", 0))
    bucket = args.get("output_bucket", "builds-dev")
    compress = args.get("compress", False)
    activity.logger.info(f"Packing artifacts → {bucket}, compress={compress}")
    # Real impl: upload artifacts, return URL
    return {
        "status": "packed",
        "artifact_url": f"s3://{bucket}/build-abc123.tar.gz",
    }
