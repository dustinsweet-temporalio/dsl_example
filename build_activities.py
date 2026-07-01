"""
Build activity library — mirrors dsl_example.

The one change vs the original: sleep timings bumped up so the UI shows
each transition clearly (500ms → 2s of visible "running" per step),
and an intentionally flaky activity so the pane-of-glass demo can show
retries as separate attempt rows.
"""
from __future__ import annotations

import asyncio

from temporalio import activity


@activity.defn
async def unpack_objects(args: dict) -> dict:
    ref = args.get("ref", "")
    target_dir = args.get("target_dir", "/tmp")
    activity.logger.info(f"Unpacking ref={ref} to {target_dir}")
    await asyncio.sleep(2)
    return {"status": "unpacked", "path": target_dir, "ref": ref}


@activity.defn
async def config_resources(args: dict) -> dict:
    cpu = args.get("cpu_cores", 2)
    mem = args.get("memory_gb", 8)
    image = args.get("vm_image", "ubuntu-22.04")
    activity.logger.info(f"Configuring VM: {cpu} CPU, {mem}GB RAM, image={image}")
    await asyncio.sleep(2)
    return {"status": "ready", "vm_id": "vm-xyz789", "address": "10.0.1.42"}


@activity.defn
async def call_build_service(args: dict) -> dict:
    target = args.get("build_target", "debug")
    flags = args.get("flags", [])
    activity.logger.info(f"Calling build service: target={target}, flags={flags}")
    await asyncio.sleep(2)
    return {"status": "started", "handle": "build-handle-abc123"}


@activity.defn
async def wait_for_result(args: dict) -> dict:
    """Long-running poll with heartbeats. This is the activity type
    that most clearly demonstrates the pane-of-glass value: while it's
    running, Event History shows only 'Scheduled' — but the interceptor
    has already written 'started' to the sink, and the UI shows it live."""
    poll_interval = args.get("poll_interval_seconds", 1)
    activity.logger.info(f"Waiting for result (polling every {poll_interval}s)")
    for attempt in range(3):
        await asyncio.sleep(poll_interval)
        activity.heartbeat({"attempt": attempt + 1, "stage": "waiting"})
    return {"status": "complete", "exit_code": 0, "artifact_path": "/build/output"}


@activity.defn
async def pack_artifacts(args: dict) -> dict:
    bucket = args.get("output_bucket", "builds-dev")
    compress = args.get("compress", False)
    activity.logger.info(f"Packing artifacts → {bucket}, compress={compress}")
    await asyncio.sleep(2)
    return {
        "status": "packed",
        "artifact_url": f"s3://{bucket}/build-abc123.tar.gz",
    }


@activity.defn
async def flaky_step(args: dict) -> dict:
    """Deliberately fails once so retries are visible in the UI."""
    info = activity.info()
    activity.logger.info(f"flaky_step attempt={info.attempt}")
    await asyncio.sleep(1)
    if info.attempt < 2:
        raise RuntimeError(f"deliberate failure on attempt {info.attempt}")
    return {"status": "recovered_on_attempt", "attempt": info.attempt}


ALL_ACTIVITIES = [
    unpack_objects,
    config_resources,
    call_build_service,
    wait_for_result,
    pack_artifacts,
    flaky_step,
]
