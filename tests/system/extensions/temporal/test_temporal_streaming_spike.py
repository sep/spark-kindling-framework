"""Temporal streaming driver Phase 0 spike, platform half (#397). Not for merge.

Deploys tests/data-apps/temporal-streaming-spike-app and runs it once per
platform. The app runs one packed foreachBatch query (rate-micro-batch ticks
plus a Delta source) through the chain computation and reports TEST_ID
markers and DIAG measurements on stdout.

Usage:
    poe test-extension --extension temporal --platform databricks
    KINDLING_DATABRICKS_SYSTEM_TEST_MODE=classic poe test-extension --extension temporal --platform databricks
    poe test-extension --extension temporal --platform fabric
    poe test-extension --extension temporal --platform synapse

(Select only this module with the test runner's --path.)
"""

import os
import sys
import uuid
from pathlib import Path

import pytest

from tests.system.test_helpers import (
    cleanup_test_storage,
    get_extension_version,
    get_system_test_poll_interval,
    get_system_test_stream_max_wait,
)

EXPECTED_TESTS = [
    "spike_query_started",
    "spike_first_batch",
    "spike_m1_closed_by_real_end",
    "spike_m2_expired",
    "spike_m2_late_end_supersedes_expiry",
    "spike_query_ran_without_error",
    "spike_m2_expired_on_tick_only_trigger",
    "spike_every_trigger_has_tick",
    "spike_tick_only_triggers_fired",
    "spike_expired_and_closed_events",
    "spike_available_now_terminates",
]

_TEMPORAL_VERSION = get_extension_version("kindling_ext_temporal")
TEMPORAL_EXTENSION_SPEC = f"spark-kindling-ext-temporal=={_TEMPORAL_VERSION}"


@pytest.mark.system
@pytest.mark.slow
def test_temporal_streaming_spike(platform_client, app_packager, stdout_validator):
    client, platform = platform_client
    app_path = (
        Path(__file__).parent.parent.parent.parent / "data-apps" / "temporal-streaming-spike-app"
    )
    test_id = f"t{str(uuid.uuid4())[:7]}"
    app_name = f"temporal-streaming-spike-{test_id}"
    mode = (
        os.getenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "uc") if platform == "databricks" else ""
    )
    print(f"\n🧪 Temporal streaming spike on {platform.upper()} {mode} (test_id={test_id})")

    client.deploy_app(app_name, app_packager.prepare_app_files(str(app_path)))
    kindling_overrides = {"extensions": [TEMPORAL_EXTENSION_SPEC]}
    if platform == "databricks":
        kindling_overrides["storage"] = {
            "table_catalog": os.getenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_CATALOG", "medallion"),
            "table_schema": os.getenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_SCHEMA", "default"),
        }
    config_overrides = {"kindling": kindling_overrides}
    # Slow pools (Synapse Small: ~150 s micro-batches) need an expiry longer
    # than a batch, or m1 expires before its real end is processed.
    if os.getenv("SPIKE_EXPIRES_AFTER_SECONDS"):
        config_overrides["spike_expires_after_seconds"] = int(
            os.environ["SPIKE_EXPIRES_AFTER_SECONDS"]
        )
    job = client.create_job(
        job_name=f"systest-temporal-streaming-spike-{test_id}",
        job_config={
            "job_name": f"systest-temporal-streaming-spike-{test_id}",
            "app_name": app_name,
            "entry_point": "app.py",
            "test_id": test_id,
            "config_overrides": config_overrides,
        },
    )
    job_id = job["job_id"]
    try:
        run_id = client.run_job(job_id=job_id)
        print(f"🏃 run_id={run_id}")
        sys.stdout.flush()
        stdout_validator.stream_with_callback(
            job_id=job_id,
            run_id=run_id,
            print_lines=True,
            poll_interval=get_system_test_poll_interval(10.0),
            max_wait=get_system_test_stream_max_wait(2400.0, platform),
        )
        final_status = str(client.get_job_status(run_id=run_id).get("status") or "").upper()
        print(f"📊 final status: {final_status}")
        results = stdout_validator.validate_tests(test_id, EXPECTED_TESTS)
        failed = {name: r["status"] for name, r in results.items() if not r["passed"]}
        completion = stdout_validator.validate_completion(test_id)
        assert not failed, f"spike assertions failed or missing: {failed}"
        assert completion["passed"], completion["message"]
    finally:
        if not os.getenv("SKIP_TEST_CLEANUP"):
            for action, call in (
                ("job", lambda: client.delete_job(job_id)),
                ("app", lambda: client.cleanup_app(app_name)),
                ("storage", lambda: cleanup_test_storage(platform, test_id)),
            ):
                try:
                    call()
                except Exception as exc:  # noqa: BLE001
                    print(f"⚠️  {action} cleanup warning: {exc}")
