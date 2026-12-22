"""
Platform system test for the temporal streaming driver (#397).

Deploys tests/data-apps/temporal-stream-test-app and runs it once per
platform. The app starts the ``temporal.stream.default`` pipe through the
core streaming starter three times with an ``availableNow`` trigger, over
two Delta driving sources, and asserts the two-source parity fixture's
episodes: a cross-source episode, a late real end superseding an expiry,
a re-entry left open, the higher-order condition, and one pinned manifest
row per micro-batch. Each outcome is a TEST_ID marker on stdout.

The stream driver ships in the temporal wheel this checkout builds, so run
it against freshly deployed wheels:

    poe test-extension --extension temporal --platform databricks --test streaming_driver --deploy
    poe test-extension --extension temporal --platform fabric --test streaming_driver --deploy
    poe test-extension --extension temporal --platform synapse --test streaming_driver --deploy

Set TEMPORAL_STREAM_KEEP_TABLES=true to keep a failed run's tables for
inspection.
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
    "stream_pipe_registered",
    "stream_conditions_ingested",
    "stream_run1_completed",
    "stream_run2_completed",
    "stream_run3_completed",
    "stream_both_sources_read",
    "stream_cross_source_episode_closed_then_reopened",
    "stream_late_end_supersedes_expiry",
    "stream_probe_episode_closed",
    "stream_cool_subject_has_no_episode",
    "stream_higher_order_condition",
    "stream_batches_pinned",
]

_TEMPORAL_VERSION = get_extension_version("kindling_ext_temporal")
if not _TEMPORAL_VERSION:
    raise RuntimeError(
        "Could not read the Temporal extension version from "
        "packages/extensions/kindling_ext_temporal/pyproject.toml"
    )
TEMPORAL_EXTENSION_SPEC = f"spark-kindling-ext-temporal=={_TEMPORAL_VERSION}"


@pytest.mark.system
@pytest.mark.slow
def test_temporal_streaming_driver(platform_client, app_packager, stdout_validator):
    client, platform = platform_client
    app_path = Path(__file__).parent.parent.parent.parent / "data-apps" / "temporal-stream-test-app"
    assert app_path.exists(), f"Test app not found at {app_path}"

    test_id = f"t{str(uuid.uuid4())[:7]}"
    app_name = f"temporal-stream-test-{test_id}"
    print(f"\n🧪 Temporal streaming driver on {platform.upper()} (test_id={test_id})")

    client.deploy_app(app_name, app_packager.prepare_app_files(str(app_path)))
    # settings.yaml also declares the extension, but the harness's
    # kindling.extensions override replaces that key wholesale.
    kindling_overrides = {"extensions": [TEMPORAL_EXTENSION_SPEC]}
    if platform == "databricks":
        kindling_overrides["storage"] = {
            "table_catalog": os.getenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_CATALOG", "medallion"),
            "table_schema": os.getenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_SCHEMA", "default"),
        }
    config_overrides = {"kindling": kindling_overrides}
    if os.getenv("TEMPORAL_STREAM_KEEP_TABLES"):
        config_overrides["temporal_stream_keep_tables"] = os.environ["TEMPORAL_STREAM_KEEP_TABLES"]

    job = client.create_job(
        job_name=f"systest-temporal-stream-{test_id}",
        job_config={
            "job_name": f"systest-temporal-stream-{test_id}",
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
        assert not failed, f"in-app assertions failed or missing: {failed}"
        assert completion["passed"], completion["message"]
        assert final_status not in {"FAILED", "ERROR", "CANCELLED"}, f"job ended {final_status}"
        print(f"✅ {len(EXPECTED_TESTS)} in-app assertions PASSED on {platform}")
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
