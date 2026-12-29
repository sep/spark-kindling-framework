import os

import pytest

from tests.system.test_helpers import (
    StdoutStreamValidator,
    apply_env_config_overrides,
    assert_no_fatal_system_test_log_lines,
    cancel_run_if_active,
    create_platform_client,
    find_fatal_system_test_log_lines,
    get_system_test_completion_timeout,
    get_system_test_poll_interval,
    get_system_test_stream_max_wait,
)


def _clear_config_env(monkeypatch):
    for key in list(os.environ):
        if key.startswith("CONFIG__"):
            monkeypatch.delenv(key, raising=False)


def test_apply_env_config_overrides_adds_databricks_uc_bootstrap_paths(monkeypatch):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "uc")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_CATALOG", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_SCHEMA", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_TEMP_VOLUME", "artifacts")

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, "databricks")

    kindling = merged["config_overrides"]["kindling"]
    assert kindling["temp_path"] == "/Volumes/kindling/kindling/artifacts/abc123"
    assert kindling["storage"]["table_root"] == "/Volumes/kindling/kindling/artifacts/abc123/tables"
    assert (
        kindling["storage"]["checkpoint_root"]
        == "/Volumes/kindling/kindling/artifacts/abc123/checkpoints"
    )
    assert (
        kindling["databricks"]["volume_staging_root"]
        == "/Volumes/kindling/kindling/artifacts/abc123"
    )
    assert kindling["delta"]["access_mode"] == "catalog"


def test_apply_env_config_overrides_adds_databricks_classic_bootstrap_paths(monkeypatch):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "classic")

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, "databricks")

    kindling = merged["config_overrides"]["kindling"]
    assert kindling["temp_path"] == "dbfs:/tmp/kindling_system_tests/abc123"
    assert kindling["storage"]["table_root"] == "dbfs:/tmp/kindling_system_tests/abc123/tables"
    assert (
        kindling["storage"]["checkpoint_root"]
        == "dbfs:/tmp/kindling_system_tests/abc123/checkpoints"
    )
    assert kindling["delta"]["access_mode"] == "storage"
    assert "databricks" not in kindling or "volume_staging_root" not in kindling["databricks"]


def test_apply_env_config_overrides_classic_ignores_uc_env_path_defaults(monkeypatch):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "classic")
    monkeypatch.setenv(
        "CONFIG__platform_databricks__kindling__temp_path",
        "/Volumes/kindling/kindling/artifacts/temp",
    )
    monkeypatch.setenv(
        "CONFIG__platform_databricks__kindling__databricks__volume_staging_root",
        "/Volumes/kindling/kindling/artifacts/temp",
    )
    monkeypatch.setenv(
        "CONFIG__platform_databricks__kindling__storage__table_root",
        "/Volumes/kindling/kindling/artifacts/temp/tables",
    )
    monkeypatch.setenv(
        "CONFIG__platform_databricks__kindling__storage__checkpoint_root",
        "/Volumes/kindling/kindling/artifacts/temp/checkpoints",
    )

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, "databricks")

    kindling = merged["config_overrides"]["kindling"]
    assert kindling["temp_path"] == "dbfs:/tmp/kindling_system_tests/abc123"
    assert kindling["storage"]["table_root"] == "dbfs:/tmp/kindling_system_tests/abc123/tables"
    assert (
        kindling["storage"]["checkpoint_root"]
        == "dbfs:/tmp/kindling_system_tests/abc123/checkpoints"
    )
    assert "databricks" not in kindling or "volume_staging_root" not in kindling["databricks"]


def test_apply_env_config_overrides_keeps_explicit_job_overrides_winning(monkeypatch):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "uc")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_CATALOG", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_SCHEMA", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_TEMP_VOLUME", "artifacts")

    merged = apply_env_config_overrides(
        {
            "job_name": "job",
            "test_id": "abc123",
            "config_overrides": {
                "kindling": {
                    "temp_path": "/Volumes/custom/schema/temp",
                    "storage": {"table_root": "/Volumes/custom/schema/temp/custom_tables"},
                }
            },
        },
        "databricks",
    )

    kindling = merged["config_overrides"]["kindling"]
    assert kindling["temp_path"] == "/Volumes/custom/schema/temp"
    assert kindling["storage"]["table_root"] == "/Volumes/custom/schema/temp/custom_tables"


def test_apply_env_config_overrides_always_enables_azure_monitor_for_databricks(monkeypatch):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "uc")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_CATALOG", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_VOLUME_SCHEMA", "kindling")
    monkeypatch.setenv("KINDLING_DATABRICKS_RUNTIME_TEMP_VOLUME", "artifacts")
    monkeypatch.setenv(
        "APPLICATIONINSIGHTS_CONNECTION_STRING",
        "InstrumentationKey=test-key;IngestionEndpoint=https://example.invalid/",
    )

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, "databricks")

    kindling = merged["config_overrides"]["kindling"]
    assert "extensions" in kindling
    assert any(
        spec.startswith("spark-kindling-ext-otel-azure==") for spec in kindling["extensions"]
    )
    assert kindling["telemetry"]["azure_monitor"]["enable_logging"] is True
    assert kindling["telemetry"]["azure_monitor"]["enable_tracing"] is True
    assert (
        kindling["telemetry"]["azure_monitor"]["connection_string"]
        == "InstrumentationKey=test-key;IngestionEndpoint=https://example.invalid/"
    )


def test_apply_env_config_overrides_explicitly_enables_azure_monitor_for_non_databricks(
    monkeypatch,
):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv(
        "APPLICATIONINSIGHTS_CONNECTION_STRING",
        "InstrumentationKey=test-key;IngestionEndpoint=https://example.invalid/",
    )

    merged = apply_env_config_overrides(
        {
            "job_name": "job",
            "test_id": "abc123",
            "enable_system_test_azure_monitor": True,
        },
        "fabric",
    )

    kindling = merged["config_overrides"]["kindling"]
    assert "extensions" in kindling
    assert any(
        spec.startswith("spark-kindling-ext-otel-azure==") for spec in kindling["extensions"]
    )
    assert kindling["telemetry"]["azure_monitor"]["enable_logging"] is True
    assert kindling["telemetry"]["azure_monitor"]["enable_tracing"] is True


def test_apply_env_config_overrides_disables_the_fabric_intelligent_cache(monkeypatch):
    _clear_config_env(monkeypatch)

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, "fabric")

    assert merged["config_overrides"]["spark_configs"] == {"spark.synapse.vegas.useCache": "false"}


@pytest.mark.parametrize("platform", ["synapse", "databricks"])
def test_apply_env_config_overrides_leaves_other_platforms_spark_configs_alone(
    monkeypatch, platform
):
    _clear_config_env(monkeypatch)
    monkeypatch.setenv("KINDLING_DATABRICKS_SYSTEM_TEST_MODE", "uc")

    merged = apply_env_config_overrides({"job_name": "job", "test_id": "abc123"}, platform)

    assert "spark_configs" not in merged["config_overrides"]


def test_apply_env_config_overrides_keeps_a_jobs_own_fabric_spark_configs(monkeypatch):
    _clear_config_env(monkeypatch)
    own = {"spark.sql.shuffle.partitions": "4"}

    merged = apply_env_config_overrides(
        {"job_name": "job", "test_id": "abc123", "config_overrides": {"spark_configs": own}},
        "fabric",
    )

    assert merged["config_overrides"]["spark_configs"] == own


def test_find_fatal_system_test_log_lines_detects_extension_install_failures():
    content = "\n".join(
        [
            "INFO normal line",
            "❌ No wheel found matching 'kindling_ext_otel_azure' or 'spark-kindling-ext-otel-azure'",
            "WARN: (KindlingBootstrap) Failed to import extension kindling_ext_otel_azure: No module named 'kindling_ext_otel_azure'",
        ]
    )

    matches = find_fatal_system_test_log_lines(content)

    assert len(matches) == 2
    assert any("No wheel found matching" in line for line in matches)
    assert any("Failed to import extension kindling_ext_otel_azure" in line for line in matches)


def test_find_fatal_system_test_log_lines_parses_structured_log_payloads():
    content = str(
        {
            "id": "abc123",
            "log": [
                "INFO normal line",
                "ERROR: (KindlingBootstrap) Extension wheel not found: spark-kindling-ext-otel-azure==0.3.2",
                "❌ Failed to import extension kindling_ext_otel_azure: No module named 'kindling_ext_otel_azure'",
            ],
        }
    )

    matches = find_fatal_system_test_log_lines(content)

    assert len(matches) == 2
    assert matches[0].startswith("ERROR: (KindlingBootstrap) Extension wheel not found:")
    assert matches[1].startswith("❌ Failed to import extension kindling_ext_otel_azure:")


def test_find_fatal_system_test_log_lines_ignores_non_bootstrap_error_messages():
    content = str(
        {
            "id": "abc123",
            "log": [
                "WARN: (complex-tracing-test) Batch 1 is slow, applying optimization...",
                "ERROR: (complex-tracing-test) Operation failed: Simulated network timeout",
            ],
        }
    )

    assert find_fatal_system_test_log_lines(content) == []


def test_assert_no_fatal_system_test_log_lines_raises_for_extension_failures():
    with pytest.raises(AssertionError, match="Fatal errors found in system test logs"):
        assert_no_fatal_system_test_log_lines(
            "ERROR: (KindlingBootstrap) Failed to install extension spark-kindling-ext-otel-azure==0.3.2"
        )


def test_system_test_timing_helpers_ignore_blank_env_vars(monkeypatch):
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_POLL_INTERVAL", "")
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_STREAM_MAX_WAIT", "")
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_COMPLETION_TIMEOUT", "")

    assert get_system_test_poll_interval(10.0) == 10.0
    assert get_system_test_stream_max_wait(600.0) == 600.0
    assert get_system_test_completion_timeout(600.0) == 600.0


def test_system_test_timing_helpers_fall_back_to_legacy_env_vars(monkeypatch):
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_POLL_INTERVAL", "")
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_STREAM_MAX_WAIT", "")
    monkeypatch.setenv("KINDLING_SYSTEM_TEST_COMPLETION_TIMEOUT", "")
    monkeypatch.setenv("POLL_INTERVAL", "15")
    monkeypatch.setenv("TEST_TIMEOUT", "900")

    assert get_system_test_poll_interval(10.0) == 15.0
    assert get_system_test_stream_max_wait(600.0) == 900.0
    assert get_system_test_completion_timeout(600.0) == 900.0


def test_stdout_validator_validate_completion_fails_when_fatal_log_lines_present():
    validator = StdoutStreamValidator(api_client=None)
    validator.captured_lines = [
        "TEST_ID=abc123 status=COMPLETED result=PASSED",
        "❌ Failed to install extension spark-kindling-ext-otel-azure==0.3.2",
    ]

    result = validator.validate_completion("abc123")

    assert result["passed"] is False
    assert result["status"] == "FAILED"
    assert "Fatal errors found in stdout" in result["message"]


def test_stdout_validator_failure_message_carries_the_apps_details():
    validator = StdoutStreamValidator(api_client=None)
    validator.captured_lines = [
        "TEST_ID=t1 test=batch_read status=FAILED error=AnalysisException: no source",
        "TEST_ID=t1 test=stream_read status=FAILED",
        "TEST_ID=t1 test=pipe_to_table status=PASSED marker_count=1",
    ]

    results = validator.validate_tests("t1", ["batch_read", "stream_read", "pipe_to_table"])

    assert results["batch_read"]["message"] == (
        "Test batch_read failed: error=AnalysisException: no source"
    )
    assert results["stream_read"]["message"] == "Test stream_read failed"
    assert results["pipe_to_table"]["passed"] is True


class _FakeJobClient:
    """A platform API stand-in that records job calls."""

    def __init__(self, statuses=None):
        self.statuses = dict(statuses or {})
        self.calls = []
        self._next_run = 0

    def create_job(self, job_name, job_config):
        return {"job_id": job_name}

    def run_job(self, job_id, parameters=None):
        self._next_run += 1
        run_id = f"{job_id}-run{self._next_run}"
        self.calls.append(("run_job", job_id))
        return run_id

    def get_job_status(self, run_id):
        return {"status": self.statuses.get(run_id, "Running")}

    def cancel_job(self, run_id):
        self.calls.append(("cancel_job", run_id))
        self.statuses[run_id] = "Cancelled"
        return True

    def delete_job(self, job_id):
        self.calls.append(("delete_job", job_id))
        return True


def _patched_platform_client(monkeypatch, fake, platform_name="synapse"):
    import kindling_sdk.platform_api as platform_api

    monkeypatch.setattr(
        platform_api, "create_platform_api_from_env", lambda platform: (fake, platform_name)
    )
    client, _ = create_platform_client(platform_name)
    return client


def test_delete_job_cancels_a_run_still_going(monkeypatch):
    fake = _FakeJobClient()
    client = _patched_platform_client(monkeypatch, fake)

    run_id = client.run_job(job_id="job-a", parameters={"test_run": "true"})
    client.delete_job("job-a")

    assert fake.calls == [("run_job", "job-a"), ("cancel_job", run_id), ("delete_job", "job-a")]


def test_delete_job_leaves_a_finished_run_alone(monkeypatch):
    fake = _FakeJobClient()
    client = _patched_platform_client(monkeypatch, fake, platform_name="databricks")

    run_id = client.run_job("job-a")
    fake.statuses[run_id] = "TERMINATED"
    client.delete_job(job_id="job-a")

    assert ("cancel_job", run_id) not in fake.calls
    assert fake.calls[-1] == ("delete_job", "job-a")


def test_delete_job_cancels_only_its_own_jobs_runs(monkeypatch):
    fake = _FakeJobClient()
    client = _patched_platform_client(monkeypatch, fake, platform_name="fabric")

    run_a = client.run_job(job_id="job-a")
    run_b = client.run_job(job_id="job-b")
    client.delete_job(job_id="job-a")

    assert ("cancel_job", run_a) in fake.calls
    assert ("cancel_job", run_b) not in fake.calls


def test_cancel_run_if_active_survives_a_failing_cancel():
    class _CancelFails(_FakeJobClient):
        def cancel_job(self, run_id):
            raise RuntimeError("boom")

    fake = _CancelFails()
    cancel_run_if_active(fake, "run-1", "synapse")

    assert fake.calls == []
