#!/usr/bin/env python3
"""
Temporal Streaming Driver Test App (#397)

Runs the temporal chain as a stream on a real platform: the
``temporal.stream.default`` pipe that ``collapse_temporal_stream()``
registers, started through the core streaming starter with an
``availableNow`` trigger, over two Delta driving sources.

Fixture (the two-source parity fixture from the integration tests):

  bronze.telemetry and bronze.probe both emit ``telemetry.observed`` events;
  the probe's ``temperature`` column is a string, so the packed stream must
  keep the same-named columns apart. Three availableNow runs, one commit
  per source each:

    run 1  telemetry: machine-hot, machine-late enter at T0; machine-other
           stays cool at T_END (horizon T_END, so open episodes expire)
           probe:     machine-probe enters at T0
    run 2  probe only: the real ends for machine-hot, machine-late and
           machine-probe arrive at T_END and supersede the expiries
    run 3  telemetry only: machine-hot re-enters at T_LATER

Expected: machine-hot has one closed (end_event) and one open episode;
machine-late and machine-probe have one closed (end_event) episode each,
with the .expired determination event kept beside the .closed one;
machine-other has none; the higher-order thermal excursion condition fires
for each closed episode.

All tables are per-test: catalog tables under a test_id prefix on
Databricks and Synapse, path-based Delta on Fabric (as in the streaming
pipes app). Each outcome emits a TEST_ID marker for the harness.
"""

import sys
import traceback
from datetime import datetime

from kindling.data_entities import DataEntityRegistry
from kindling.entity_provider_registry import EntityProviderRegistry
from kindling.injection import GlobalInjector, get_kindling_service
from kindling.pipe_streaming import SimplePipeStreamStarter
from kindling.platform_provider import PlatformServiceProvider
from kindling.spark_config import ConfigService
from kindling.spark_log_provider import PythonLoggerProvider
from kindling.spark_session import get_or_create_spark_session
from kindling_ext_temporal import (
    DataEpisodes,
    DataEvents,
    SimpleTemporalEntityResolver,
    collapse_temporal_stream,
    conditions_schema,
    ingest_conditions,
)
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------

logger = get_kindling_service(PythonLoggerProvider).get_logger("temporal-stream-test-app")
config_service = get_kindling_service(ConfigService)
test_id = str(config_service.get("test_id") or "unknown").replace("-", "_")
platform_service = get_kindling_service(PlatformServiceProvider).get_service()
platform_name = platform_service.get_platform_name() if platform_service else "unknown"
spark = get_or_create_spark_session()

results = {}


def _emit(line):
    logger.info(line)
    print(line, flush=True)


def _check(name, ok, reason=""):
    results[name] = bool(ok)
    status = "PASSED" if ok else "FAILED"
    _emit(
        f"TEST_ID={test_id} test={name} status={status}"
        + (f" reason={str(reason).replace(chr(10), ' | ')}" if reason and not ok else "")
    )


def _step(name, fn):
    """Run one assertion step; an exception fails this step only."""
    try:
        fn()
    except Exception as exc:  # noqa: BLE001 - keep later steps observable
        traceback.print_exc()
        _check(name, False, f"exception: {exc}")


def _diag(label, value):
    _emit(f"TEST_ID={test_id} DIAG {label}={value}")


_emit(f"TEST_ID={test_id} status=STARTED platform={platform_name} component=temporal_stream")

# ---------------------------------------------------------------------------
# Per-test storage. Registered before the temporal declarations, so the
# resolver's defaults (registered only when an id is unknown) never apply
# and the stream writes through these definitions.
# ---------------------------------------------------------------------------

PREFIX = f"systest_tstream_{test_id}"
is_databricks = platform_name == "databricks"
is_synapse = platform_name == "synapse"
table_root = config_service.get("kindling.storage.table_root") or "Tables"
checkpoint_root = config_service.get("kindling.storage.checkpoint_root") or "Files/checkpoints"
CHECKPOINT_BASE = f"{checkpoint_root}/{PREFIX}"

catalog = config_service.get("kindling.storage.table_catalog")
schema = config_service.get("kindling.storage.table_schema")
if is_databricks and (not catalog or not schema):
    row = spark.sql("SELECT current_catalog() AS c, current_schema() AS s").first()
    catalog, schema = catalog or row["c"], schema or row["s"]
if is_synapse and not schema:
    schema = spark.sql("SELECT current_database() AS s").first()["s"]


def _storage_tags(entity_id):
    leaf = entity_id.replace(".", "_")
    if is_databricks or is_synapse:
        qualified = f"{catalog}.{schema}" if catalog else schema
        return {
            "provider.access_mode": "catalog",
            "provider.table_name": f"{qualified}.{PREFIX}_{leaf}",
        }
    # Fabric defaults to catalog access, which ignores provider.path and
    # derives a lakehouse-qualified name: force path-based storage access.
    return {"provider.access_mode": "storage", "provider.path": f"{table_root}/{PREFIX}/{leaf}"}


TELEMETRY_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), False),
        StructField("reading_ts", TimestampType(), False),
        StructField("temperature", DoubleType(), False),
    ]
)
PROBE_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), False),
        StructField("probe_ts", TimestampType(), False),
        StructField("temperature", StringType(), False),
    ]
)

entity_registry = GlobalInjector.get(DataEntityRegistry)
resolver = SimpleTemporalEntityResolver()
for default in (
    resolver.get_events_entity(),
    resolver.get_episodes_entity(),
    resolver.get_conditions_entity(),
):
    entity_registry.register_entity(
        default.entityid,
        name=default.name,
        merge_columns=list(default.merge_columns),
        tags={**dict(default.tags or {}), **_storage_tags(default.entityid)},
        schema=default.schema,
        partition_columns=list(default.partition_columns),
    )
for entity_id, entity_schema, keys in (
    ("bronze.telemetry", TELEMETRY_SCHEMA, ["machine_id", "reading_ts"]),
    ("bronze.probe", PROBE_SCHEMA, ["machine_id", "probe_ts"]),
):
    entity_registry.register_entity(
        entity_id,
        name=entity_id.split(".")[1],
        merge_columns=keys,
        tags={"provider_type": "delta", **_storage_tags(entity_id)},
        schema=entity_schema,
        partition_columns=[],
    )


class RegisteredTemporalEntityResolver(SimpleTemporalEntityResolver):
    """Hands out the registered (per-test) temporal definitions.

    ingest_conditions() writes through the resolver's definition, not the
    registry's, so it gets this resolver explicitly.
    """

    def get_events_entity(self):
        return entity_registry.get_entity_definition("silver.events")

    def get_conditions_entity(self):
        return entity_registry.get_entity_definition("silver.conditions")

    def get_episodes_entity(self):
        return entity_registry.get_entity_definition("silver.episodes")


# ---------------------------------------------------------------------------
# Temporal declarations
# ---------------------------------------------------------------------------


@DataEvents.base_event(
    eventid="telemetry.base",
    input_entity_id="bronze.telemetry",
    subject_type="machine",
    subject_keys=["machine_id"],
    time_column="reading_ts",
    event_type="telemetry.observed",
    payload_columns=["temperature"],
    source_system="system-test",
    use_watermark=True,
)
def normalize_telemetry(df):
    return df


@DataEvents.base_event(
    eventid="probe.base",
    input_entity_id="bronze.probe",
    subject_type="machine",
    subject_keys=["machine_id"],
    time_column="probe_ts",
    event_type="telemetry.observed",
    payload_columns=["temperature"],
    source_system="handheld-probe",
    use_watermark=True,
)
def normalize_probe(df):
    return df


DataEvents.condition_engine(engineid="default")

EPISODE_ID = "episode.temperature_high_active"
DataEpisodes.episode(
    episodeid=EPISODE_ID,
    start_event="condition.temperature_high.entered",
    end_event="condition.temperature_high.exited",
    subject_type="machine",
    expires_after_seconds=300,
)

STREAM_PIPE = "temporal.stream.default"

# ---------------------------------------------------------------------------
# Fixture
# ---------------------------------------------------------------------------

T0 = datetime(2026, 7, 14, 12, 0, 0)
T_END = datetime(2026, 7, 14, 12, 10, 0)
T_LATER = datetime(2026, 7, 14, 12, 20, 0)

RUNS = [
    (
        [("machine-hot", T0, 95.0), ("machine-late", T0, 95.0), ("machine-other", T_END, 70.0)],
        [("machine-probe", T0, "96")],
    ),
    (
        [],
        [
            ("machine-hot", T_END, "80"),
            ("machine-late", T_END, "80"),
            ("machine-probe", T_END, "81"),
        ],
    ),
    (
        [("machine-hot", T_LATER, 97.0)],
        [],
    ),
]


def _entity(entity_id):
    return entity_registry.get_entity_definition(entity_id)


def _provider(entity_id):
    return GlobalInjector.get(EntityProviderRegistry).get_provider_for_entity(_entity(entity_id))


def _read(entity_id):
    return _provider(entity_id).read_entity(_entity(entity_id))


def _append(entity_id, rows, entity_schema):
    if rows:
        _provider(entity_id).append_to_entity(
            spark.createDataFrame(rows, entity_schema), _entity(entity_id)
        )


def _batch_ids(query):
    ids = []
    for progress in query.recentProgress or []:
        try:
            ids.append(progress["batchId"])
        except (TypeError, KeyError):
            ids.append(getattr(progress, "batchId", None))
    return ids


def _conditions_df():
    valid_from = datetime(2026, 7, 14, 11, 0, 0)
    return spark.createDataFrame(
        [
            (
                "condition.temperature_high",
                ["telemetry.observed"],
                "machine",
                {
                    "enter_when": "cast(payload['temperature'] as double) > 90",
                    "exit_when": "cast(payload['temperature'] as double) <= 90",
                },
                True,
                valid_from,
                None,
            ),
            (
                "condition.thermal_excursion",
                [f"{EPISODE_ID}.closed"],
                "machine",
                {"enter_when": "payload['status'] = 'closed'", "exit_when": "false"},
                True,
                valid_from,
                None,
            ),
        ],
        conditions_schema(),
    )


def _diag_tables():
    for entity_id, columns in (
        ("silver.events", ["event_type", "subject_id", "source_system", "event_ts"]),
        ("silver.episodes", ["subject_id", "status", "close_reason", "end_event_synthetic"]),
    ):
        try:
            _diag(entity_id, [tuple(r) for r in _read(entity_id).select(*columns).collect()])
        except Exception as exc:  # noqa: BLE001 - diagnostics only
            _diag(entity_id, f"unreadable: {exc}")


# ---------------------------------------------------------------------------
# Scenario
# ---------------------------------------------------------------------------


def main():
    _diag("spark_version", spark.version)
    _diag("session_class", f"{type(spark).__module__}.{type(spark).__name__}")

    remaining = collapse_temporal_stream()
    _check(
        "stream_pipe_registered",
        STREAM_PIPE in remaining and not any(p.startswith("temporal.chain.") for p in remaining),
        f"pipes after collapse: {remaining}",
    )

    for entity_id in ("bronze.telemetry", "bronze.probe", "silver.events", "silver.episodes"):
        _provider(entity_id).ensure_entity_table(_entity(entity_id))
        ref = _provider(entity_id)._get_table_reference(_entity(entity_id))
        _diag(f"table {entity_id}", ref.table_name or ref.table_path)

    result = ingest_conditions(
        _conditions_df(), resolver=RegisteredTemporalEntityResolver(), quarantine_entity_id=None
    )
    _check(
        "stream_conditions_ingested",
        result.ingested_count == 2 and not result.quarantined,
        f"ingested={result.ingested_count} quarantined={result.quarantined}",
    )

    starter = get_kindling_service(SimplePipeStreamStarter)
    for run, (telemetry_rows, probe_rows) in enumerate(RUNS, start=1):
        _append("bronze.telemetry", telemetry_rows, TELEMETRY_SCHEMA)
        _append("bronze.probe", probe_rows, PROBE_SCHEMA)
        query = starter.start_pipe_stream(
            STREAM_PIPE,
            options={
                "trigger": {"availableNow": True},
                "base_checkpoint_path": CHECKPOINT_BASE,
            },
        )
        terminated = query.awaitTermination(1800)
        if not terminated:
            query.stop()
        error = query.exception()
        _diag(f"run{run}_progress_batches", _batch_ids(query))
        _check(
            f"stream_run{run}_completed",
            bool(terminated) and error is None,
            "timed out" if not terminated else str(error)[:500],
        )

    _diag_tables()
    events = _read("silver.events").collect()
    episodes = _read("silver.episodes").filter(F.col("episode_type") == EPISODE_ID).collect()
    by_subject = {}
    for row in episodes:
        by_subject.setdefault(row.subject_id, []).append(
            (row.status, row.close_reason or "", bool(row.end_event_synthetic))
        )

    def event_subjects(event_type):
        return {row.subject_id for row in events if row.event_type == event_type}

    def check_both_sources():
        systems = {row.source_system for row in events if row.event_type == "telemetry.observed"}
        _check(
            "stream_both_sources_read",
            systems == {"system-test", "handheld-probe"},
            f"base event source systems: {sorted(systems)}",
        )

    def check_hot():
        _check(
            "stream_cross_source_episode_closed_then_reopened",
            sorted(by_subject.get("machine-hot", []))
            == [("closed", "end_event", False), ("open", "", False)],
            f"machine-hot episodes: {by_subject.get('machine-hot')}",
        )

    def check_late():
        _check(
            "stream_late_end_supersedes_expiry",
            by_subject.get("machine-late") == [("closed", "end_event", False)]
            and "machine-late" in event_subjects(f"{EPISODE_ID}.expired")
            and "machine-late" in event_subjects(f"{EPISODE_ID}.closed"),
            f"machine-late episodes: {by_subject.get('machine-late')}",
        )

    def check_probe():
        _check(
            "stream_probe_episode_closed",
            by_subject.get("machine-probe") == [("closed", "end_event", False)],
            f"machine-probe episodes: {by_subject.get('machine-probe')}",
        )

    def check_cool_subject():
        _check(
            "stream_cool_subject_has_no_episode",
            "machine-other" not in by_subject,
            f"machine-other episodes: {by_subject.get('machine-other')}",
        )

    def check_higher_order():
        entered = event_subjects("condition.thermal_excursion.entered")
        _check(
            "stream_higher_order_condition",
            {"machine-hot", "machine-late", "machine-probe"} <= entered,
            f"thermal excursion entered for: {sorted(entered)}",
        )

    def check_manifest():
        manifest = spark.read.json(f"{CHECKPOINT_BASE}/{STREAM_PIPE}/temporal_batches")
        batch_ids = sorted(row.batch_id for row in manifest.collect())
        _diag("manifest_batch_ids", batch_ids)
        _check(
            "stream_batches_pinned",
            len(batch_ids) >= len(RUNS) and len(set(batch_ids)) == len(batch_ids),
            f"manifest batch ids: {batch_ids}",
        )

    for name, fn in (
        ("stream_both_sources_read", check_both_sources),
        ("stream_cross_source_episode_closed_then_reopened", check_hot),
        ("stream_late_end_supersedes_expiry", check_late),
        ("stream_probe_episode_closed", check_probe),
        ("stream_cool_subject_has_no_episode", check_cool_subject),
        ("stream_higher_order_condition", check_higher_order),
        ("stream_batches_pinned", check_manifest),
    ):
        _step(name, fn)


def cleanup():
    for entity_id in (
        "bronze.telemetry",
        "bronze.probe",
        "silver.events",
        "silver.episodes",
        "silver.conditions",
    ):
        try:
            ref = _provider(entity_id)._get_table_reference(_entity(entity_id))
            if (is_databricks or is_synapse) and ref.table_name:
                quoted = ".".join(f"`{part}`" for part in ref.table_name.split("."))
                spark.sql(f"DROP TABLE IF EXISTS {quoted}")
        except Exception as exc:  # noqa: BLE001 - best effort
            _diag("cleanup_failed", f"{entity_id}: {exc}")
    for label, path in (("tables", f"{table_root}/{PREFIX}"), ("checkpoints", CHECKPOINT_BASE)):
        try:
            if platform_service.exists(path):
                platform_service.delete(path, recurse=True)
        except Exception as exc:  # noqa: BLE001
            _diag("cleanup_failed", f"{label}: {exc}")


try:
    main()
except Exception:  # noqa: BLE001
    _diag("fatal", traceback.format_exc()[-2000:].replace("\n", " | "))
    results.setdefault("stream_completed", False)

overall = bool(results) and all(results.values())
if overall or str(config_service.get("temporal_stream_keep_tables") or "").lower() != "true":
    cleanup()
failed = [name for name, ok in results.items() if not ok]
line = f"TEST_ID={test_id} status=COMPLETED result={'PASSED' if overall else 'FAILED'}"
if failed:
    line += f" failed_tests={','.join(failed)}"
_emit(line)
sys.exit(0 if overall else 1)
