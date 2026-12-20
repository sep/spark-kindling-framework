#!/usr/bin/env python3
"""Temporal streaming driver Phase 0 spike, platform half (#397). Not for merge.

The platform twin of spikes/temporal_streaming_phase0/spike.py: one packed
query (a rate-micro-batch tick source and a Delta source) whose foreachBatch
callback runs the chain computation and merges events and episodes into
platform tables resolved through Kindling's Delta provider.

The base-event transform and the condition predicates live in a module this
app writes to a driver-local temp directory and imports there, so the module
is importable on the driver only (an app module a Connect worker cannot
import). The callback captures only driver-resolved, picklable values.

Scenario: m1 and m2 enter a condition; m1's real end closes it on a data
trigger; with no new data a tick-only trigger expires m2; m2's real end then
arrives late (timestamped before the expiry instant) and supersedes it.

Each outcome emits a TEST_ID marker; DIAG lines carry the measurements.
"""

import importlib
import os
import sys
import tempfile
import time
import traceback
from datetime import datetime, timedelta

from kindling.data_entities import DataEntities, DataEntityRegistry
from kindling.entity_provider_registry import EntityProviderRegistry
from kindling.injection import get_kindling_service
from kindling.platform_provider import PlatformServiceProvider
from kindling.spark_config import ConfigService
from kindling.spark_log_provider import PythonLoggerProvider
from kindling.spark_session import get_or_create_spark_session
from kindling_ext_temporal.entities import episodes_schema, events_schema
from kindling_ext_temporal.registry import EpisodeMetadata
from kindling_ext_temporal.validation import ConditionRule
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logger = get_kindling_service(PythonLoggerProvider).get_logger("temporal-streaming-spike")
config_service = get_kindling_service(ConfigService)
test_id = str(config_service.get("test_id") or "unknown").replace("-", "_")
platform_service = get_kindling_service(PlatformServiceProvider).get_service()
platform_name = platform_service.get_platform_name() if platform_service else "unknown"

TRIGGER_SECONDS = int(config_service.get("spike_trigger_seconds") or 5)
EXPIRES_AFTER_SECONDS = int(config_service.get("spike_expires_after_seconds") or 90)
TICK = "__tick"
SOURCE_ID = "bronze.telemetry"
SOURCE_COLUMNS = ["machine_id", "reading_ts", "temperature"]

results = {}


def _emit(line):
    logger.info(line)
    print(line, flush=True)


def _check(name, ok, reason=""):
    results[name] = bool(ok)
    status = "PASSED" if ok else "FAILED"
    _emit(
        f"TEST_ID={test_id} test={name} status={status}"
        + (f" reason={reason}" if reason and not ok else "")
    )


def _diag(label, value):
    _emit(f"TEST_ID={test_id} DIAG {label}={value}")


_emit(
    f"TEST_ID={test_id} status=STARTED platform={platform_name} component=temporal_streaming_spike"
)

APP_MODULE_NAME = f"spike_rules_{test_id}"
APP_MODULE_SOURCE = """
from pyspark.sql import functions as F


def to_envelope(df):
    return df.select(
        F.sha2(
            F.concat_ws("||", F.col("machine_id"), F.col("reading_ts").cast("string")), 256
        ).alias("event_id"),
        F.lit("telemetry.observed").alias("event_type"),
        F.lit(0).alias("generation"),
        F.lit("base").alias("event_class"),
        F.lit("machine").alias("subject_type"),
        F.col("machine_id").alias("subject_id"),
        F.col("reading_ts").alias("event_ts"),
        F.lit("sensor").alias("source_system"),
        F.lit(None).cast("string").alias("correlation_id"),
        F.create_map(F.lit("temperature"), F.col("temperature").cast("string")).alias("payload"),
        F.lit(None).cast("map<string,string>").alias("attributes"),
        F.current_timestamp().alias("ingested_at"),
    )


def enter_when(df):
    return F.col("payload")["temperature"].cast("double") > 90


def exit_when(df):
    return F.col("payload")["temperature"].cast("double") <= 90
"""

TELEMETRY_SCHEMA = StructType(
    [
        StructField("machine_id", StringType(), False),
        StructField("reading_ts", TimestampType(), False),
        StructField("temperature", DoubleType(), False),
    ]
)
LOG_SCHEMA = StructType(
    [
        StructField("batch_id", LongType(), False),
        StructField("worker_pid", LongType(), True),
        StructField("app_module_importable", BooleanType(), True),
        StructField("checkpoint_method", StringType(), True),
        StructField("tick_rows", LongType(), True),
        StructField("tick_ts", TimestampType(), True),
        StructField("source_rows", LongType(), True),
        StructField("evaluation_time", TimestampType(), True),
        StructField("episodes", LongType(), True),
        StructField("expired", LongType(), True),
        StructField("wall_start", TimestampType(), True),
        StructField("seconds", DoubleType(), True),
    ]
)


def make_batch_fn(plan):
    """Per-batch callback: only picklable, driver-resolved values are captured."""

    def run_batch(batch_df, batch_id):
        import importlib.util as ilu
        import os as _os
        import time as _time
        from datetime import datetime as _dt

        from kindling.entity_provider_delta import DeltaTableReference
        from kindling_ext_temporal.engine import ConditionEngineRunner, EpisodeRunner
        from kindling_ext_temporal.entities import events_schema as _events_schema
        from pyspark.sql import functions as _F

        started = _time.time()
        wall_start = _dt.now()
        spark = batch_df.sparkSession
        methods = set()

        def table(ref):
            name, path, mode = ref
            return DeltaTableReference(
                table_name=name, table_path=path, access_mode=mode, spark=spark
            ).get_delta_table()

        def materialize(df):
            try:
                out = df.localCheckpoint(eager=True)
                methods.add("localCheckpoint")
                return out
            except Exception as exc:  # noqa: BLE001 - record the fallback
                methods.add(f"persist({type(exc).__name__})")
                out = df.persist()
                out.count()
                return out

        ticks = (
            batch_df.filter(_F.col("__source") == _F.lit(plan["tick"]))
            .select("__tick_ts")
            .collect()
        )
        source = batch_df.filter(_F.col("__source") == _F.lit(plan["source_id"])).select(
            *[_F.col(f"__0__{c}").alias(c) for c in plan["source_columns"]]
        )
        source_rows = source.count()
        tick_ts = max((r["__tick_ts"] for r in ticks), default=None)
        evaluation_time = wall_start.replace(microsecond=0) if source_rows == 0 else None

        priors = materialize(table(plan["episodes"]).toDF())
        if source_rows:
            stratum = materialize(plan["transform"](source))
        else:
            stratum = spark.createDataFrame([], _events_schema())
        boundaries = materialize(ConditionEngineRunner().execute_rules(stratum, plan["rules"]))
        accumulated = stratum.unionByName(boundaries)
        determinations = EpisodeRunner().execute_determination_events(
            accumulated,
            plan["episode"],
            evaluation_time=evaluation_time,
            existing_episodes_df=priors,
        )
        events = materialize(accumulated.unionByName(determinations).dropDuplicates(["event_id"]))
        (
            table(plan["events"])
            .alias("t")
            .merge(events.alias("s"), "t.event_id = s.event_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        episodes = materialize(
            EpisodeRunner().execute(
                events,
                plan["episode"],
                evaluation_time=evaluation_time,
                existing_episodes_df=priors,
            )
        )
        (
            table(plan["episodes"])
            .alias("t")
            .merge(episodes.alias("s"), "t.episode_id = s.episode_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        log_row = spark.createDataFrame(
            [
                (
                    int(batch_id),
                    _os.getpid(),
                    ilu.find_spec(plan["app_module_name"]) is not None,
                    ",".join(sorted(methods)),
                    len(ticks),
                    tick_ts,
                    source_rows,
                    evaluation_time,
                    episodes.count(),
                    episodes.filter(_F.col("status") == _F.lit("expired")).count(),
                    wall_start,
                    _time.time() - started,
                )
            ],
            plan["log_schema"],
        )
        (
            table(plan["log"])
            .alias("t")
            .merge(log_row.alias("s"), "t.batch_id = s.batch_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    return run_batch


def main():
    from pyspark import cloudpickle

    spark = get_or_create_spark_session()
    import pyspark

    _diag("pyspark", pyspark.__version__)
    _diag("spark_version", spark.version)
    _diag("session_class", f"{type(spark).__module__}.{type(spark).__name__}")
    _diag("driver_pid", os.getpid())
    _diag("trigger_seconds", TRIGGER_SECONDS)
    _diag("expires_after_seconds", EXPIRES_AFTER_SECONDS)

    # ---- storage, resolved through the Delta provider ------------------------
    prefix = f"spike_temporal_stream_{test_id}"
    table_root = config_service.get("kindling.storage.table_root") or "Tables"
    checkpoint_root = config_service.get("kindling.storage.checkpoint_root") or "Files/checkpoints"
    chk_base = f"{checkpoint_root}/{prefix}"
    is_databricks = platform_name == "databricks"
    is_synapse = platform_name == "synapse"
    catalog = config_service.get("kindling.storage.table_catalog")
    schema = config_service.get("kindling.storage.table_schema")
    if is_databricks and (not catalog or not schema):
        row = spark.sql("SELECT current_catalog() AS c, current_schema() AS s").first()
        catalog, schema = catalog or row["c"], schema or row["s"]
    if is_synapse and not schema:
        schema = spark.sql("SELECT current_database() AS s").first()["s"]

    def tags(leaf):
        if is_databricks:
            return {
                "provider_type": "delta",
                "provider.access_mode": "catalog",
                "provider.table_name": f"{catalog}.{schema}.{prefix}_{leaf}",
            }
        if is_synapse:
            qualified = f"{catalog}.{schema}" if catalog else schema
            return {
                "provider_type": "delta",
                "provider.access_mode": "catalog",
                "provider.table_name": f"{qualified}.{prefix}_{leaf}",
            }
        # Fabric defaults to catalog access, which ignores provider.path and
        # derives a lakehouse-qualified name: force path-based storage access.
        return {
            "provider_type": "delta",
            "provider.access_mode": "storage",
            "provider.path": f"{table_root}/{prefix}/{leaf}",
        }

    specs = {
        "source": ("spike.source", TELEMETRY_SCHEMA, ["machine_id", "reading_ts"]),
        "events": ("spike.events", events_schema(), ["event_id"]),
        "episodes": ("spike.episodes", episodes_schema(), ["episode_id"]),
        "log": ("spike.log", LOG_SCHEMA, ["batch_id"]),
    }
    entity_registry = get_kindling_service(DataEntityRegistry)
    provider_registry = get_kindling_service(EntityProviderRegistry)
    entities, providers, refs = {}, {}, {}
    for key, (entity_id, entity_schema, merge_columns) in specs.items():
        DataEntities.entity(
            entityid=entity_id,
            name=f"{prefix}_{key}",
            merge_columns=merge_columns,
            tags=tags(key),
            schema=entity_schema,
            partition_columns=[],
        )
        entity = entity_registry.get_entity_definition(entity_id)
        provider = provider_registry.get_provider_for_entity(entity)
        provider.ensure_entity_table(entity)
        ref = provider._get_table_reference(entity)
        entities[key], providers[key] = entity, provider
        refs[key] = (ref.table_name, ref.table_path, ref.access_mode)
        _diag(f"table_{key}", ref.table_name or ref.table_path)

    def read(key):
        return providers[key].read_entity(entities[key])

    def append_readings(rows):
        providers["source"].append_to_entity(
            spark.createDataFrame(rows, TELEMETRY_SCHEMA), entities["source"]
        )

    def wait_until(key, condition, timeout):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if read(key).filter(condition).count():
                return True
            time.sleep(2)
        return False

    # ---- the driver-only app module ------------------------------------------
    module_dir = tempfile.mkdtemp(prefix="spike-app-")
    with open(os.path.join(module_dir, f"{APP_MODULE_NAME}.py"), "w") as handle:
        handle.write(APP_MODULE_SOURCE)
    sys.path.insert(0, module_dir)
    app = importlib.import_module(APP_MODULE_NAME)

    now = datetime.now().replace(microsecond=0)
    append_readings([("m1", now, 95.0), ("m2", now, 96.0)])

    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="spike.episodes",
        events_entity_id="spike.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expires_after_seconds=EXPIRES_AFTER_SECONDS,
        subject_type="machine",
    )
    rule = ConditionRule(
        condition_id="condition.temperature_high",
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters={"enter_when": app.enter_when, "exit_when": app.exit_when},
    )
    plan = {
        "tick": TICK,
        "source_id": SOURCE_ID,
        "source_columns": SOURCE_COLUMNS,
        "transform": app.to_envelope,
        "rules": [rule],
        "episode": episode,
        "events": refs["events"],
        "episodes": refs["episodes"],
        "log": refs["log"],
        "log_schema": LOG_SCHEMA,
        "app_module_name": APP_MODULE_NAME,
    }

    def packed_stream(start_ms):
        source_ref = providers["source"]._get_table_reference(entities["source"])
        ticks = (
            spark.readStream.format("rate-micro-batch")
            .option("rowsPerBatch", 1)
            .option("startTimestamp", start_ms)
            .option("advanceMillisPerBatch", TRIGGER_SECONDS * 1000)
            .load()
            .select(F.lit(TICK).alias("__source"), F.col("timestamp").alias("__tick_ts"))
        )
        data = source_ref.get_spark_read_stream(spark).select(
            F.lit(SOURCE_ID).alias("__source"),
            *[F.col(c).alias(f"__0__{c}") for c in SOURCE_COLUMNS],
        )
        return ticks.unionByName(data, allowMissingColumns=True)

    # ---- negative control: no by-value registration --------------------------
    def neg_fn(batch_df, batch_id):
        rule.parameters["enter_when"](batch_df)

    try:
        neg = (
            spark.readStream.format("rate-micro-batch")
            .option("rowsPerBatch", 1)
            .load()
            .writeStream.option("checkpointLocation", f"{chk_base}/neg")
            .trigger(availableNow=True)
            .foreachBatch(neg_fn)
            .start()
        )
        neg.awaitTermination(300)
        _diag("negative_control", "succeeded (callback can import the app module)")
    except Exception as exc:  # noqa: BLE001
        _diag("negative_control", f"failed: {str(exc).splitlines()[0][:300]}")

    # ---- main query ------------------------------------------------------------
    start_ms = int(time.time() * 1000)
    registered = APP_MODULE_NAME in cloudpickle.list_registry_pickle_by_value()
    cloudpickle.register_pickle_by_value(app)
    try:
        writer = (
            packed_stream(start_ms)
            .writeStream.option("checkpointLocation", f"{chk_base}/main")
            .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
            .foreachBatch(make_batch_fn(plan))
        )
    finally:
        if not registered:
            cloudpickle.unregister_pickle_by_value(app)
    query = writer.start()
    _check("spike_query_started", True)

    try:
        _check("spike_first_batch", wait_until("log", "source_rows > 0", 600))
        append_readings([("m1", now + timedelta(seconds=2), 80.0)])
        _check(
            "spike_m1_closed_by_real_end",
            wait_until("episodes", "subject_id = 'm1' AND status = 'closed'", 600),
        )
        _check(
            "spike_m2_expired",
            wait_until("episodes", "subject_id = 'm2' AND status = 'expired'", 900),
        )
        append_readings([("m2", now + timedelta(seconds=EXPIRES_AFTER_SECONDS - 10), 80.0)])
        _check(
            "spike_m2_late_end_supersedes_expiry",
            wait_until(
                "episodes",
                "subject_id = 'm2' AND status = 'closed' AND close_reason = 'end_event'",
                600,
            ),
        )
    except Exception as exc:  # noqa: BLE001
        _diag("driver_error", repr(exc)[:500])
    finally:
        error = query.exception()
        if error is not None:
            _diag("query_exception", str(error)[:1500].replace("\n", " | "))
        query.stop()
    _check("spike_query_ran_without_error", error is None)

    log = [r.asDict() for r in read("log").orderBy("batch_id").collect()]
    expiring = [r for r in log if r["expired"]]
    _check(
        "spike_m2_expired_on_tick_only_trigger",
        bool(expiring) and expiring[0]["source_rows"] == 0,
        f"expiring={expiring[:1]}",
    )
    _check("spike_every_trigger_has_tick", bool(log) and all(r["tick_rows"] == 1 for r in log))
    _check("spike_tick_only_triggers_fired", any(r["source_rows"] == 0 for r in log))
    event_types = [r["event_type"] for r in read("events").select("event_type").collect()]
    _check(
        "spike_expired_and_closed_events",
        event_types.count("episode.temperature_high_active.expired") == 1
        and event_types.count("episode.temperature_high_active.closed") == 2,
        f"event_types={sorted(event_types)}",
    )
    durations = sorted(r["seconds"] for r in log if r["seconds"] is not None)
    lags = [
        (r["wall_start"] - r["tick_ts"]).total_seconds()
        for r in log
        if r["wall_start"] is not None and r["tick_ts"] is not None
    ]
    _diag("batches", len(log))
    _diag("worker_pids", sorted({r["worker_pid"] for r in log}))
    _diag("app_module_importable_in_callback", sorted({r["app_module_importable"] for r in log}))
    _diag("checkpoint_methods", sorted({r["checkpoint_method"] for r in log}))
    if durations:
        _diag(
            "batch_seconds_min_median_max",
            [
                round(durations[0], 1),
                round(durations[len(durations) // 2], 1),
                round(durations[-1], 1),
            ],
        )
    if lags:
        _diag("tick_ts_lag_seconds_min_max", [round(min(lags), 1), round(max(lags), 1)])
    for r in log:
        _diag(
            "batch",
            f"{r['batch_id']} source_rows={r['source_rows']} eval={r['evaluation_time']} "
            f"episodes={r['episodes']} expired={r['expired']} seconds={round(r['seconds'] or 0, 1)}",
        )

    # ---- availableNow drain of the packed query --------------------------------
    try:
        drain = (
            packed_stream(start_ms)
            .writeStream.option("checkpointLocation", f"{chk_base}/drain")
            .trigger(availableNow=True)
            .foreachBatch(lambda df, batch_id: df.count())
            .start()
        )
        terminated = drain.awaitTermination(600)
        if not terminated:
            drain.stop()
        _check("spike_available_now_terminates", bool(terminated) and drain.exception() is None)
    except Exception as exc:  # noqa: BLE001
        _check("spike_available_now_terminates", False, str(exc).splitlines()[0][:300])

    # ---- cleanup ---------------------------------------------------------------
    for key in specs:
        name, path, _mode = refs[key]
        try:
            if is_databricks or is_synapse:
                quoted = ".".join(f"`{p}`" for p in name.split("."))
                spark.sql(f"DROP TABLE IF EXISTS {quoted}")
            elif path and platform_service.exists(path):
                platform_service.delete(path, recurse=True)
        except Exception as exc:  # noqa: BLE001 - best effort
            _diag("cleanup_failed", f"{key}: {exc}")
    try:
        if platform_service.exists(chk_base):
            platform_service.delete(chk_base, recurse=True)
    except Exception as exc:  # noqa: BLE001
        _diag("cleanup_failed", f"checkpoints: {exc}")


try:
    main()
except Exception:  # noqa: BLE001
    _diag("fatal", traceback.format_exc()[-2000:].replace("\n", " | "))
    results.setdefault("spike_completed", False)

overall = bool(results) and all(results.values())
failed = [name for name, ok in results.items() if not ok]
line = f"TEST_ID={test_id} status=COMPLETED result={'PASSED' if overall else 'FAILED'}"
if failed:
    line += f" failed_tests={','.join(failed)}"
_emit(line)
sys.exit(0 if overall else 1)
