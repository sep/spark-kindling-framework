"""Phase 0 spike for the temporal streaming driver (#397). Not for merge.

Answers the proposal's Phase 0 questions on one Spark session:

1. Can a ``rate-micro-batch`` tick source and a Delta streaming source be
   packed into one query (``__source`` + prefixed columns, unionByName with
   allowMissingColumns), and do ticks fire triggers when the Delta source is
   idle?
2. Does the chain computation (``_checkpoint`` = ``localCheckpoint``, the
   condition engine, both EpisodeRunner paths, Delta merges through the
   batch's own session) run inside ``foreachBatch``? Under Spark Connect the
   callback runs in a separate Python worker with no Kindling bootstrap.
3. Do a base-event transform and registry predicates defined in an app
   module that is NOT importable in that worker travel by value through
   cloudpickle? (Connect only; a negative control shows the failure without
   by-value registration.)
4. Does ``Trigger.AvailableNow`` terminate for the packed query (the
   proposal's stream -> batch handoff drain)?

Run from the repository root:

    PYTHONPATH=.:packages:packages/extensions/kindling_ext_temporal \
        python spikes/temporal_streaming_phase0/spike.py --mode classic|connect

``--mode connect`` needs PySpark 4 (``.venv-spark4``); it sets
SPARK_API_MODE=connect so the builder starts a local Spark Connect server.
Prints a JSON report and exits non-zero if a check fails.
"""

import argparse
import importlib
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import time
import traceback
from datetime import datetime, timedelta

APP_MODULE_NAME = "spike_temporal_app"
APP_MODULE_SOURCE = '''
"""A user app module: importable on the driver only."""
from pyspark.sql import functions as F


def to_envelope(df):
    """Base-event transform: telemetry rows to the temporal event envelope."""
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
'''

SOURCE_ID = "bronze.telemetry"
SOURCE_COLUMNS = ["machine_id", "reading_ts", "temperature"]
TICK = "__tick"


def build_session(mode):
    if mode == "connect":
        os.environ["SPARK_API_MODE"] = "connect"
        from tests.spark_test_helper import connect_server_submit_args

        os.environ.setdefault("PYSPARK_SUBMIT_ARGS", connect_server_submit_args())
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("temporal-streaming-phase0")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def load_app_module(workdir):
    """Write the app module outside PYTHONPATH and import it on the driver only."""
    app_dir = os.path.join(workdir, "app")
    os.makedirs(app_dir)
    with open(os.path.join(app_dir, f"{APP_MODULE_NAME}.py"), "w") as handle:
        handle.write(APP_MODULE_SOURCE)
    sys.path.insert(0, app_dir)
    return importlib.import_module(APP_MODULE_NAME)


LOG_COLUMNS = (
    "batch_id long, worker_pid long, app_module_importable boolean, "
    "has_local_checkpoint boolean, tick_rows long, tick_ts timestamp, source_rows long, "
    "evaluation_time timestamp, boundaries long, events long, episodes long, expired long, "
    "wall_start timestamp, seconds double"
)


def make_batch_fn(plan):
    """The per-batch callback. Captures only picklable driver-resolved values."""

    def run_batch(batch_df, batch_id):
        import importlib.util as ilu
        import os as _os
        import time as _time
        from datetime import datetime as _dt

        from delta.tables import DeltaTable
        from kindling_ext_temporal.chain import _checkpoint
        from kindling_ext_temporal.engine import ConditionEngineRunner, EpisodeRunner
        from kindling_ext_temporal.entities import events_schema
        from pyspark.sql import functions as F

        started = _time.time()
        wall_start = _dt.now()
        spark = batch_df.sparkSession

        # 1. split the packed batch
        ticks = batch_df.filter(F.col("__source") == F.lit(TICK)).select("__tick_ts").collect()
        source = batch_df.filter(F.col("__source") == F.lit(plan["source_id"])).select(
            *[F.col(f"__0__{c}").alias(c) for c in plan["source_columns"]]
        )
        source_rows = source.count()
        tick_ts = max((r["__tick_ts"] for r in ticks), default=None)
        # tick-only trigger: evaluate at the wall clock (the proposal pins this
        # instant per batch_id in a manifest; the rate source's own timestamp
        # advances per batch, not per second, so it lags under load);
        # data trigger: no evaluation time, the slice's max event_ts
        evaluation_time = wall_start.replace(microsecond=0) if source_rows == 0 else None

        # 2. pre-revision prior state, materialized once
        priors = _checkpoint(spark.read.format("delta").load(plan["episodes_path"]))

        # 3. chain events computation (one generation is enough here)
        if source_rows:
            stratum = _checkpoint(plan["transform"](source))
        else:
            stratum = spark.createDataFrame([], events_schema())
        boundaries = _checkpoint(ConditionEngineRunner().execute_rules(stratum, plan["rules"]))
        accumulated = stratum.unionByName(boundaries)
        determinations = EpisodeRunner().execute_determination_events(
            accumulated,
            plan["episode"],
            evaluation_time=evaluation_time,
            existing_episodes_df=priors,
        )
        events = _checkpoint(accumulated.unionByName(determinations).dropDuplicates(["event_id"]))

        # 4. merge events, then episodes from the same in-memory frame
        (
            DeltaTable.forPath(spark, plan["events_path"])
            .alias("t")
            .merge(events.alias("s"), "t.event_id = s.event_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        episodes = _checkpoint(
            EpisodeRunner().execute(
                events,
                plan["episode"],
                evaluation_time=evaluation_time,
                existing_episodes_df=priors,
            )
        )
        (
            DeltaTable.forPath(spark, plan["episodes_path"])
            .alias("t")
            .merge(episodes.alias("s"), "t.episode_id = s.episode_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        spark.createDataFrame(
            [
                (
                    int(batch_id),
                    _os.getpid(),
                    ilu.find_spec(plan["app_module_name"]) is not None,
                    hasattr(batch_df, "localCheckpoint"),
                    len(ticks),
                    tick_ts,
                    source_rows,
                    evaluation_time,
                    boundaries.count(),
                    events.count(),
                    episodes.count(),
                    episodes.filter(F.col("status") == F.lit("expired")).count(),
                    wall_start,
                    _time.time() - started,
                )
            ],
            plan["log_columns"],
        ).write.format("delta").mode("append").save(plan["log_path"])

    return run_batch


def packed_stream(spark, source_path, trigger_ms, start_ms):
    from pyspark.sql import functions as F

    ticks = (
        spark.readStream.format("rate-micro-batch")
        .option("rowsPerBatch", 1)
        .option("startTimestamp", start_ms)
        .option("advanceMillisPerBatch", trigger_ms)
        .load()
        .select(F.lit(TICK).alias("__source"), F.col("timestamp").alias("__tick_ts"))
    )
    data = (
        spark.readStream.format("delta")
        .load(source_path)
        .select(
            F.lit(SOURCE_ID).alias("__source"),
            *[F.col(c).alias(f"__0__{c}") for c in SOURCE_COLUMNS],
        )
    )
    return ticks.unionByName(data, allowMissingColumns=True)


def append_readings(spark, path, rows):
    spark.createDataFrame(
        rows, "machine_id string, reading_ts timestamp, temperature double"
    ).write.format("delta").mode("append").save(path)


def wait_for_batches(spark, log_path, count, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if spark.read.format("delta").load(log_path).count() >= count:
                return True
        except Exception:  # noqa: BLE001 - log table not created yet
            pass
        time.sleep(1)
    return False


def wait_until(spark, path, condition, timeout):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if spark.read.format("delta").load(path).filter(condition).count():
            return True
        time.sleep(1)
    raise TimeoutError(f"{condition} not reached in {timeout}s")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["classic", "connect"], required=True)
    parser.add_argument("--trigger-seconds", type=int, default=3)
    parser.add_argument("--expires-after-seconds", type=int, default=60)
    args = parser.parse_args()

    workdir = tempfile.mkdtemp(prefix="temporal-phase0-")
    report = {"mode": args.mode, "checks": {}, "notes": {}}
    checks = report["checks"]
    spark = build_session(args.mode)
    try:
        import pyspark
        from kindling_ext_temporal.entities import episodes_schema, events_schema
        from kindling_ext_temporal.registry import EpisodeMetadata
        from kindling_ext_temporal.validation import ConditionRule
        from pyspark import cloudpickle

        report["notes"]["pyspark"] = pyspark.__version__
        report["notes"]["driver_pid"] = os.getpid()
        app = load_app_module(workdir)

        paths = {
            name: os.path.join(workdir, name)
            for name in ("source", "events", "episodes", "log", "chk", "chk_drain", "chk_neg")
        }
        spark.createDataFrame([], events_schema()).write.format("delta").save(paths["events"])
        spark.createDataFrame([], episodes_schema()).write.format("delta").save(paths["episodes"])

        now = datetime.now().replace(microsecond=0)
        append_readings(spark, paths["source"], [("m1", now, 95.0), ("m2", now, 96.0)])

        episode = EpisodeMetadata(
            episodeid="episode.temperature_high_active",
            output_entity_id="silver.episodes",
            events_entity_id="silver.events",
            start_event="condition.temperature_high.entered",
            end_event="condition.temperature_high.exited",
            condition_id="condition.temperature_high",
            expires_after_seconds=args.expires_after_seconds,
            subject_type="machine",
        )
        rule = ConditionRule(
            condition_id="condition.temperature_high",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            parameters={"enter_when": app.enter_when, "exit_when": app.exit_when},
        )
        plan = {
            "source_id": SOURCE_ID,
            "source_columns": SOURCE_COLUMNS,
            "transform": app.to_envelope,
            "rules": [rule],
            "episode": episode,
            "events_path": paths["events"],
            "episodes_path": paths["episodes"],
            "log_path": paths["log"],
            "log_columns": LOG_COLUMNS,
            "app_module_name": APP_MODULE_NAME,
        }
        trigger_ms = args.trigger_seconds * 1000

        # ---- negative control: no by-value registration (Connect only) -----
        if args.mode == "connect":
            neg_rule = ConditionRule(
                condition_id="condition.neg",
                consumes_event_type=["telemetry.observed"],
                subject_type="machine",
                parameters={"enter_when": app.enter_when, "exit_when": app.exit_when},
            )

            def neg_fn(batch_df, batch_id):
                neg_rule.parameters["enter_when"](batch_df)

            try:
                q = (
                    spark.readStream.format("rate-micro-batch")
                    .option("rowsPerBatch", 1)
                    .load()
                    .writeStream.option("checkpointLocation", paths["chk_neg"])
                    .trigger(availableNow=True)
                    .foreachBatch(neg_fn)
                    .start()
                )
                q.awaitTermination(120)
                checks["negative_control_fails_without_by_value"] = False
                report["notes"]["negative_control"] = "query succeeded unexpectedly"
            except Exception as exc:  # noqa: BLE001
                message = str(exc)
                checks["negative_control_fails_without_by_value"] = (
                    APP_MODULE_NAME in message or "ModuleNotFoundError" in message
                )
                report["notes"]["negative_control"] = message.splitlines()[0][:300]

        # ---- main query ------------------------------------------------------
        start_ms = int(time.time() * 1000)
        stream = packed_stream(spark, paths["source"], trigger_ms, start_ms)
        # Spark Connect pickles the callback inside foreachBatch(), not at
        # start(): the by-value registration must wrap that call.
        registered = APP_MODULE_NAME in cloudpickle.list_registry_pickle_by_value()
        cloudpickle.register_pickle_by_value(app)
        try:
            writer = (
                stream.writeStream.option("checkpointLocation", paths["chk"])
                .trigger(processingTime=f"{args.trigger_seconds} seconds")
                .foreachBatch(make_batch_fn(plan))
            )
        finally:
            if not registered:
                cloudpickle.unregister_pickle_by_value(app)
        query = writer.start()

        query_error = None
        try:
            checks["first_batches"] = wait_for_batches(spark, paths["log"], 1, 180)
            # 1. m1 ends inside m2's expiry window: a data trigger closes m1,
            #    and its event-time horizon (now+2s) cannot expire m2.
            append_readings(spark, paths["source"], [("m1", now + timedelta(seconds=2), 80.0)])
            wait_until(spark, paths["episodes"], "subject_id = 'm1' AND status = 'closed'", 180)
            # 2. idle: only a tick-only trigger can expire m2.
            wait_until(spark, paths["episodes"], "subject_id = 'm2' AND status = 'expired'", 300)
            # 3. m2's real end arrives late, timestamped before its expiry
            #    instant: it supersedes the synthetic end (#399 fix).
            append_readings(
                spark,
                paths["source"],
                [("m2", now + timedelta(seconds=args.expires_after_seconds - 10), 80.0)],
            )
            wait_until(spark, paths["episodes"], "subject_id = 'm2' AND status = 'closed'", 180)
        except Exception as exc:  # noqa: BLE001
            query_error = repr(exc)
        finally:
            if query.exception() is not None:
                query_error = str(query.exception())[:2000]
            query.stop()

        report["notes"]["query_error"] = query_error
        checks["query_ran_without_error"] = query_error is None
        log = [
            r.asDict()
            for r in spark.read.format("delta").load(paths["log"]).orderBy("batch_id").collect()
        ]
        report["batches"] = [
            {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in row.items()}
            for row in log
        ]
        checks["every_trigger_has_a_tick"] = bool(log) and all(r["tick_rows"] == 1 for r in log)
        checks["tick_only_triggers_fired"] = any(r["source_rows"] == 0 for r in log)
        checks["data_triggers_fired"] = sum(r["source_rows"] for r in log) == 4
        checks["local_checkpoint_available_in_callback"] = bool(log) and all(
            r["has_local_checkpoint"] for r in log
        )
        if args.mode == "connect":
            checks["callback_ran_in_separate_worker"] = bool(log) and all(
                r["worker_pid"] != os.getpid() for r in log
            )
            checks["app_module_not_importable_in_worker"] = bool(log) and not any(
                r["app_module_importable"] for r in log
            )
        lags = [
            (r["wall_start"] - r["tick_ts"]).total_seconds()
            for r in log
            if r["tick_ts"] is not None and r["wall_start"] is not None
        ]
        report["notes"]["tick_ts_lag_seconds_min_max"] = [min(lags), max(lags)] if lags else None

        episodes = {
            r["subject_id"]: r for r in spark.read.format("delta").load(paths["episodes"]).collect()
        }
        event_types = sorted(
            r["event_type"]
            for r in spark.read.format("delta").load(paths["events"]).select("event_type").collect()
        )
        report["episodes"] = {
            k: {
                "status": v["status"],
                "close_reason": v["close_reason"],
                "end_time": str(v["end_time"]),
            }
            for k, v in episodes.items()
        }
        report["event_types"] = event_types
        expiring = [r for r in log if r["expired"]]
        report["notes"]["expiring_batch"] = expiring[0]["batch_id"] if expiring else None
        checks["m1_closed_by_real_end"] = (
            episodes.get("m1") is not None and episodes["m1"]["status"] == "closed"
        )
        checks["m2_expired_on_tick_only_trigger"] = (
            bool(expiring)
            and expiring[0]["source_rows"] == 0
            and expiring[0]["evaluation_time"] is not None
        )
        checks["m2_late_real_end_supersedes_expiry"] = (
            episodes.get("m2") is not None
            and episodes["m2"]["status"] == "closed"
            and episodes["m2"]["close_reason"] == "end_event"
        )
        checks["expired_and_closed_events_emitted"] = (
            event_types.count("episode.temperature_high_active.expired") == 1
            and event_types.count("episode.temperature_high_active.closed") == 2
        )

        # ---- availableNow drain of the packed query --------------------------
        try:
            drain = (
                packed_stream(spark, paths["source"], trigger_ms, start_ms)
                .writeStream.option("checkpointLocation", paths["chk_drain"])
                .trigger(availableNow=True)
                .foreachBatch(lambda df, batch_id: df.count())
                .start()
            )
            terminated = drain.awaitTermination(120)
            if not terminated:
                drain.stop()
            checks["available_now_terminates"] = bool(terminated) and drain.exception() is None
        except Exception as exc:  # noqa: BLE001
            checks["available_now_terminates"] = False
            report["notes"]["available_now_error"] = str(exc).splitlines()[0][:300]
    except Exception:  # noqa: BLE001
        report["notes"]["fatal"] = traceback.format_exc()[-3000:]
        checks["completed"] = False
    finally:
        spark.stop()
        shutil.rmtree(workdir, ignore_errors=True)

    print(json.dumps(report, indent=2, default=str))
    sys.exit(0 if checks and all(checks.values()) else 1)


if __name__ == "__main__":
    main()
