"""Temporal streaming driver (#397, Phase 1) against real Delta.

The stream pipe's foreachBatch callback (``TemporalStreamBatch``) must:

- produce the same tables as the batch chain run over the same slices
  (driver parity),
- leave the tables unchanged when a micro-batch is replayed, including after
  a failure between the events and the episodes merges, and when a rule
  changes or the clock passes an expiry between the failed attempt and the
  retry (the gate for skipping the batch-closed reconstruction),
- pick up a conditions rule ingested between micro-batches, while a retry of
  an earlier batch keeps the rule version its first attempt pinned,
- run with no DI container at all after a cloudpickle round trip, as in a
  Spark Connect worker.

The end-to-end test starts the stream pipe through ``SimplePipeStreamStarter``
with an ``availableNow`` trigger, so the core sink hook is exercised too.
"""

import dataclasses
import shutil
import tempfile
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from tests.spark_test_helper import (
    _teardown_non_delta_jvm,
    _worker_scoped_ivy_dir,
    set_spark_log_level,
)

pytestmark = [pytest.mark.integration, pytest.mark.requires_spark]

EXTENSION_PACKAGE_ROOT = (
    Path(__file__).resolve().parents[2] / "packages" / "extensions" / "kindling_ext_temporal"
)

T0 = datetime(2026, 7, 14, 12, 0, 0)
T_END = datetime(2026, 7, 14, 12, 10, 0)
TELEMETRY_COLUMNS = ["machine_id", "reading_ts", "temperature"]


@pytest.fixture(autouse=True)
def _extension_package_on_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXTENSION_PACKAGE_ROOT))


@pytest.fixture(scope="module")
def spark():
    _teardown_non_delta_jvm()
    builder = (
        SparkSession.builder.appName("TemporalStreamingDriver")
        .config("spark.jars.ivy", _worker_scoped_ivy_dir())
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    set_spark_log_level(spark, "ERROR")
    yield spark
    spark.stop()


@pytest.fixture
def temp_dir():
    path = tempfile.mkdtemp(prefix="kindling-temporal-stream-")
    yield Path(path)
    shutil.rmtree(path, ignore_errors=True)


def _logger_provider():
    provider = MagicMock()
    provider.get_logger.return_value = MagicMock()
    return provider


def _delta_provider(spark, root: Path, monkeypatch):
    from kindling.data_entities import EntityNameMapper, EntityPathLocator
    from kindling.entity_provider_delta import DeltaEntityProvider
    from kindling.signaling import SignalProvider
    from kindling.spark_config import ConfigService
    from kindling.spark_log_provider import PythonLoggerProvider

    monkeypatch.setattr("kindling.entity_provider_delta.get_or_create_spark_session", lambda: spark)
    config = MagicMock(spec=ConfigService)
    config.get.side_effect = lambda key, default=None: (
        "storage" if key == "kindling.delta.access_mode" else default
    )
    name_mapper = MagicMock(spec=EntityNameMapper)
    name_mapper.get_table_name.side_effect = lambda entity: entity.entityid.replace(".", "_")
    path_locator = MagicMock(spec=EntityPathLocator)
    path_locator.get_table_path.side_effect = lambda entity: str(root / entity.entityid)
    logger_provider = MagicMock(spec=PythonLoggerProvider)
    logger_provider.get_logger.return_value = MagicMock()
    return DeltaEntityProvider(
        config=config,
        entity_name_mapper=name_mapper,
        path_locator=path_locator,
        tp=logger_provider,
        signal_provider=MagicMock(spec=SignalProvider),
    )


def _telemetry(spark, rows):
    return spark.createDataFrame(rows, TELEMETRY_COLUMNS)


SLICE_1 = [("machine-hot", T0, 95.0), ("machine-hot", T_END, 80.0), ("machine-late", T0, 95.0)]
SLICE_2 = [("machine-late", T_END, 80.0)]


def _conditions(spark, *, with_temperature_low=False, temperature_high_enabled=True):
    from kindling_ext_temporal import conditions_schema

    valid_from = datetime(2026, 7, 14, 11, 0, 0)
    rows = [
        (
            "condition.temperature_high",
            ["telemetry.observed"],
            "machine",
            {
                "enter_when": "cast(payload['temperature'] as double) > 90",
                "exit_when": "cast(payload['temperature'] as double) <= 90",
            },
            temperature_high_enabled,
            valid_from,
            None,
        ),
        (
            "condition.thermal_excursion",
            ["episode.temperature_high_active.closed"],
            "machine",
            {"enter_when": "payload['status'] = 'closed'", "exit_when": "false"},
            True,
            valid_from,
            None,
        ),
    ]
    if with_temperature_low:
        rows.append(
            (
                "condition.temperature_low",
                ["telemetry.observed"],
                "machine",
                {
                    "enter_when": "cast(payload['temperature'] as double) < 85",
                    "exit_when": "cast(payload['temperature'] as double) >= 85",
                },
                True,
                valid_from,
                None,
            )
        )
    return spark.createDataFrame(rows, conditions_schema())


class _Watermarks:
    """An in-memory WatermarkService: the cursors a handoff reads and writes."""

    def __init__(self):
        self.cursors = {}

    def get_cursor(self, source_entity_id, reader_id):
        return self.cursors.get((source_entity_id, reader_id))

    def save_cursor(self, source_entity_id, reader_id, cursor, last_execution_id):
        self.cursors[(source_entity_id, reader_id)] = cursor


class _Graph:
    """Registered temporal declarations plus the services they resolve."""

    def __init__(
        self,
        spark,
        stream_root,
        monkeypatch,
        config=None,
        with_probe=False,
        late_event_grace_seconds=None,
    ):
        from kindling.data_entities import DataEntityManager, DataEntityRegistry
        from kindling.data_pipes import DataPipesManager, DataPipesRegistry
        from kindling.entity_provider_current_view import CurrentViewEntityProvider
        from kindling.entity_provider_registry import EntityProviderRegistry
        from kindling.spark_config import ConfigService
        from kindling.watermarking import WatermarkService
        from kindling_ext_temporal import (
            DataEpisodes,
            DataEvents,
            SimpleTemporalEntityResolver,
            TemporalConditionRegistry,
            TemporalConditionRegistryManager,
            TemporalEntityResolver,
            TemporalEpisodeRegistry,
            TemporalEpisodeRegistryManager,
            TemporalEventRegistry,
            TemporalEventRegistryManager,
            declare_temporal_chain,
        )

        DataEvents.reset()
        DataEpisodes.reset()
        self.spark = spark
        self.resolver = SimpleTemporalEntityResolver()
        self.entity_registry = DataEntityManager()
        self.pipe_registry = DataPipesManager(_logger_provider())
        self.provider = _delta_provider(spark, stream_root, monkeypatch)
        self.current_view = CurrentViewEntityProvider(_logger_provider())
        provider_registry = MagicMock(spec=EntityProviderRegistry)
        provider_registry.get_provider_for_entity.side_effect = lambda entity: (
            self.current_view if (entity.tags or {}).get("scd.companion_of") else self.provider
        )
        config_service = MagicMock(spec=ConfigService)
        config_values = dict(config or {})
        config_service.get.side_effect = lambda key, default=None: config_values.get(key, default)
        self.watermarks = _Watermarks()
        monkeypatch.setattr("kindling.spark_session.get_or_create_spark_session", lambda: spark)
        self.services = {
            TemporalEntityResolver: self.resolver,
            TemporalEventRegistry: TemporalEventRegistryManager(_logger_provider()),
            TemporalEpisodeRegistry: TemporalEpisodeRegistryManager(_logger_provider()),
            TemporalConditionRegistry: TemporalConditionRegistryManager(_logger_provider()),
            DataEntityRegistry: self.entity_registry,
            DataPipesRegistry: self.pipe_registry,
            EntityProviderRegistry: provider_registry,
            ConfigService: config_service,
            WatermarkService: self.watermarks,
        }

        with self.di():

            @DataEvents.base_event(
                eventid="telemetry.base",
                input_entity_id="bronze.telemetry",
                subject_type="machine",
                subject_keys=["machine_id"],
                time_column="reading_ts",
                event_type="telemetry.observed",
                payload_columns=["temperature"],
                source_system="stream-test",
                use_watermark=True,
            )
            def normalize(df):
                return df

            if with_probe:
                # A second driving source for the same event type, with a
                # same-named column of a different type (temperature is a
                # string here), so the packed stream has to keep them apart.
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
            DataEpisodes.episode(
                episodeid="episode.temperature_high_active",
                start_event="condition.temperature_high.entered",
                end_event="condition.temperature_high.exited",
                subject_type="machine",
                expires_after_seconds=300,
                late_event_grace_seconds=late_event_grace_seconds,
            )
            chain_ids = declare_temporal_chain()
            self.chain_events_pipe = self.pipe_registry.get_pipe_definition(chain_ids[0])
            self.chain_episodes_pipe = self.pipe_registry.get_pipe_definition(chain_ids[1])

    def di(self):
        def _get(dep):
            try:
                return self.services[dep]
            except KeyError as exc:
                raise AssertionError(f"Unexpected service request: {dep}") from exc

        return patch("kindling.injection.GlobalInjector.get", side_effect=_get)

    def entity(self, entity_id):
        return self.entity_registry.get_entity_definition(entity_id)

    def ingest(self, conditions_df):
        from kindling_ext_temporal import ingest_conditions

        with self.di():
            ingest_conditions(
                conditions_df,
                resolver=self.resolver,
                provider_factory=lambda entity: self.provider,
                quarantine_entity_id=None,
            )

    def stream_batch_fn(self, checkpoint):
        from kindling_ext_temporal import collapse_temporal_stream

        with self.di():
            remaining = collapse_temporal_stream()
            pipe = self.pipe_registry.get_pipe_definition("temporal.stream.default")
            assert "temporal.chain.events.default" not in remaining
            return pipe.stream_sink_builder(
                pipe=pipe,
                output_entity=self.entity(pipe.output_entity_id),
                checkpoint_location=str(checkpoint),
                options={},
            )

    def table(self, entity_id, provider=None):
        return (provider or self.provider).read_entity(self.entity(entity_id))


def _events_key_rows(events_df):
    return {
        (row.event_id, row.event_type, row.generation, row.subject_id, row.event_ts)
        for row in events_df.collect()
    }


def _episode_key_rows(episodes_df):
    return {
        (
            row.episode_id,
            row.episode_type,
            row.subject_id,
            row.status,
            row.close_reason,
            row.end_event_synthetic,
            row.start_time,
            row.end_time,
            row.duration_ms,
        )
        for row in episodes_df.collect()
    }


def _run_batch_chain(graph, provider, telemetry, **other_sources):
    """One batch chain run over ``telemetry`` (and any other driving inputs,
    keyed as the chain pipe names them), persisted through ``provider``."""
    episodes_entity = graph.entity("silver.episodes")
    prior = (
        provider.read_entity(episodes_entity)
        if provider.check_entity_exists(episodes_entity)
        else None
    )
    conditions = graph.table("silver.conditions").filter("__is_current = true")
    events = graph.chain_events_pipe.execute(
        bronze_telemetry=telemetry,
        silver_conditions_current=conditions,
        silver_episodes=prior,
        **other_sources,
    ).localCheckpoint(eager=True)
    episodes = graph.chain_episodes_pipe.execute(silver_events=events, silver_episodes=prior)
    provider.merge_to_entity(events, graph.entity("silver.events"))
    provider.merge_to_entity(episodes, episodes_entity)


def test_stream_matches_batch_chain_over_the_same_slices(spark, temp_dir, monkeypatch):
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_provider = _delta_provider(spark, temp_dir / "batch", monkeypatch)

    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    for batch_id, rows in enumerate([SLICE_1, SLICE_2]):
        batch_fn(_telemetry(spark, rows), batch_id)
        _run_batch_chain(graph, batch_provider, _telemetry(spark, rows))

    stream_events = graph.table("silver.events")
    stream_episodes = graph.table("silver.episodes")
    assert _events_key_rows(stream_events) == _events_key_rows(
        graph.table("silver.events", batch_provider)
    )
    assert _episode_key_rows(stream_episodes) == _episode_key_rows(
        graph.table("silver.episodes", batch_provider)
    )

    # Slice 1 expired machine-late; slice 2's late real end closed it and
    # appended the corrective event, and the higher-order condition fired.
    late = [row for row in stream_episodes.collect() if row.subject_id == "machine-late"]
    assert [(row.status, row.close_reason) for row in late] == [("closed", "end_event")]
    types = {row.event_type for row in stream_events.collect()}
    assert {
        "episode.temperature_high_active.expired",
        "episode.temperature_high_active.closed",
        "condition.thermal_excursion.entered",
    } <= types


PROBE_COLUMNS = ["machine_id", "probe_ts", "temperature"]
T_LATER = datetime(2026, 7, 14, 12, 20, 0)

# (telemetry rows, probe rows) per slice. machine-hot starts on telemetry and
# ends on the probe; machine-late expires in slice 1 and its late real end
# arrives from the probe in slice 2; slice 2 has no telemetry and slice 3 no
# probe rows, so each source is absent from one micro-batch.
TWO_SOURCE_SLICES = [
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


def _probe(spark, rows):
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    schema = StructType(
        [
            StructField("machine_id", StringType()),
            StructField("probe_ts", TimestampType()),
            StructField("temperature", StringType()),
        ]
    )
    return spark.createDataFrame(rows, schema)


def _telemetry_typed(spark, rows):
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("machine_id", StringType()),
            StructField("reading_ts", TimestampType()),
            StructField("temperature", DoubleType()),
        ]
    )
    return spark.createDataFrame(rows, schema)


def test_two_source_stream_matches_batch_chain_over_the_same_slices(spark, temp_dir, monkeypatch):
    """Two driving entities packed into one stream: the callback splits each
    micro-batch back into its sources and matches the batch chain run over
    the same slices, including slices where one source has no rows."""
    from kindling_ext_temporal.streaming import pack_sources

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, with_probe=True)
    graph.ingest(_conditions(spark))
    batch_provider = _delta_provider(spark, temp_dir / "batch", monkeypatch)

    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    driving = list(batch_fn.plan.driving_entity_ids)
    assert sorted(driving) == ["bronze.probe", "bronze.telemetry"]

    for batch_id, (telemetry_rows, probe_rows) in enumerate(TWO_SOURCE_SLICES):
        telemetry = _telemetry_typed(spark, telemetry_rows)
        probe = _probe(spark, probe_rows)
        packed = pack_sources(driving, {"bronze.telemetry": telemetry, "bronze.probe": probe})
        batch_fn(packed, batch_id)
        # The batch chain's convention for a source with no rows in a run.
        _run_batch_chain(
            graph,
            batch_provider,
            telemetry if telemetry_rows else None,
            bronze_probe=probe if probe_rows else None,
        )

    stream_events = graph.table("silver.events")
    stream_episodes = graph.table("silver.episodes")
    assert _events_key_rows(stream_events) == _events_key_rows(
        graph.table("silver.events", batch_provider)
    )
    assert _episode_key_rows(stream_episodes) == _episode_key_rows(
        graph.table("silver.episodes", batch_provider)
    )

    # Both sources reached the chain, and episodes paired across them.
    assert {row.source_system for row in stream_events.collect()} >= {
        "stream-test",
        "handheld-probe",
    }
    by_subject = {}
    for row in stream_episodes.collect():
        by_subject.setdefault(row.subject_id, []).append((row.status, row.close_reason))
    assert sorted(by_subject["machine-hot"]) == [("closed", "end_event"), ("open", None)]
    assert by_subject["machine-late"] == [("closed", "end_event")]
    assert by_subject["machine-probe"] == [("closed", "end_event")]
    assert "machine-other" not in by_subject
    assert any(
        row.event_type == "episode.temperature_high_active.expired"
        and row.subject_id == "machine-late"
        for row in stream_events.collect()
    )


def test_two_source_stream_runs_end_to_end_through_the_streaming_starter(
    spark, temp_dir, monkeypatch
):
    """Two Delta sources packed by the stream pipe's execute into one
    streaming query; one availableNow run over a commit to each. Only the
    final episodes are asserted: how Spark slices the two sources into
    micro-batches is not fixed, and these outcomes don't depend on it."""
    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.pipe_streaming import SimplePipeStreamStarter
    from kindling_ext_temporal import collapse_temporal_stream

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, with_probe=True)
    graph.ingest(_conditions(spark))
    for entity_id, keys in (
        ("bronze.telemetry", ["machine_id", "reading_ts"]),
        ("bronze.probe", ["machine_id", "probe_ts"]),
    ):
        graph.entity_registry.register_entity(
            entity_id,
            name=entity_id.split(".")[1],
            merge_columns=keys,
            tags={"provider_type": "delta"},
            schema=None,
            partition_columns=[],
        )
    telemetry_rows = [row for rows, _ in TWO_SOURCE_SLICES[:2] for row in rows]
    probe_rows = [row for _, rows in TWO_SOURCE_SLICES[:2] for row in rows]
    for entity_id, frame in (
        ("bronze.telemetry", _telemetry_typed(spark, telemetry_rows)),
        ("bronze.probe", _probe(spark, probe_rows)),
    ):
        path = graph.provider.prepare_batch_read(graph.entity(entity_id)).table_path
        frame.write.format("delta").mode("append").save(path)

    cs = MagicMock()
    cs.get.side_effect = lambda key, default=None: (
        str(temp_dir / "checkpoints") if key == "kindling.storage.checkpoint_root" else default
    )
    with graph.di():
        collapse_temporal_stream()
        starter = SimplePipeStreamStarter(
            cs,
            graph.pipe_registry,
            graph.services[EntityProviderRegistry],
            graph.entity_registry,
            MagicMock(),
            _logger_provider(),
        )
        query = starter.start_pipe_stream(
            "temporal.stream.default", options={"trigger": {"availableNow": True}}
        )
        query.awaitTermination()

    episodes = {
        row.subject_id: (row.status, row.close_reason)
        for row in graph.table("silver.episodes").collect()
    }
    assert episodes == {
        "machine-hot": ("closed", "end_event"),
        "machine-late": ("closed", "end_event"),
        "machine-probe": ("closed", "end_event"),
    }


def _snapshot(graph):
    return (
        _events_key_rows(graph.table("silver.events")),
        _episode_key_rows(graph.table("silver.episodes")),
    )


def test_replayed_micro_batch_leaves_tables_unchanged(spark, temp_dir, monkeypatch):
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")

    batch_fn(_telemetry(spark, SLICE_1), 0)
    batch_fn(_telemetry(spark, SLICE_2), 1)
    clean = _snapshot(graph)

    # Spark re-runs a batch with the same id and the same slice.
    batch_fn(_telemetry(spark, SLICE_2), 1)
    assert _snapshot(graph) == clean


def test_failure_between_the_two_merges_then_retry_matches_a_clean_run(
    spark, temp_dir, monkeypatch
):
    from kindling_ext_temporal.streaming import TemporalStreamBatch

    clean_graph = _Graph(spark, temp_dir / "clean", monkeypatch)
    clean_graph.ingest(_conditions(spark))
    clean_fn = clean_graph.stream_batch_fn(temp_dir / "chk_clean")
    clean_fn(_telemetry(spark, SLICE_1), 0)
    clean_fn(_telemetry(spark, SLICE_2), 1)
    clean = _snapshot(clean_graph)

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_telemetry(spark, SLICE_1), 0)

    def _boom(df):
        raise RuntimeError("injected failure after the events merge")

    failing = TemporalStreamBatch(dataclasses.replace(batch_fn.plan, episodes_merge=_boom))
    with pytest.raises(RuntimeError, match="injected failure"):
        failing(_telemetry(spark, SLICE_2), 1)

    batch_fn(_telemetry(spark, SLICE_2), 1)
    assert _snapshot(graph) == clean

    # And after the episodes merge (before Spark commits the batch).
    batch_fn(_telemetry(spark, SLICE_2), 1)
    assert _snapshot(graph) == clean


def test_rule_ingested_between_batches_applies_next_batch_and_retries_keep_their_pin(
    spark, temp_dir, monkeypatch
):
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")

    batch_fn(_telemetry(spark, SLICE_1), 0)
    assert "condition.temperature_low.entered" not in {
        row.event_type for row in graph.table("silver.events").collect()
    }

    graph.ingest(_conditions(spark, with_temperature_low=True))

    # A retry of batch 0 keeps the rule version its first attempt pinned.
    batch_fn(_telemetry(spark, SLICE_1), 0)
    assert "condition.temperature_low.entered" not in {
        row.event_type for row in graph.table("silver.events").collect()
    }

    # The next new batch reads the new rule without a restart.
    batch_fn(_telemetry(spark, SLICE_2), 1)
    low = [
        row
        for row in graph.table("silver.events").collect()
        if row.event_type == "condition.temperature_low.entered"
    ]
    assert [row.subject_id for row in low] == ["machine-late"]


def test_callback_runs_after_cloudpickle_with_no_di_container(spark, temp_dir, monkeypatch):
    from pyspark import cloudpickle

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")

    with batch_fn.pickled_by_value():
        payload = cloudpickle.dumps(batch_fn)
    restored = cloudpickle.loads(payload)

    def _no_di(dep):
        raise AssertionError(f"the foreachBatch callback requested {dep} from DI")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_no_di):
        restored(_telemetry(spark, SLICE_1), 0)

    assert {row.subject_id for row in graph.table("silver.episodes").collect()} == {
        "machine-hot",
        "machine-late",
    }


def test_fixed_evaluation_time_is_rejected_at_query_start(spark, temp_dir, monkeypatch):
    graph = _Graph(
        spark,
        temp_dir / "stream",
        monkeypatch,
        config={"kindling.temporal.evaluation_time": "2026-07-14T12:30:00"},
    )
    with pytest.raises(ValueError, match="kindling.temporal.evaluation_time"):
        graph.stream_batch_fn(temp_dir / "chk")


def test_non_delta_temporal_entity_is_rejected_at_query_start(spark, temp_dir, monkeypatch):
    from kindling.entity_provider import BaseEntityProvider

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.provider = MagicMock(spec=BaseEntityProvider)
    with pytest.raises(TypeError, match="Delta temporal entities only"):
        graph.stream_batch_fn(temp_dir / "chk")


def test_stream_pipe_runs_end_to_end_through_the_streaming_starter(spark, temp_dir, monkeypatch):
    """Two availableNow runs over a Delta source, one commit each, through
    SimplePipeStreamStarter's stream_sink_builder branch.

    Over Spark Connect the callback runs in a separate Python worker that
    imports the extension, as an installed wheel would on a cluster;
    ``poe test-spark4`` puts the extension on that worker's PYTHONPATH."""
    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.pipe_streaming import SimplePipeStreamStarter
    from kindling_ext_temporal import collapse_temporal_stream

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    graph.entity_registry.register_entity(
        "bronze.telemetry",
        name="telemetry",
        merge_columns=["machine_id", "reading_ts"],
        tags={"provider_type": "delta"},
        schema=None,
        partition_columns=[],
    )
    source_path = graph.provider.prepare_batch_read(graph.entity("bronze.telemetry")).table_path

    cs = MagicMock()
    cs.get.side_effect = lambda key, default=None: (
        str(temp_dir / "checkpoints") if key == "kindling.storage.checkpoint_root" else default
    )
    with graph.di():
        collapse_temporal_stream()
        starter = SimplePipeStreamStarter(
            cs,
            graph.pipe_registry,
            graph.services[EntityProviderRegistry],
            graph.entity_registry,
            MagicMock(),
            _logger_provider(),
        )
        for rows in (SLICE_1, SLICE_2):
            _telemetry(spark, rows).write.format("delta").mode("append").save(source_path)
            query = starter.start_pipe_stream(
                "temporal.stream.default", options={"trigger": {"availableNow": True}}
            )
            query.awaitTermination()

    episodes = {
        row.subject_id: (row.status, row.close_reason)
        for row in graph.table("silver.episodes").collect()
    }
    assert episodes == {
        "machine-hot": ("closed", "end_event"),
        "machine-late": ("closed", "end_event"),
    }
    assert any(
        row.event_type == "episode.temperature_high_active.expired"
        for row in graph.table("silver.events").collect()
    )
    manifest = spark.read.json(
        str(temp_dir / "checkpoints" / "temporal.stream.default" / "temporal_batches")
    )
    assert sorted(row.batch_id for row in manifest.collect()) == [0, 1]


def test_packing_round_trips_each_sources_schema_exactly(spark):
    from decimal import Decimal

    from kindling_ext_temporal.streaming import pack_sources, split_sources
    from pyspark.sql.types import (
        DecimalType,
        IntegerType,
        MapType,
        StringType,
        StructField,
        StructType,
    )

    schema_a = StructType(
        [
            StructField("machine_id", StringType()),
            StructField("reading", DecimalType(12, 4)),
            StructField(
                "location", StructType([StructField("site", StringType())])
            ),  # nested struct
        ]
    )
    schema_b = StructType(
        [
            StructField("machine_id", StringType()),
            StructField("reading", IntegerType()),  # same name, different type
            StructField("labels", MapType(StringType(), StringType())),
        ]
    )
    a = spark.createDataFrame([("m1", Decimal("1.2345"), ("north",))], schema_a)
    b = spark.createDataFrame([("m2", 7, {"k": "v"})], schema_b)
    c = spark.createDataFrame([], schema_a)

    packed = pack_sources(["src.a", "src.b", "src.c"], {"src.a": a, "src.b": b, "src.c": c})
    frames = split_sources(("src.a", "src.b", "src.c"), packed)

    assert set(frames) == {"src.a", "src.b"}, "a source with no rows is left out"
    assert frames["src.a"].schema == schema_a
    assert frames["src.b"].schema == schema_b
    assert frames["src.a"].collect() == a.collect()
    assert frames["src.b"].collect() == b.collect()


# --- Idle ticks (#397, Phase 2) ---------------------------------------------

TICKS_ON = {"kindling.temporal.streaming.tick.enabled": "true"}


def _ticked(spark, rows):
    """One packed micro-batch: the telemetry rows plus a tick row, as the
    stream pipe builds it when ticks are on. ``rows=[]`` is a tick-only
    trigger."""
    from kindling_ext_temporal.streaming import pack_sources

    return pack_sources(
        ["bronze.telemetry"],
        {"bronze.telemetry": _telemetry_typed(spark, rows)},
        tick=spark.range(1),
    )


def _clock(monkeypatch, naive_local):
    """Pin the driver's wall clock. Test timestamps are naive, which PySpark
    reads as local time, so the clock is the same local instant."""
    from datetime import timezone

    from kindling_ext_temporal import streaming

    instant = naive_local.astimezone(timezone.utc)
    monkeypatch.setattr(streaming, "_wall_clock_now", lambda: instant)


def _hot_episode(graph):
    [row] = [r for r in graph.table("silver.episodes").collect() if r.subject_id == "machine-hot"]
    return row


def _event_types(graph):
    return [row.event_type for row in graph.table("silver.events").collect()]


def _table_version(spark, graph, entity_id):
    reader = graph.provider.prepare_batch_read(graph.entity(entity_id))
    return reader.current_version(spark)


def test_tick_only_trigger_expires_an_open_episode_once_its_horizon_passes(
    spark, temp_dir, monkeypatch
):
    from datetime import timedelta

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=TICKS_ON)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    assert batch_fn.plan.tick_enabled

    # A data trigger ignores its tick row: no evaluation time, so the open
    # episode is not expired against the wall clock.
    _clock(monkeypatch, T0 + timedelta(days=30))
    batch_fn(_ticked(spark, [("machine-hot", T0, 95.0)]), 0)
    opened = _hot_episode(graph)
    assert opened.status == "open"

    # Before the expiry horizon (start + 300 s) a tick-only trigger writes
    # nothing: no event, no episode rewrite, no new table version.
    versions = (
        _table_version(spark, graph, "silver.events"),
        _table_version(spark, graph, "silver.episodes"),
    )
    _clock(monkeypatch, T0 + timedelta(seconds=60))
    batch_fn(_ticked(spark, []), 1)
    assert _hot_episode(graph).updated_at == opened.updated_at
    assert (
        _table_version(spark, graph, "silver.events"),
        _table_version(spark, graph, "silver.episodes"),
    ) == versions

    # A retry of that tick after the clock moved past the horizon keeps the
    # instant its first attempt pinned.
    _clock(monkeypatch, T0 + timedelta(seconds=400))
    batch_fn(_ticked(spark, []), 1)
    assert _hot_episode(graph).status == "open"

    # The next tick evaluates at the new instant and expires the episode.
    batch_fn(_ticked(spark, []), 2)
    expired = _hot_episode(graph)
    assert (expired.status, expired.end_event_synthetic) == ("expired", True)
    assert "episode.temperature_high_active.expired" in _event_types(graph)


def test_tick_lateness_holds_back_the_evaluation_instant(spark, temp_dir, monkeypatch):
    from datetime import timedelta

    config = {**TICKS_ON, "kindling.temporal.streaming.tick.lateness_seconds": "200"}
    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=config)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_ticked(spark, [("machine-hot", T0, 95.0)]), 0)

    # 400 s after the start, minus 200 s of lateness, is inside the window.
    _clock(monkeypatch, T0 + timedelta(seconds=400))
    batch_fn(_ticked(spark, []), 1)
    assert _hot_episode(graph).status == "open"

    _clock(monkeypatch, T0 + timedelta(seconds=501))
    batch_fn(_ticked(spark, []), 2)
    assert _hot_episode(graph).status == "expired"


def test_tick_expiry_survives_an_earlier_horizon_and_yields_to_a_late_real_end(
    spark, temp_dir, monkeypatch
):
    from datetime import timedelta

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=TICKS_ON)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_ticked(spark, [("machine-hot", T0, 95.0)]), 0)
    _clock(monkeypatch, T0 + timedelta(seconds=400))
    batch_fn(_ticked(spark, []), 1)
    expired = _hot_episode(graph)
    assert expired.status == "expired"

    # An unrelated subject's late event: this data trigger's horizon (its
    # max event_ts) is earlier than the tick instant. The episode stays
    # expired (#399).
    batch_fn(_ticked(spark, [("machine-other", T0 + timedelta(seconds=30), 70.0)]), 2)
    assert _hot_episode(graph).status == "expired"

    # The episode's late real end still closes it, under the same id, and
    # appends the corrective determination event.
    batch_fn(_ticked(spark, [("machine-hot", T_END, 80.0)]), 3)
    closed = _hot_episode(graph)
    assert (closed.episode_id, closed.status, closed.close_reason) == (
        expired.episode_id,
        "closed",
        "end_event",
    )
    types = _event_types(graph)
    assert "episode.temperature_high_active.expired" in types
    assert "episode.temperature_high_active.closed" in types


def test_ticks_expire_an_episode_with_no_new_data_through_the_streaming_starter(
    spark, temp_dir, monkeypatch
):
    """A processing-time query with ticks on: the first trigger carries the
    data, a later tick-only trigger expires the episode at the real wall
    clock (months after the test's event times)."""
    import time

    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.pipe_streaming import SimplePipeStreamStarter
    from kindling_ext_temporal import collapse_temporal_stream

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=TICKS_ON)
    graph.ingest(_conditions(spark))
    graph.entity_registry.register_entity(
        "bronze.telemetry",
        name="telemetry",
        merge_columns=["machine_id", "reading_ts"],
        tags={"provider_type": "delta"},
        schema=None,
        partition_columns=[],
    )
    source_path = graph.provider.prepare_batch_read(graph.entity("bronze.telemetry")).table_path
    _telemetry_typed(spark, [("machine-hot", T0, 95.0)]).write.format("delta").save(source_path)

    cs = MagicMock()
    cs.get.side_effect = lambda key, default=None: (
        str(temp_dir / "checkpoints") if key == "kindling.storage.checkpoint_root" else default
    )
    with graph.di():
        collapse_temporal_stream()
        starter = SimplePipeStreamStarter(
            cs,
            graph.pipe_registry,
            graph.services[EntityProviderRegistry],
            graph.entity_registry,
            MagicMock(),
            _logger_provider(),
        )
        query = starter.start_pipe_stream(
            "temporal.stream.default", options={"trigger": {"processingTime": "1 second"}}
        )
    try:
        deadline = time.monotonic() + 180
        status = None
        while time.monotonic() < deadline:
            assert query.exception() is None, query.exception()
            episodes_entity = graph.entity("silver.episodes")
            if graph.provider.check_entity_exists(episodes_entity):
                rows = graph.table("silver.episodes").collect()
                status = rows[0].status if rows else None
                if status == "expired":
                    break
            time.sleep(1)
    finally:
        query.stop()

    assert status == "expired"
    assert "episode.temperature_high_active.expired" in _event_types(graph)


# --------------------------------------------------------------------------
# Batch <-> stream cursor handoff (Phase 2)
# --------------------------------------------------------------------------

HANDOFF_MACHINES = ["machine-a", "machine-b", "machine-c"]


def _pairs(machines):
    """Each machine's start and end, written to one file per machine, so a
    slice boundary between files never separates an episode's start from
    its end and the tables do not depend on where the stream stopped."""
    return [row for machine in machines for row in ((machine, T0, 95.0), (machine, T_END, 80.0))]


def _register_source(graph):
    graph.entity_registry.register_entity(
        "bronze.telemetry",
        name="telemetry",
        merge_columns=["machine_id", "reading_ts"],
        tags={"provider_type": "delta"},
        schema=None,
        partition_columns=[],
    )
    return graph.provider.prepare_batch_read(graph.entity("bronze.telemetry")).table_path


def _commit(spark, path, rows, rows_per_file=None):
    """One Delta commit; with ``rows_per_file``, split into that many rows per file."""
    from delta.tables import DeltaTable

    writer = (
        _telemetry(spark, rows)
        .coalesce(1)
        .sortWithinPartitions("machine_id", "reading_ts")
        .write.format("delta")
        # As Kindling's own writes do: batch reads after a cursor use the
        # change data feed.
        .option("delta.enableChangeDataFeed", "true")
        .mode("append")
    )
    if rows_per_file:
        writer = writer.option("maxRecordsPerFile", rows_per_file)
    writer.save(path)
    files = DeltaTable.forPath(spark, path).history(1).first().operationMetrics["numFiles"]
    assert int(files) == (len(rows) // rows_per_file if rows_per_file else 1)


def _starter(graph, checkpoint_root):
    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.pipe_streaming import SimplePipeStreamStarter
    from kindling_ext_temporal import collapse_temporal_stream

    cs = MagicMock()
    cs.get.side_effect = lambda key, default=None: (
        str(checkpoint_root) if key == "kindling.storage.checkpoint_root" else default
    )
    with graph.di():
        collapse_temporal_stream()
        return SimplePipeStreamStarter(
            cs,
            graph.pipe_registry,
            graph.services[EntityProviderRegistry],
            graph.entity_registry,
            MagicMock(),
            _logger_provider(),
        )


def _drain(graph, starter):
    """One availableNow run."""
    with graph.di():
        query = starter.start_pipe_stream(
            "temporal.stream.default", options={"trigger": {"availableNow": True}}
        )
        query.awaitTermination()


def _spy_stream_read_options(graph, monkeypatch):
    """Record the options each driving stream is opened with. (Query
    progress row counts can't show what was read: the trigger body runs
    several actions over a micro-batch, and each counts its scan.)"""
    seen = []
    original = graph.provider.read_entity_as_stream

    def read(entity, format=None, options=None):
        seen.append((entity.entityid, dict(options or {})))
        return original(entity, format, options)

    monkeypatch.setattr(graph.provider, "read_entity_as_stream", read)
    return seen


def _one_micro_batch(graph, starter, monkeypatch):
    """Run exactly one micro-batch of one file, then stop.

    The first processing-time trigger fires at once and the next one an hour
    later, so stopping after the first progress report is deterministic.
    """
    import time

    original = graph.provider.read_entity_as_stream

    def one_file(entity, format=None, options=None):
        return original(entity, format, {**(options or {}), "maxFilesPerTrigger": "1"})

    monkeypatch.setattr(graph.provider, "read_entity_as_stream", one_file)
    with graph.di():
        query = starter.start_pipe_stream(
            "temporal.stream.default", options={"trigger": {"processingTime": "1 hour"}}
        )
        deadline = time.monotonic() + 180
        while not query.recentProgress:
            assert query.exception() is None, query.exception()
            assert time.monotonic() < deadline, "the first micro-batch did not finish"
            time.sleep(0.5)
        query.stop()
    monkeypatch.setattr(graph.provider, "read_entity_as_stream", original)


def _run_batch_chain_from_cursors(graph, *, episodes=True):
    """The batch chain as the executor runs it: each pipe reads from its
    watermark cursor through the provider and saves the cursor after the
    merge."""
    provider, watermarks = graph.provider, graph.watermarks
    events_reader = graph.chain_events_pipe.pipeid
    episodes_reader = graph.chain_episodes_pipe.pipeid
    episodes_entity = graph.entity("silver.episodes")
    events_entity = graph.entity("silver.events")

    def prior():
        if provider.check_entity_exists(episodes_entity):
            return provider.read_entity(episodes_entity)
        return None

    telemetry, cursor = provider.read_entity_changes(
        graph.entity("bronze.telemetry"), watermarks.get_cursor("bronze.telemetry", events_reader)
    )
    if telemetry is not None:
        conditions = graph.table("silver.conditions").filter("__is_current = true")
        events = graph.chain_events_pipe.execute(
            bronze_telemetry=telemetry,
            silver_conditions_current=conditions,
            silver_episodes=prior(),
        )
        provider.merge_to_entity(events, events_entity)
        watermarks.save_cursor("bronze.telemetry", events_reader, cursor, "batch")
    if not episodes:
        return
    changed, cursor = provider.read_entity_changes(
        events_entity, watermarks.get_cursor("silver.events", episodes_reader)
    )
    if changed is not None:
        folded = graph.chain_episodes_pipe.execute(silver_events=changed, silver_episodes=prior())
        provider.merge_to_entity(folded, episodes_entity)
        watermarks.save_cursor("silver.events", episodes_reader, cursor, "batch")


def _tables(graph):
    return (
        _events_key_rows(graph.table("silver.events")),
        _episode_key_rows(graph.table("silver.episodes")),
    )


def _reference(spark, temp_dir, monkeypatch, commits):
    """The tables an uninterrupted stream ends with over the same commits."""
    graph = _Graph(spark, temp_dir / "reference", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    starter = _starter(graph, temp_dir / "reference-checkpoints")
    for rows, rows_per_file in commits:
        _commit(spark, path, rows, rows_per_file)
        _drain(graph, starter)
    return _tables(graph)


def _handoff(graph, checkpoint_root):
    from kindling_ext_temporal import handoff_temporal_stream_to_batch

    with graph.di():
        return handoff_temporal_stream_to_batch(base_checkpoint_path=str(checkpoint_root))


def test_handoff_to_batch_from_partway_through_a_split_version(spark, temp_dir, monkeypatch):
    """The stream stops after one file of a three-file commit. The handoff
    writes the version before it, so the batch run re-reads the whole commit
    and ends with the uninterrupted stream's tables."""
    commits = [(SLICE_1, None), (_pairs(HANDOFF_MACHINES), 2)]
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    checkpoints = temp_dir / "checkpoints"
    starter = _starter(graph, checkpoints)

    _commit(spark, path, *commits[0])
    _drain(graph, starter)
    _commit(spark, path, *commits[1])
    _one_micro_batch(graph, starter, monkeypatch)

    written = _handoff(graph, checkpoints)
    assert written == {
        "temporal.chain.events.default": {"bronze.telemetry": "0"},
        "temporal.chain.episodes.default": {"silver.events": str(_version(spark, graph))},
    }
    processed = {row.subject_id for row in graph.table("silver.episodes").collect()}
    assert len(processed & set(HANDOFF_MACHINES)) == 1

    _run_batch_chain_from_cursors(graph)

    assert _tables(graph) == _reference(spark, temp_dir, monkeypatch, commits)


def test_handoff_to_batch_from_partway_through_the_initial_snapshot(spark, temp_dir, monkeypatch):
    """A stream still in its initial snapshot has fully consumed no version:
    no source cursor is written, and the batch run does a full initial load."""
    commits = [(_pairs(HANDOFF_MACHINES), 2)]
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    checkpoints = temp_dir / "checkpoints"
    starter = _starter(graph, checkpoints)

    _commit(spark, path, *commits[0])
    _one_micro_batch(graph, starter, monkeypatch)
    processed = {row.subject_id for row in graph.table("silver.episodes").collect()}
    assert len(processed) == 1

    written = _handoff(graph, checkpoints)
    assert written == {
        "temporal.chain.episodes.default": {"silver.events": str(_version(spark, graph))},
    }

    _run_batch_chain_from_cursors(graph)

    assert _tables(graph) == _reference(spark, temp_dir, monkeypatch, commits)


def test_fresh_stream_starts_after_the_batch_cursor(spark, temp_dir, monkeypatch):
    """Batch -> stream: a stream with a new checkpoint reads only the versions
    after the batch chain's cursor."""
    commits = [(SLICE_1, None), (_pairs(HANDOFF_MACHINES), 2)]
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)

    _commit(spark, path, *commits[0])
    _run_batch_chain_from_cursors(graph)
    _commit(spark, path, *commits[1])

    seen = _spy_stream_read_options(graph, monkeypatch)
    _drain(graph, _starter(graph, temp_dir / "checkpoints"))
    assert seen == [("bronze.telemetry", {"startingVersion": "1"})]
    assert _tables(graph) == _reference(spark, temp_dir, monkeypatch, commits)


def test_fresh_stream_rereads_only_the_cursors_version_when_nothing_is_newer(
    spark, temp_dir, monkeypatch
):
    """Delta cannot start a stream at a version that does not exist yet, so
    a cursor at the latest version re-reads that one version, which leaves
    the tables unchanged."""
    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    _commit(spark, path, SLICE_1)
    _commit(spark, path, _pairs(HANDOFF_MACHINES), 2)
    _run_batch_chain_from_cursors(graph)
    before = _tables(graph)

    seen = _spy_stream_read_options(graph, monkeypatch)
    _drain(graph, _starter(graph, temp_dir / "checkpoints"))
    assert seen == [("bronze.telemetry", {"startingVersion": "1"})]
    assert _tables(graph) == before


def test_fresh_stream_refuses_to_start_while_batch_episodes_lag(spark, temp_dir, monkeypatch):
    from kindling_ext_temporal import TemporalHandoffError

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    _commit(spark, path, SLICE_1)
    _run_batch_chain_from_cursors(graph, episodes=False)

    starter = _starter(graph, temp_dir / "checkpoints")
    with pytest.raises(TemporalHandoffError, match="Run the batch chain to completion"):
        _drain(graph, starter)

    _run_batch_chain_from_cursors(graph)
    _drain(graph, starter)


def test_handoff_refuses_an_uncommitted_micro_batch(spark, temp_dir, monkeypatch):
    from kindling_ext_temporal import TemporalHandoffError

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    path = _register_source(graph)
    checkpoints = temp_dir / "checkpoints"
    assert _handoff(graph, checkpoints) == {}

    _commit(spark, path, SLICE_1)
    _drain(graph, _starter(graph, checkpoints))
    # As if the query stopped between the sink's merges and the commit.
    commits = checkpoints / "temporal.stream.default" / "commits"
    last = max(int(name.name) for name in commits.iterdir() if name.name.isdigit())
    (commits / str(last)).unlink()

    with pytest.raises(TemporalHandoffError, match=f"micro-batch {last} started"):
        _handoff(graph, checkpoints)
    assert graph.watermarks.cursors == {}


def _version(spark, graph):
    from delta.tables import DeltaTable

    path = graph.provider.prepare_batch_read(graph.entity("silver.events")).table_path
    return DeltaTable.forPath(spark, path).history(1).first().version


# --- Replay across a changed rule or clock (#397, Phase 2) -------------------
#
# The chain skips the batch-closed reconstruction because it computes
# determination events against pre-revision priors and writes events first.
# These retries cover the cases that argument depends on: a retry after a
# failure between the two merges (pre-revision priors), and one after the
# episodes merge landed (priors already hold the batch's revisions, so a late
# real end's episode is terminal and its determination event must not be
# needed again).


def _fail_episodes_merge(batch_fn):
    from kindling_ext_temporal.streaming import TemporalStreamBatch

    def _boom(df):
        raise RuntimeError("injected failure after the events merge")

    return TemporalStreamBatch(dataclasses.replace(batch_fn.plan, episodes_merge=_boom))


def test_retries_after_a_rule_is_disabled_reproduce_the_pinned_result(spark, temp_dir, monkeypatch):
    clean_graph = _Graph(spark, temp_dir / "clean", monkeypatch)
    clean_graph.ingest(_conditions(spark))
    clean_fn = clean_graph.stream_batch_fn(temp_dir / "chk_clean")
    clean_fn(_telemetry(spark, SLICE_1), 0)
    clean_fn(_telemetry(spark, SLICE_2), 1)
    clean = _snapshot(clean_graph)
    # Batch 1 carries machine-late's late real end, closing an episode that
    # batch 0 opened: the corrective determination event is in the clean run.
    assert "episode.temperature_high_active.closed" in {
        row.event_type
        for row in clean_graph.table("silver.events").collect()
        if row.subject_id == "machine-late"
    }

    graph = _Graph(spark, temp_dir / "stream", monkeypatch)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_telemetry(spark, SLICE_1), 0)
    with pytest.raises(RuntimeError, match="injected failure"):
        _fail_episodes_merge(batch_fn)(_telemetry(spark, SLICE_2), 1)

    # The rule that drives every boundary is disabled before the retry.
    graph.ingest(_conditions(spark, temperature_high_enabled=False))

    batch_fn(_telemetry(spark, SLICE_2), 1)
    assert _snapshot(graph) == clean

    # Retried again after the episodes merge landed.
    batch_fn(_telemetry(spark, SLICE_2), 1)
    assert _snapshot(graph) == clean

    # The disable is real: the next new batch emits no boundary for it.
    batch_fn(_telemetry(spark, [("machine-new", T0, 95.0)]), 2)
    assert not [
        row
        for row in graph.table("silver.events").collect()
        if row.subject_id == "machine-new" and row.event_type.startswith("condition.")
    ]


def test_tick_retries_after_the_clock_passes_another_expiry_reproduce_the_pinned_result(
    spark, temp_dir, monkeypatch
):
    from datetime import timedelta

    opening = [("machine-hot", T0, 95.0), ("machine-late", T0 + timedelta(seconds=200), 95.0)]
    first_instant = T0 + timedelta(seconds=400)  # past machine-hot's horizon only
    later_instant = T0 + timedelta(seconds=600)  # past machine-late's too

    def _statuses(graph):
        return {row.subject_id: row.status for row in graph.table("silver.episodes").collect()}

    clean_graph = _Graph(spark, temp_dir / "clean", monkeypatch, config=TICKS_ON)
    clean_graph.ingest(_conditions(spark))
    clean_fn = clean_graph.stream_batch_fn(temp_dir / "chk_clean")
    clean_fn(_ticked(spark, opening), 0)
    _clock(monkeypatch, first_instant)
    clean_fn(_ticked(spark, []), 1)
    clean = _snapshot(clean_graph)
    assert _statuses(clean_graph) == {"machine-hot": "expired", "machine-late": "open"}

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=TICKS_ON)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_ticked(spark, opening), 0)
    with pytest.raises(RuntimeError, match="injected failure"):
        _fail_episodes_merge(batch_fn)(_ticked(spark, []), 1)

    # The clock passes machine-late's expiry before the retries; they keep
    # the instant the first attempt pinned.
    _clock(monkeypatch, later_instant)
    batch_fn(_ticked(spark, []), 1)
    assert _snapshot(graph) == clean

    batch_fn(_ticked(spark, []), 1)
    assert _snapshot(graph) == clean

    # The next tick evaluates at the new instant.
    batch_fn(_ticked(spark, []), 2)
    assert _statuses(graph) == {"machine-hot": "expired", "machine-late": "expired"}


def test_retry_after_the_episodes_merge_does_not_need_the_late_ends_determination_again(
    spark, temp_dir, monkeypatch
):
    """With the reconstruction skipped, the retry's events pass emits nothing
    for an episode its first attempt closed with a late real end: the
    determination event was written first and stays exactly once."""
    from datetime import timedelta

    from kindling_ext_temporal.engine import EpisodeRunner

    reconstructions = []
    original = EpisodeRunner._reconstruct_start_boundaries

    def _spy(episodes_df, episode, batch_events_df=None, **kwargs):
        reconstructions.append(batch_events_df)
        return original(episodes_df, episode, batch_events_df=batch_events_df, **kwargs)

    monkeypatch.setattr(EpisodeRunner, "_reconstruct_start_boundaries", staticmethod(_spy))

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, config=TICKS_ON)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_ticked(spark, [("machine-hot", T0, 95.0)]), 0)
    _clock(monkeypatch, T0 + timedelta(seconds=400))
    batch_fn(_ticked(spark, []), 1)
    assert _hot_episode(graph).status == "expired"

    late_end = _ticked(spark, [("machine-hot", T_END, 80.0)])
    batch_fn(late_end, 2)
    closed = _snapshot(graph)
    assert _hot_episode(graph).status == "closed"

    for _ in range(2):
        batch_fn(late_end, 2)
        assert _snapshot(graph) == closed

    determinations = [
        row.event_type
        for row in graph.table("silver.events").collect()
        if row.subject_id == "machine-hot" and row.event_type.startswith("episode.")
    ]
    assert sorted(determinations) == [
        "episode.temperature_high_active.closed",
        "episode.temperature_high_active.expired",
    ]
    # The chain never asked for the batch-closed reconstruction.
    assert reconstructions and all(arg is None for arg in reconstructions)


# --- Late, earlier real end within the grace period (#206) -------------------

T_LATE_COOL = datetime(2026, 7, 14, 12, 2, 0)
REPAIR_SLICES = [
    [("machine-hot", T0, 95.0), ("machine-hot", T_END, 80.0)],
    # An earlier cooling reading arrives late: the episode ended at 12:02.
    [("machine-hot", T_LATE_COOL, 80.0)],
]


def _hot_events(graph, prefix):
    return sorted(
        (row.event_type, row.event_id, row.event_ts)
        for row in graph.table("silver.events").collect()
        if row.subject_id == "machine-hot" and row.event_type.startswith(prefix)
    )


def test_late_earlier_end_repairs_the_episode_in_stream_and_batch_chain_alike(
    spark, temp_dir, monkeypatch
):
    graph = _Graph(spark, temp_dir / "stream", monkeypatch, late_event_grace_seconds=3600)
    graph.ingest(_conditions(spark))
    batch_provider = _delta_provider(spark, temp_dir / "batch", monkeypatch)
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")

    batch_fn(_telemetry(spark, REPAIR_SLICES[0]), 0)
    _run_batch_chain(graph, batch_provider, _telemetry(spark, REPAIR_SLICES[0]))
    first = _hot_episode(graph)
    assert (first.status, first.end_time) == ("closed", T_END)
    [(_, closed_id, _)] = _hot_events(graph, "episode.")
    [(_, excursion_id, _)] = _hot_events(graph, "condition.thermal_excursion")

    batch_fn(_telemetry(spark, REPAIR_SLICES[1]), 1)
    _run_batch_chain(graph, batch_provider, _telemetry(spark, REPAIR_SLICES[1]))

    repaired = _hot_episode(graph)
    assert repaired.episode_id == first.episode_id
    assert (repaired.status, repaired.close_reason) == ("closed", "end_event")
    assert repaired.end_time == T_LATE_COOL
    assert repaired.duration_ms == 120000
    # The determination event and the higher-order boundary derived from it
    # are revised in place: same ids, the earlier end's timestamp.
    assert _hot_events(graph, "episode.") == [
        ("episode.temperature_high_active.closed", closed_id, T_LATE_COOL)
    ]
    assert _hot_events(graph, "condition.thermal_excursion") == [
        ("condition.thermal_excursion.entered", excursion_id, T_LATE_COOL)
    ]

    # The batch chain over the same slices ends with the same tables.
    assert _events_key_rows(graph.table("silver.events")) == _events_key_rows(
        graph.table("silver.events", batch_provider)
    )
    assert _episode_key_rows(graph.table("silver.episodes")) == _episode_key_rows(
        graph.table("silver.episodes", batch_provider)
    )

    # A replay changes nothing.
    clean = _snapshot(graph)
    batch_fn(_telemetry(spark, REPAIR_SLICES[1]), 1)
    assert _snapshot(graph) == clean


def test_failed_repair_retried_from_pre_revision_priors_matches_a_clean_run(
    spark, temp_dir, monkeypatch
):
    clean_graph = _Graph(spark, temp_dir / "clean", monkeypatch, late_event_grace_seconds=3600)
    clean_graph.ingest(_conditions(spark))
    clean_fn = clean_graph.stream_batch_fn(temp_dir / "chk_clean")
    for batch_id, rows in enumerate(REPAIR_SLICES):
        clean_fn(_telemetry(spark, rows), batch_id)
    clean = _snapshot(clean_graph)

    graph = _Graph(spark, temp_dir / "stream", monkeypatch, late_event_grace_seconds=3600)
    graph.ingest(_conditions(spark))
    batch_fn = graph.stream_batch_fn(temp_dir / "chk")
    batch_fn(_telemetry(spark, REPAIR_SLICES[0]), 0)
    with pytest.raises(RuntimeError, match="injected failure"):
        _fail_episodes_merge(batch_fn)(_telemetry(spark, REPAIR_SLICES[1]), 1)

    batch_fn(_telemetry(spark, REPAIR_SLICES[1]), 1)
    assert _snapshot(graph) == clean
