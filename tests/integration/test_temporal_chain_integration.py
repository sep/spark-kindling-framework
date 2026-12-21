"""Chained-lowering parity: the two composite pipes vs per-declaration pipes.

The chain must reproduce the per-pipe lowering's semantics exactly (same
events modulo ``ingested_at``, same episodes modulo audit timestamps) while
converging multi-generation graphs in one execution where the per-pipe
path needs one scheduled run per generation hop.
"""

from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import SparkSession

pytestmark = [pytest.mark.integration, pytest.mark.requires_spark]

EXTENSION_PACKAGE_ROOT = (
    Path(__file__).resolve().parents[2] / "packages" / "extensions" / "kindling_ext_temporal"
)


@pytest.fixture(autouse=True)
def _extension_package_on_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXTENSION_PACKAGE_ROOT))


@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder.appName("TemporalChainParity")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def _logger_provider():
    provider = MagicMock()
    provider.get_logger.return_value = MagicMock()
    return provider


def _service_get(services):
    def _get(dep):
        try:
            return services[dep]
        except KeyError as exc:
            raise AssertionError(f"Unexpected service request: {dep}") from exc

    return _get


T0 = datetime(2026, 7, 14, 12, 0, 0)
T_END = datetime(2026, 7, 14, 12, 10, 0)
EVAL_RUN1 = datetime(2026, 7, 14, 12, 30, 0)
EVAL_RUN2 = datetime(2026, 7, 14, 12, 45, 0)

TELEMETRY_COLUMNS = ["machine_id", "reading_ts", "temperature"]
TWIN_CHANGE_COLUMNS = ["machine_id", "changed_at", "property_name", "property_value"]


def _telemetry_run1(spark):
    return spark.createDataFrame(
        [
            ("machine-hot", T0, 95.0),
            ("machine-hot", T_END, 80.0),
            ("machine-late", T0, 95.0),
        ],
        TELEMETRY_COLUMNS,
    )


def _telemetry_run2(spark):
    return spark.createDataFrame([("machine-late", T_END, 80.0)], TELEMETRY_COLUMNS)


def _twin_change_run1(spark):
    return spark.createDataFrame(
        [
            ("machine-twin", datetime(2026, 7, 14, 12, 1, 0), "status", "online"),
            ("machine-firmware", datetime(2026, 7, 14, 12, 2, 0), "firmware", "2.0"),
        ],
        TWIN_CHANGE_COLUMNS,
    )


def _conditions_df(spark):
    from kindling_ext_temporal import conditions_schema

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
                ["episode.temperature_high_active.closed"],
                "machine",
                {
                    "enter_when": "payload['status'] = 'closed'",
                    "exit_when": "false",
                },
                True,
                valid_from,
                None,
            ),
        ],
        conditions_schema(),
    )


def _multi_source_conditions_df(spark):
    from kindling_ext_temporal import conditions_schema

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
                "condition.twin_status_change",
                ["twin.changed"],
                "machine",
                {
                    "enter_when": "payload['property_name'] = 'status'",
                    "exit_when": "false",
                },
                True,
                valid_from,
                None,
            ),
        ],
        conditions_schema(),
    )


@pytest.fixture()
def temporal_graph(temporal_graph_with_registries):
    """Register the declarations once and lower BOTH ways."""
    pipe_registry, chain_pipe_ids, _, _ = temporal_graph_with_registries
    return pipe_registry, chain_pipe_ids


@pytest.fixture()
def temporal_graph_with_registries(spark):
    """``temporal_graph`` plus the event and episode registries it filled."""
    from kindling.data_entities import DataEntityManager, DataEntityRegistry
    from kindling.data_pipes import DataPipesManager, DataPipesRegistry
    from kindling_ext_temporal import (
        DataEpisodes,
        DataEvents,
        SimpleTemporalEntityResolver,
        TemporalEntityResolver,
        TemporalEpisodeRegistry,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistry,
        TemporalEventRegistryManager,
        declare_temporal_chain,
    )

    DataEvents.reset()
    DataEpisodes.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _service_get(
        {
            TemporalEntityResolver: SimpleTemporalEntityResolver(),
            TemporalEventRegistry: event_registry,
            TemporalEpisodeRegistry: episode_registry,
            DataEntityRegistry: entity_registry,
            DataPipesRegistry: pipe_registry,
        }
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
            source_system="parity-test",
            use_watermark=True,
        )
        def normalize(df):
            return df

        DataEvents.condition_engine(engineid="default")
        DataEpisodes.episode(
            episodeid="episode.temperature_high_active",
            start_event="condition.temperature_high.entered",
            end_event="condition.temperature_high.exited",
            subject_type="machine",
            expires_after_seconds=300,
        )
        chain_pipe_ids = declare_temporal_chain()

    return pipe_registry, chain_pipe_ids, event_registry, episode_registry


@pytest.fixture()
def multi_source_temporal_graph(spark):
    """Register a two-source chain independently from the single-source fixture."""
    from kindling.data_entities import DataEntityManager, DataEntityRegistry
    from kindling.data_pipes import DataPipesManager, DataPipesRegistry
    from kindling_ext_temporal import (
        DataEpisodes,
        DataEvents,
        SimpleTemporalEntityResolver,
        TemporalEntityResolver,
        TemporalEpisodeRegistry,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistry,
        TemporalEventRegistryManager,
        declare_temporal_chain,
    )

    DataEvents.reset()
    DataEpisodes.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _service_get(
        {
            TemporalEntityResolver: SimpleTemporalEntityResolver(),
            TemporalEventRegistry: event_registry,
            TemporalEpisodeRegistry: episode_registry,
            DataEntityRegistry: entity_registry,
            DataPipesRegistry: pipe_registry,
        }
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
            source_system="telemetry",
            use_watermark=True,
        )
        def normalize_telemetry(df):
            return df

        @DataEvents.base_event(
            eventid="twin_change.base",
            input_entity_id="bronze.twin_change",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="changed_at",
            event_type="twin.changed",
            payload_columns=["property_name", "property_value"],
            source_system="twin-change",
            use_watermark=True,
        )
        def normalize_twin_change(df):
            return df

        DataEvents.condition_engine(engineid="default")
        DataEpisodes.episode(
            episodeid="episode.temperature_high_active",
            start_event="condition.temperature_high.entered",
            end_event="condition.temperature_high.exited",
            subject_type="machine",
            expires_after_seconds=300,
        )
        chain_pipe_ids = declare_temporal_chain("multi")

    return pipe_registry, chain_pipe_ids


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


def test_chain_matches_per_pipe_lowering_and_converges_in_one_run(spark, temporal_graph):
    pipe_registry, chain_pipe_ids = temporal_graph
    assert chain_pipe_ids == ["temporal.chain.events.default", "temporal.chain.episodes.default"]

    telemetry = _telemetry_run1(spark)
    conditions = _conditions_df(spark)

    # --- per-pipe lowering: one generation hop per pass, driven manually ---
    base_pipe = pipe_registry.get_pipe_definition("temporal.event.telemetry.base")
    condition_pipe = pipe_registry.get_pipe_definition("temporal.condition.default")
    episode_pipe = pipe_registry.get_pipe_definition(
        "temporal.episode.episode.temperature_high_active"
    )
    determination_pipe = pipe_registry.get_pipe_definition(
        "temporal.episode_event.episode.temperature_high_active"
    )

    base_events = base_pipe.execute(bronze_telemetry=telemetry)
    boundaries_1 = condition_pipe.execute(
        silver_events=base_events, silver_conditions_current=conditions
    )
    legacy_episodes = episode_pipe.execute(
        silver_events=boundaries_1, temporal_evaluation_time=EVAL_RUN1
    )
    determinations_1 = determination_pipe.execute(
        silver_events=boundaries_1, temporal_evaluation_time=EVAL_RUN1
    )
    # Second scheduled run's condition pass: consumes the determination events.
    boundaries_2 = condition_pipe.execute(
        silver_events=determinations_1, silver_conditions_current=conditions
    )
    legacy_events = (
        base_events.unionByName(boundaries_1)
        .unionByName(determinations_1)
        .unionByName(boundaries_2)
    )

    # --- chained lowering: one execution ---
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    chain_episodes_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[1])

    chain_events = chain_events_pipe.execute(
        bronze_telemetry=telemetry,
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )
    chain_episodes = chain_episodes_pipe.execute(
        silver_events=chain_events,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )

    assert _events_key_rows(chain_events) == _events_key_rows(legacy_events)
    assert _episode_key_rows(chain_episodes) == _episode_key_rows(legacy_episodes)

    # Convergence: the higher-order boundary is present after ONE chain run.
    chain_types = {row.event_type for row in chain_events.collect()}
    assert "condition.thermal_excursion.entered" in chain_types
    generations = {
        row.event_type: row.generation
        for row in chain_events.select("event_type", "generation").distinct().collect()
    }
    assert generations["condition.thermal_excursion.entered"] == 3


def test_chain_unions_base_envelopes_from_multiple_sources(spark, multi_source_temporal_graph):
    pipe_registry, chain_pipe_ids = multi_source_temporal_graph
    assert chain_pipe_ids == ["temporal.chain.events.multi", "temporal.chain.episodes.multi"]

    telemetry = _telemetry_run1(spark)
    twin_change = _twin_change_run1(spark)
    conditions = _multi_source_conditions_df(spark)
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    chain_episodes_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[1])

    events = chain_events_pipe.execute(
        bronze_telemetry=telemetry,
        bronze_twin_change=twin_change,
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )

    base_rows = events.filter("event_class = 'base'").select(
        "event_type", "source_system", "subject_id", "event_ts"
    )
    base_counts = {}
    for row in base_rows.collect():
        key = (row.event_type, row.source_system)
        base_counts[key] = base_counts.get(key, 0) + 1

    assert base_counts == {
        ("telemetry.observed", "telemetry"): 3,
        ("twin.changed", "twin-change"): 2,
    }
    assert {
        (row.subject_id, row.event_ts)
        for row in base_rows.filter("event_type = 'telemetry.observed'").collect()
    } == {
        ("machine-hot", T0),
        ("machine-hot", T_END),
        ("machine-late", T0),
    }
    assert {
        (row.subject_id, row.event_ts)
        for row in base_rows.filter("event_type = 'twin.changed'").collect()
    } == {
        ("machine-twin", datetime(2026, 7, 14, 12, 1, 0)),
        ("machine-firmware", datetime(2026, 7, 14, 12, 2, 0)),
    }

    event_types = {row.event_type for row in events.select("event_type").collect()}
    assert "condition.temperature_high.entered" in event_types
    assert "condition.twin_status_change.entered" in event_types
    assert "episode.temperature_high_active.closed" in event_types

    episodes = chain_episodes_pipe.execute(
        silver_events=events,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )
    assert any(
        row.subject_id == "machine-hot" and row.status == "closed"
        for row in episodes.select("subject_id", "status").collect()
    )

    telemetry_only_events = chain_events_pipe.execute(
        bronze_telemetry=telemetry,
        bronze_twin_change=None,
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )
    telemetry_only_base = telemetry_only_events.filter("event_class = 'base'").select(
        "event_type", "source_system"
    )
    assert {(row.event_type, row.source_system) for row in telemetry_only_base.collect()} == {
        ("telemetry.observed", "telemetry")
    }

    telemetry_only_types = {
        row.event_type for row in telemetry_only_events.select("event_type").collect()
    }
    assert "condition.temperature_high.entered" in telemetry_only_types
    assert "condition.twin_status_change.entered" not in telemetry_only_types


def test_chain_cross_run_revision_with_prior_state(spark, temporal_graph):
    pipe_registry, chain_pipe_ids = temporal_graph
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    chain_episodes_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[1])
    conditions = _conditions_df(spark)

    # Run 1: start-only for machine-late -> expired episode persisted.
    events_1 = chain_events_pipe.execute(
        bronze_telemetry=_telemetry_run1(spark),
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )
    episodes_1 = chain_episodes_pipe.execute(
        silver_events=events_1, temporal_evaluation_time=EVAL_RUN1, silver_episodes=None
    )
    late_1 = [r for r in episodes_1.collect() if r.subject_id == "machine-late"]
    assert len(late_1) == 1 and late_1[0].status == "expired"

    # Run 2: ONLY the late real end arrives; prior state via JIT kwarg.
    events_2 = chain_events_pipe.execute(
        bronze_telemetry=_telemetry_run2(spark),
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN2,
        silver_episodes=episodes_1,
    )
    episodes_2 = chain_episodes_pipe.execute(
        silver_events=events_2, temporal_evaluation_time=EVAL_RUN2, silver_episodes=episodes_1
    )

    late_2 = [r for r in episodes_2.collect() if r.subject_id == "machine-late"]
    assert len(late_2) == 1
    assert late_2[0].status == "closed"
    assert late_2[0].close_reason == "end_event"
    assert late_2[0].end_event_synthetic is False
    assert late_2[0].episode_id == late_1[0].episode_id
    assert late_2[0].start_event_id == late_1[0].start_event_id

    # The corrective .closed determination event is in run 2's event output.
    types_2 = {row.event_type for row in events_2.collect()}
    assert "episode.temperature_high_active.closed" in types_2


def test_chain_events_output_can_be_checkpointed_and_written(spark, temporal_graph, tmp_path):
    """#411: the events output must survive the actions that persist it.

    The other chain tests only ``collect()``. Checkpointing or writing the
    output used to fail in ``Union.rewriteConstraints`` with ``key not
    found: subject_type#..``, because the checkpointed strata carried
    constraints on attributes they do not output.
    """
    pipe_registry, chain_pipe_ids = temporal_graph
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    key = "spark.sql.constraintPropagation.enabled"
    assert spark.conf.get(key, "true") == "true"

    events = chain_events_pipe.execute(
        bronze_telemetry=_telemetry_run1(spark),
        silver_conditions_current=_conditions_df(spark),
        silver_episodes=None,
    )

    expected = events.count()
    assert events.localCheckpoint(eager=True).count() == expected
    events.write.parquet(str(tmp_path / "events"))
    assert spark.read.parquet(str(tmp_path / "events")).count() == expected
    assert spark.conf.get(key, "true") == "true", "the session setting must be restored"


def test_chain_late_run_with_earlier_horizon_keeps_expired_episode(spark, temporal_graph):
    """gh#399: a run carrying only another subject's late event, with no
    evaluation time, must not reopen the episode run 1 expired."""
    pipe_registry, chain_pipe_ids = temporal_graph
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    chain_episodes_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[1])
    conditions = _conditions_df(spark)

    events_1 = chain_events_pipe.execute(
        bronze_telemetry=_telemetry_run1(spark),
        silver_conditions_current=conditions,
        temporal_evaluation_time=EVAL_RUN1,
        silver_episodes=None,
    )
    episodes_1 = chain_episodes_pipe.execute(
        silver_events=events_1, temporal_evaluation_time=EVAL_RUN1, silver_episodes=None
    )
    late_1 = [r for r in episodes_1.collect() if r.subject_id == "machine-late"]
    assert len(late_1) == 1 and late_1[0].status == "expired"

    # 12:01, before machine-late's 12:05 expiry, and enters no condition.
    late_other = spark.createDataFrame(
        [("machine-other", datetime(2026, 7, 14, 12, 1, 0), 85.0)], TELEMETRY_COLUMNS
    )
    events_2 = chain_events_pipe.execute(
        bronze_telemetry=late_other,
        silver_conditions_current=conditions,
        temporal_evaluation_time=None,
        silver_episodes=episodes_1,
    )
    episodes_2 = chain_episodes_pipe.execute(
        silver_events=events_2, temporal_evaluation_time=None, silver_episodes=episodes_1
    )

    assert [r for r in episodes_2.collect() if r.subject_id == "machine-late"] == []
    assert [r for r in events_2.collect() if r.subject_id == "machine-late"] == []


# --- gh#222: registry-declared temporal conditions in the chain lowering -----


def _base_event_services(
    event_registry, episode_registry, condition_registry, entity_registry, pipe_registry
):
    from kindling.data_entities import DataEntityRegistry
    from kindling.data_pipes import DataPipesRegistry
    from kindling_ext_temporal import (
        SimpleTemporalEntityResolver,
        TemporalConditionRegistry,
        TemporalEntityResolver,
        TemporalEpisodeRegistry,
        TemporalEventRegistry,
    )

    return _service_get(
        {
            TemporalEntityResolver: SimpleTemporalEntityResolver(),
            TemporalEventRegistry: event_registry,
            TemporalEpisodeRegistry: episode_registry,
            TemporalConditionRegistry: condition_registry,
            DataEntityRegistry: entity_registry,
            DataPipesRegistry: pipe_registry,
        }
    )


def test_chain_registry_only_produces_boundary_events_without_conditions_table(spark):
    """End-to-end registry-only chain: DataConditions.register(...) +
    DataEvents.condition_engine(condition_source="registry") ->
    declare_temporal_chain() -> execute -> {condition_id}.entered/.exited
    boundary events appear, with no conditions table ever created or read."""
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import (
        DataConditions,
        DataEvents,
        TemporalConditionRegistryManager,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistryManager,
        declare_temporal_chain,
    )

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    condition_registry = TemporalConditionRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _base_event_services(
        event_registry, episode_registry, condition_registry, entity_registry, pipe_registry
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
        )
        def normalize(df):
            return df

        DataConditions.register(
            condition_id="condition.registry_overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=lambda events: events["payload"]["temperature"].cast("double") > 90,
            exit_when=lambda events: events["payload"]["temperature"].cast("double") <= 90,
        )
        DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")

        chain_pipe_ids = declare_temporal_chain("registry_only")
        events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])

        # Wiring: no conditions table/entity is ever created or read.
        assert events_pipe.input_entity_ids == ["bronze.telemetry"]
        assert entity_registry.get_entity_definition("silver.conditions") is None
        assert entity_registry.get_entity_definition("silver.conditions.current") is None

        telemetry = spark.createDataFrame([("machine-1", T0, 95.0)], TELEMETRY_COLUMNS)
        result = events_pipe.execute(bronze_telemetry=telemetry)

    event_types = {row.event_type for row in result.collect()}
    assert "condition.registry_overheat.entered" in event_types


def test_chain_mixed_table_and_registry_engines_both_produce_boundary_events(spark):
    """Both rule sets independently produce correct boundary events in a
    single combined chain-events run."""
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import (
        DataConditions,
        DataEvents,
        TemporalConditionRegistryManager,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistryManager,
        conditions_schema,
        declare_temporal_chain,
    )

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    condition_registry = TemporalConditionRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _base_event_services(
        event_registry, episode_registry, condition_registry, entity_registry, pipe_registry
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
        )
        def normalize(df):
            return df

        DataConditions.register(
            condition_id="condition.registry_overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=lambda events: events["payload"]["temperature"].cast("double") > 90,
            exit_when=lambda events: events["payload"]["temperature"].cast("double") <= 90,
        )
        DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")
        DataEvents.condition_engine(engineid="dynamic_conditions", condition_source="table")

        chain_pipe_ids = declare_temporal_chain("mixed")
        events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
        assert events_pipe.input_entity_ids == ["bronze.telemetry", "silver.conditions.current"]

        telemetry = spark.createDataFrame([("machine-1", T0, 95.0)], TELEMETRY_COLUMNS)
        # valid_from is non-nullable in conditions_schema(); a time strictly
        # before the telemetry event keeps the rule in scope for it.
        valid_from = datetime(2026, 7, 14, 11, 0, 0)
        conditions_df = spark.createDataFrame(
            [
                (
                    "condition.table_humidity",
                    ["telemetry.observed"],
                    "machine",
                    {
                        "enter_when": "cast(payload['temperature'] as double) > 80",
                        "exit_when": "cast(payload['temperature'] as double) <= 80",
                    },
                    True,
                    valid_from,
                    None,
                ),
            ],
            conditions_schema(),
        )
        result = events_pipe.execute(
            bronze_telemetry=telemetry, silver_conditions_current=conditions_df
        )

    event_types = {row.event_type for row in result.collect()}
    assert "condition.registry_overheat.entered" in event_types
    assert "condition.table_humidity.entered" in event_types


def test_chain_cross_source_cycle_raises_even_though_neither_rule_is_cyclic_alone(spark):
    """A table rule consuming a registry rule's produced event type (or vice
    versa) is the one interaction neither source's own isolated validation
    ever checks: table rows validate via validate_or_raise, registry rules
    validate at condition_engine() declaration time, and neither looks at
    the OTHER source's current rules. The combined graph is only checked
    once both kinds of engine are declared AND the events-chain pipe
    actually executes (chain.py's _chain_events_execute)."""
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import (
        ConditionValidationError,
        DataConditions,
        DataEvents,
        TemporalConditionRegistryManager,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistryManager,
        conditions_schema,
        declare_temporal_chain,
    )

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    condition_registry = TemporalConditionRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _base_event_services(
        event_registry, episode_registry, condition_registry, entity_registry, pipe_registry
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
        )
        def normalize(df):
            return df

        # condition.table_rule consumes condition.registry_rule's produced
        # boundary type, and vice versa -- a 2-node cycle spanning both
        # sources. Neither rule is cyclic when checked against its own
        # source alone (confirmed by the declaration calls below succeeding).
        DataConditions.register(
            condition_id="condition.registry_rule",
            consumes_event_type=["condition.table_rule.entered"],
            subject_type="machine",
            enter_when=lambda events: events["payload"]["temperature"].cast("double") > 90,
            exit_when=lambda events: events["payload"]["temperature"].cast("double") <= 90,
        )
        DataEvents.condition_engine(engineid="dynamic_conditions", condition_source="table")
        DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")

        chain_pipe_ids = declare_temporal_chain("cross")
        events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])

        # valid_from is non-nullable in conditions_schema(); a time strictly
        # before the telemetry event keeps the rule in scope for it.
        valid_from = datetime(2026, 7, 14, 11, 0, 0)
        conditions_df = spark.createDataFrame(
            [
                (
                    "condition.table_rule",
                    ["condition.registry_rule.entered"],
                    "machine",
                    {"enter_when": "true", "exit_when": "false"},
                    True,
                    valid_from,
                    None,
                ),
            ],
            conditions_schema(),
        )
        telemetry = spark.createDataFrame([("machine-1", T0, 95.0)], TELEMETRY_COLUMNS)

        with pytest.raises(ConditionValidationError, match="Conditions set is not ingestible"):
            events_pipe.execute(bronze_telemetry=telemetry, silver_conditions_current=conditions_df)


def test_chain_cross_source_duplicate_condition_id_raises(spark):
    """A condition_id declared in BOTH the table and the registry must be
    rejected once the combined chain-events pipe executes, even though
    each source's own isolated validation has no way to see the other
    source's rules. condition_id drives the {condition_id}.entered/.exited
    boundary event types, so a collision would silently produce ambiguous,
    duplicated events rather than erroring anywhere else."""
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import (
        ConditionValidationError,
        DataConditions,
        DataEvents,
        TemporalConditionRegistryManager,
        TemporalEpisodeRegistryManager,
        TemporalEventRegistryManager,
        conditions_schema,
        declare_temporal_chain,
    )

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    episode_registry = TemporalEpisodeRegistryManager(_logger_provider())
    condition_registry = TemporalConditionRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    services = _base_event_services(
        event_registry, episode_registry, condition_registry, entity_registry, pipe_registry
    )

    with patch("kindling.injection.GlobalInjector.get", side_effect=services):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="reading_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
        )
        def normalize(df):
            return df

        # Same condition_id declared in both sources -- neither source's own
        # isolated validation (registry at declaration time, table rows via
        # validate_or_raise) has visibility into the other source's rules.
        DataConditions.register(
            condition_id="condition.overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=lambda events: events["payload"]["temperature"].cast("double") > 90,
            exit_when=lambda events: events["payload"]["temperature"].cast("double") <= 90,
        )
        DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")
        DataEvents.condition_engine(engineid="dynamic_conditions", condition_source="table")

        chain_pipe_ids = declare_temporal_chain("dup")
        events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])

        valid_from = datetime(2026, 7, 14, 11, 0, 0)
        conditions_df = spark.createDataFrame(
            [
                (
                    "condition.overheat",
                    ["telemetry.observed"],
                    "machine",
                    {
                        "enter_when": "cast(payload['temperature'] as double) > 80",
                        "exit_when": "cast(payload['temperature'] as double) <= 80",
                    },
                    True,
                    valid_from,
                    None,
                ),
            ],
            conditions_schema(),
        )
        telemetry = spark.createDataFrame([("machine-1", T0, 95.0)], TELEMETRY_COLUMNS)

        with pytest.raises(ConditionValidationError, match="condition.overheat"):
            events_pipe.execute(bronze_telemetry=telemetry, silver_conditions_current=conditions_df)


def test_pure_chain_computations_match_pipe_bodies_without_di(
    spark, temporal_graph_with_registries
):
    """The extracted computations are what the streaming driver's
    foreachBatch callback calls, where no DI container exists. Fed the
    inputs the pipe bodies resolve, they reproduce the pipe bodies' output
    across a cross-run revision while every GlobalInjector lookup fails."""
    from kindling_ext_temporal.chain import (
        compute_chain_episodes,
        compute_chain_events,
        validate_table_rules,
    )
    from kindling_ext_temporal.validation import combine_condition_rules

    pipe_registry, chain_pipe_ids, events_registry, episodes_registry = (
        temporal_graph_with_registries
    )
    chain_events_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[0])
    chain_episodes_pipe = pipe_registry.get_pipe_definition(chain_pipe_ids[1])
    conditions = _conditions_df(spark)

    base_defs = [
        events_registry.get_base_event_definition(eventid)
        for eventid in events_registry.get_base_event_ids()
    ]
    episode_defs = [
        episodes_registry.get_episode_definition(episodeid)
        for episodeid in episodes_registry.get_episode_ids()
    ]

    def run_pipes(telemetry, eval_time, prior):
        events = chain_events_pipe.execute(
            bronze_telemetry=telemetry,
            silver_conditions_current=conditions,
            temporal_evaluation_time=eval_time,
            silver_episodes=prior,
        )
        episodes = chain_episodes_pipe.execute(
            silver_events=events, temporal_evaluation_time=eval_time, silver_episodes=prior
        )
        return events, episodes

    def run_pure(telemetry, eval_time, prior):
        rules = combine_condition_rules(
            validate_table_rules(conditions, spark),
            [],
            has_table_engine=True,
            has_registry_engine=False,
        )
        priors = {episode.episodeid: prior for episode in episode_defs}
        events = compute_chain_events(
            {"bronze.telemetry": telemetry},
            driving_entity_ids=["bronze.telemetry"],
            base_defs=base_defs,
            episode_defs=episode_defs,
            combined_rules=rules,
            priors=priors,
            evaluation_time=eval_time,
            max_generations=10,
        )
        episodes = compute_chain_episodes(
            events, episode_defs, priors=priors, evaluation_time=eval_time
        )
        return events, episodes

    pipe_events_1, pipe_episodes_1 = run_pipes(_telemetry_run1(spark), EVAL_RUN1, None)
    pipe_events_2, pipe_episodes_2 = run_pipes(_telemetry_run2(spark), EVAL_RUN2, pipe_episodes_1)

    def _no_di(dep):
        raise AssertionError(f"pure chain computation requested {dep} from DI")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_no_di):
        pure_events_1, pure_episodes_1 = run_pure(_telemetry_run1(spark), EVAL_RUN1, None)
        pure_events_2, pure_episodes_2 = run_pure(
            _telemetry_run2(spark), EVAL_RUN2, pure_episodes_1
        )

        assert _events_key_rows(pure_events_1) == _events_key_rows(pipe_events_1)
        assert _episode_key_rows(pure_episodes_1) == _episode_key_rows(pipe_episodes_1)
        assert _events_key_rows(pure_events_2) == _events_key_rows(pipe_events_2)
        assert _episode_key_rows(pure_episodes_2) == _episode_key_rows(pipe_episodes_2)
    # Run 2 revised the late episode from expired to closed.
    assert any(
        row.subject_id == "machine-late" and row.status == "closed"
        for row in pure_episodes_2.collect()
    )
