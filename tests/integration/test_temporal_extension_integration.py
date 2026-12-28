from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from pyspark.sql import SparkSession

EXTENSION_PACKAGE_ROOT = (
    Path(__file__).resolve().parents[2] / "packages" / "extensions" / "kindling_ext_temporal"
)


@pytest.fixture(autouse=True)
def _extension_package_on_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXTENSION_PACKAGE_ROOT))


@pytest.fixture(scope="module")
def spark():
    spark = (
        SparkSession.builder.appName("TemporalExtensionIntegrationTest")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    yield spark

    spark.stop()


def _events_df(spark):
    from kindling_ext_temporal import events_schema

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    cooled_at = observed_at + timedelta(minutes=10)
    return spark.createDataFrame(
        [
            (
                "source-hot",
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-1",
                observed_at,
                "sensor",
                None,
                {"temperature": "95"},
                None,
                observed_at,
            ),
            (
                "source-cool",
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-1",
                cooled_at,
                "sensor",
                None,
                {"temperature": "80"},
                None,
                cooled_at,
            ),
        ],
        events_schema(),
    )


def _unclosed_events_df(spark):
    from kindling_ext_temporal import events_schema

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    return spark.createDataFrame(
        [
            (
                "source-hot",
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-1",
                observed_at,
                "sensor",
                None,
                {"temperature": "95"},
                None,
                observed_at,
            ),
        ],
        events_schema(),
    )


def _end_only_events_df(spark, cooled_at):
    from kindling_ext_temporal import events_schema

    return spark.createDataFrame(
        [
            (
                "source-cool",
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-1",
                cooled_at,
                "sensor",
                None,
                {"temperature": "80"},
                None,
                cooled_at,
            ),
        ],
        events_schema(),
    )


def _conditions_df(spark):
    from kindling_ext_temporal import conditions_schema

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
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
                observed_at,
                None,
            )
        ],
        conditions_schema(),
    )


@pytest.mark.requires_spark
def test_condition_engine_runner_emits_entered_and_exited_events(spark):
    from kindling_ext_temporal import ConditionEngineRunner

    result = ConditionEngineRunner().execute(_events_df(spark), _conditions_df(spark))

    rows = {row.event_type: row for row in result.collect()}
    assert set(rows) == {
        "condition.temperature_high.entered",
        "condition.temperature_high.exited",
    }
    assert rows["condition.temperature_high.entered"].generation == 1
    assert rows["condition.temperature_high.entered"].event_class == "condition"
    assert rows["condition.temperature_high.entered"].correlation_id == (
        "condition.temperature_high"
    )
    assert rows["condition.temperature_high.entered"].attributes["source_event_id"] == (
        "source-hot"
    )
    assert rows["condition.temperature_high.exited"].attributes["source_event_id"] == (
        "source-cool"
    )


@pytest.mark.requires_spark
def test_episode_runner_pairs_entered_and_exited_events(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    boundary_events = ConditionEngineRunner().execute(_events_df(spark), _conditions_df(spark))
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        subject_type="machine",
    )

    rows = EpisodeRunner().execute(boundary_events, episode).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row.episode_type == "episode.temperature_high_active"
    assert row.condition_id == "condition.temperature_high"
    assert row.subject_type == "machine"
    assert row.subject_id == "machine-1"
    assert row.start_event_id
    assert row.start_generation == 1
    assert row.end_event_id
    assert row.status == "closed"
    assert row.close_reason == "end_event"
    assert row.end_event_synthetic is False
    assert row.duration_ms == 600000
    assert row.attributes["start_event_type"] == "condition.temperature_high.entered"
    assert row.attributes["end_event_type"] == "condition.temperature_high.exited"


@pytest.mark.requires_spark
def test_episode_runner_materializes_open_episode_without_end_event(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    boundary_events = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        subject_type="machine",
    )

    runner = EpisodeRunner()
    rows = runner.execute(boundary_events, episode).collect()
    determination_rows = runner.execute_determination_events(boundary_events, episode).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row.episode_type == "episode.temperature_high_active"
    assert row.subject_id == "machine-1"
    assert row.start_event_id
    assert row.end_event_id is None
    assert row.end_time is None
    assert row.status == "open"
    assert row.close_reason is None
    assert row.end_event_synthetic is False
    assert row.duration_ms is None
    assert determination_rows == []

    still_open = runner.execute(
        boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=1),
    ).collect()[0]
    assert still_open.status == "open"


@pytest.mark.requires_spark
def test_episode_runner_expires_open_episode_at_batch_evaluation_time(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    boundary_events = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        expiration_event="episode.temperature_high_active.expired",
        expires_after_seconds=300,
        subject_type="machine",
    )

    runner = EpisodeRunner()
    rows = runner.execute(
        boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=10),
    ).collect()
    lifecycle_rows = runner.execute_determination_events(
        boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=10),
    ).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row.episode_type == "episode.temperature_high_active"
    assert row.subject_id == "machine-1"
    assert row.status == "expired"
    assert row.close_reason == "expiration"
    assert row.end_event_synthetic is True
    assert row.end_event_id
    assert row.end_time == observed_at + timedelta(minutes=5)
    assert row.duration_ms == 300000

    assert len(lifecycle_rows) == 1
    event = lifecycle_rows[0]
    assert event.event_type == "episode.temperature_high_active.expired"
    assert event.generation == 2
    assert event.event_class == "episode"
    assert event.event_ts == row.end_time
    assert event.correlation_id == row.episode_id
    assert event.payload["episode_id"] == row.episode_id
    assert event.payload["status"] == "expired"
    assert event.payload["close_reason"] == "expiration"
    assert event.payload["end_event_id"] == row.end_event_id
    assert event.payload["duration_ms"] == "300000"
    assert event.attributes["end_event_synthetic"] == "true"


@pytest.mark.requires_spark
def test_episode_runner_preserves_episode_id_across_lifecycle_views(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    open_boundary_events = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    closed_boundary_events = ConditionEngineRunner().execute(
        _events_df(spark), _conditions_df(spark)
    )
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()

    open_episode = runner.execute(
        open_boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=1),
    ).collect()[0]
    expired_episode = runner.execute(
        open_boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=10),
    ).collect()[0]
    closed_episode = runner.execute(closed_boundary_events, episode).collect()[0]

    assert open_episode.status == "open"
    assert expired_episode.status == "expired"
    assert closed_episode.status == "closed"
    assert open_episode.start_event_id == expired_episode.start_event_id
    assert open_episode.start_event_id == closed_episode.start_event_id
    assert open_episode.episode_id == expired_episode.episode_id
    assert open_episode.episode_id == closed_episode.episode_id


@pytest.mark.requires_spark
def test_episode_runner_prefers_visible_real_end_over_batch_expiration(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    closed_boundary_events = ConditionEngineRunner().execute(
        _events_df(spark), _conditions_df(spark)
    )
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        expiration_event="episode.temperature_high_active.expired",
        expires_after_seconds=300,
        subject_type="machine",
    )

    runner = EpisodeRunner()
    row = runner.execute(
        closed_boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
    ).collect()[0]
    event = runner.execute_determination_events(
        closed_boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
    ).collect()[0]

    assert row.status == "closed"
    assert row.close_reason == "end_event"
    assert row.end_event_synthetic is False
    assert row.end_time == observed_at + timedelta(minutes=10)
    assert row.duration_ms == 600000
    assert event.event_type == "episode.temperature_high_active.closed"
    assert event.payload["status"] == "closed"
    assert event.payload["close_reason"] == "end_event"
    assert event.payload["duration_ms"] == "600000"
    assert event.attributes["end_event_synthetic"] == "false"


@pytest.mark.requires_spark
def test_episode_runner_invalidates_closed_episode_outside_duration_bounds(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    boundary_events = ConditionEngineRunner().execute(_events_df(spark), _conditions_df(spark))
    runner = EpisodeRunner()

    too_short_episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        invalidation_event="episode.temperature_high_active.invalidated",
        min_duration_seconds=900,
        subject_type="machine",
    )
    too_short_row = runner.execute(boundary_events, too_short_episode).collect()[0]
    too_short_event = runner.execute_determination_events(
        boundary_events, too_short_episode
    ).collect()[0]

    assert too_short_row.status == "invalidated"
    assert too_short_row.close_reason == "min_duration"
    assert too_short_row.end_event_synthetic is False
    assert too_short_row.duration_ms == 600000
    assert too_short_event.event_type == "episode.temperature_high_active.invalidated"
    assert too_short_event.payload["status"] == "invalidated"
    assert too_short_event.payload["close_reason"] == "min_duration"
    assert too_short_event.payload["duration_ms"] == "600000"

    too_long_episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        invalidation_event="episode.temperature_high_active.invalidated",
        max_duration_seconds=300,
        subject_type="machine",
    )
    too_long_row = runner.execute(boundary_events, too_long_episode).collect()[0]
    too_long_event = runner.execute_determination_events(
        boundary_events, too_long_episode
    ).collect()[0]

    assert too_long_row.status == "invalidated"
    assert too_long_row.close_reason == "max_duration"
    assert too_long_row.end_event_synthetic is False
    assert too_long_row.duration_ms == 600000
    assert too_long_event.event_type == "episode.temperature_high_active.invalidated"
    assert too_long_event.payload["status"] == "invalidated"
    assert too_long_event.payload["close_reason"] == "max_duration"
    assert too_long_event.payload["duration_ms"] == "600000"


@pytest.mark.requires_spark
def test_episode_runner_earliest_synthetic_boundary_is_terminal(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    boundary_events = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    runner = EpisodeRunner()
    past_both_boundaries = observed_at + timedelta(minutes=20)

    expiration_first = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expiration_event="episode.temperature_high_active.expired",
        invalidation_event="episode.temperature_high_active.invalidated",
        expires_after_seconds=300,
        max_duration_seconds=600,
        subject_type="machine",
    )
    expired_row = runner.execute(
        boundary_events, expiration_first, evaluation_time=past_both_boundaries
    ).collect()[0]
    expired_event = runner.execute_determination_events(
        boundary_events, expiration_first, evaluation_time=past_both_boundaries
    ).collect()[0]

    assert expired_row.status == "expired"
    assert expired_row.close_reason == "expiration"
    assert expired_row.end_time == observed_at + timedelta(minutes=5)
    assert expired_row.duration_ms == 300000
    assert expired_event.event_type == "episode.temperature_high_active.expired"
    assert expired_event.payload["status"] == "expired"

    max_duration_first = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expiration_event="episode.temperature_high_active.expired",
        invalidation_event="episode.temperature_high_active.invalidated",
        expires_after_seconds=600,
        max_duration_seconds=300,
        subject_type="machine",
    )
    invalidated_row = runner.execute(
        boundary_events, max_duration_first, evaluation_time=past_both_boundaries
    ).collect()[0]
    invalidated_event = runner.execute_determination_events(
        boundary_events, max_duration_first, evaluation_time=past_both_boundaries
    ).collect()[0]

    assert invalidated_row.status == "invalidated"
    assert invalidated_row.close_reason == "max_duration"
    assert invalidated_row.end_time == observed_at + timedelta(minutes=5)
    assert invalidated_row.duration_ms == 300000
    assert invalidated_event.event_type == "episode.temperature_high_active.invalidated"
    assert invalidated_event.payload["status"] == "invalidated"


@pytest.mark.requires_spark
def test_episode_runner_invalidates_open_episode_past_max_duration(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    boundary_events = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        invalidation_event="episode.temperature_high_active.invalidated",
        max_duration_seconds=300,
        subject_type="machine",
    )

    runner = EpisodeRunner()
    row = runner.execute(
        boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=10),
    ).collect()[0]
    event = runner.execute_determination_events(
        boundary_events,
        episode,
        evaluation_time=observed_at + timedelta(minutes=10),
    ).collect()[0]

    assert row.status == "invalidated"
    assert row.close_reason == "max_duration"
    assert row.end_event_synthetic is True
    assert row.end_event_id
    assert row.end_time == observed_at + timedelta(minutes=5)
    assert row.duration_ms == 300000
    assert event.event_type == "episode.temperature_high_active.invalidated"
    assert event.event_ts == row.end_time
    assert event.payload["status"] == "invalidated"
    assert event.payload["close_reason"] == "max_duration"
    assert event.payload["end_event_id"] == row.end_event_id
    assert event.payload["duration_ms"] == "300000"
    assert event.attributes["end_event_synthetic"] == "true"


@pytest.mark.requires_spark
def test_episode_runner_emits_episode_determination_event(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    boundary_events = ConditionEngineRunner().execute(_events_df(spark), _conditions_df(spark))
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        subject_type="machine",
    )

    runner = EpisodeRunner()
    episode_row = runner.execute(boundary_events, episode).collect()[0]
    event_rows = runner.execute_determination_events(boundary_events, episode).collect()

    assert len(event_rows) == 1
    event = event_rows[0]
    assert event.event_type == "episode.temperature_high_active.closed"
    assert event.generation == 2
    assert event.event_class == "episode"
    assert event.subject_type == "machine"
    assert event.subject_id == "machine-1"
    assert event.event_ts == episode_row.end_time
    assert event.correlation_id == episode_row.episode_id
    assert event.payload["episode_id"] == episode_row.episode_id
    assert event.payload["episode_type"] == "episode.temperature_high_active"
    assert event.payload["condition_id"] == "condition.temperature_high"
    assert event.payload["status"] == "closed"
    assert event.payload["close_reason"] == "end_event"
    assert event.payload["start_event_id"] == episode_row.start_event_id
    assert event.payload["end_event_id"] == episode_row.end_event_id
    assert event.payload["duration_ms"] == "600000"
    assert event.attributes["start_event_type"] == "condition.temperature_high.entered"
    assert event.attributes["end_event_type"] == "condition.temperature_high.exited"
    assert event.attributes["start_generation"] == "1"
    assert event.attributes["end_generation"] == "1"


@pytest.mark.requires_spark
def test_episode_runner_revises_persisted_expired_episode_with_late_real_end(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        expiration_event="episode.temperature_high_active.expired",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()

    first_batch_boundaries = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    persisted = runner.execute(
        first_batch_boundaries, episode, evaluation_time=observed_at + timedelta(minutes=10)
    )
    persisted_row = persisted.collect()[0]
    assert persisted_row.status == "expired"

    late_end_boundaries = ConditionEngineRunner().execute(
        _end_only_events_df(spark, observed_at + timedelta(minutes=10)), _conditions_df(spark)
    )
    revised = runner.execute(
        late_end_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
        existing_episodes_df=persisted,
    ).collect()
    revision_events = runner.execute_determination_events(
        late_end_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
        existing_episodes_df=persisted,
    ).collect()

    assert len(revised) == 1
    row = revised[0]
    assert row.episode_id == persisted_row.episode_id
    assert row.start_event_id == persisted_row.start_event_id
    assert row.status == "closed"
    assert row.close_reason == "end_event"
    assert row.end_event_synthetic is False
    assert row.end_time == observed_at + timedelta(minutes=10)
    assert row.duration_ms == 600000

    assert len(revision_events) == 1
    event = revision_events[0]
    assert event.event_type == "episode.temperature_high_active.closed"
    assert event.generation == 2
    assert event.correlation_id == persisted_row.episode_id
    assert event.payload["status"] == "closed"
    assert event.payload["close_reason"] == "end_event"
    assert event.payload["end_event_id"] == row.end_event_id

    legacy_state = persisted.drop("start_generation")
    legacy_revised = runner.execute(
        late_end_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
        existing_episodes_df=legacy_state,
    ).collect()
    assert len(legacy_revised) == 1
    assert legacy_revised[0].status == "closed"
    assert legacy_revised[0].episode_id == persisted_row.episode_id
    assert legacy_revised[0].start_generation == 1


@pytest.mark.requires_spark
def test_episode_runner_revises_persisted_invalidated_episode_with_in_bounds_real_end(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        invalidation_event="episode.temperature_high_active.invalidated",
        max_duration_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()

    first_batch_boundaries = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    persisted = runner.execute(
        first_batch_boundaries, episode, evaluation_time=observed_at + timedelta(minutes=10)
    )
    persisted_row = persisted.collect()[0]
    assert persisted_row.status == "invalidated"
    assert persisted_row.end_event_synthetic is True

    late_end_boundaries = ConditionEngineRunner().execute(
        _end_only_events_df(spark, observed_at + timedelta(minutes=4)), _conditions_df(spark)
    )
    revised = runner.execute(
        late_end_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=15),
        existing_episodes_df=persisted,
    ).collect()

    assert len(revised) == 1
    row = revised[0]
    assert row.episode_id == persisted_row.episode_id
    assert row.status == "closed"
    assert row.close_reason == "end_event"
    assert row.end_event_synthetic is False
    assert row.end_time == observed_at + timedelta(minutes=4)
    assert row.duration_ms == 240000


@pytest.mark.requires_spark
def test_episode_runner_does_not_regress_persisted_state_without_new_information(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
        events_schema,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expiration_event="episode.temperature_high_active.expired",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()

    first_batch_boundaries = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    persisted = runner.execute(
        first_batch_boundaries, episode, evaluation_time=observed_at + timedelta(minutes=10)
    )
    assert persisted.collect()[0].status == "expired"

    empty_boundaries = spark.createDataFrame([], events_schema())
    no_information = runner.execute(
        empty_boundaries, episode, existing_episodes_df=persisted
    ).collect()
    assert no_information == []

    # A synthetic closure is terminal until a real end arrives: a later
    # horizon would only repeat it, so nothing is emitted.
    later_horizon = runner.execute(
        empty_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=20),
        existing_episodes_df=persisted,
    ).collect()
    assert later_horizon == []


def _unrelated_events_df(spark, observed_at):
    """A base envelope for another subject that enters no condition (gh#399)."""
    from kindling_ext_temporal import events_schema

    return spark.createDataFrame(
        [
            (
                "source-other",
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-2",
                observed_at,
                "sensor",
                None,
                {"temperature": "85"},
                None,
                observed_at,
            ),
        ],
        events_schema(),
    )


def _persisted_synthetic_closure(spark, runner, episode, observed_at):
    from kindling_ext_temporal import ConditionEngineRunner

    boundaries = ConditionEngineRunner().execute(_unclosed_events_df(spark), _conditions_df(spark))
    persisted = runner.execute(
        boundaries, episode, evaluation_time=observed_at + timedelta(minutes=10)
    )
    return boundaries, persisted


@pytest.mark.requires_spark
@pytest.mark.parametrize(
    "limits, persisted_status",
    [
        ({"expires_after_seconds": 300}, "expired"),
        ({"max_duration_seconds": 300}, "invalidated"),
    ],
)
def test_episode_runner_keeps_synthetic_closure_across_earlier_horizon(
    spark, limits, persisted_status
):
    """gh#399: a later run whose horizon precedes the synthetic end must not
    reopen the persisted episode, with or without an explicit evaluation time."""
    from kindling_ext_temporal import EpisodeMetadata, EpisodeRunner

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        subject_type="machine",
        **limits,
    )
    runner = EpisodeRunner()
    _, persisted = _persisted_synthetic_closure(spark, runner, episode, observed_at)
    persisted_row = persisted.collect()[0]
    assert persisted_row.status == persisted_status
    assert persisted_row.end_event_synthetic is True

    # Only another subject's late event: its event_ts is the run's horizon.
    late_batch = _unrelated_events_df(spark, observed_at + timedelta(minutes=1))
    for evaluation_time in (None, observed_at + timedelta(minutes=2)):
        assert (
            runner.execute(
                late_batch,
                episode,
                evaluation_time=evaluation_time,
                existing_episodes_df=persisted,
            ).collect()
            == []
        )
        assert (
            runner.execute_determination_events(
                late_batch,
                episode,
                evaluation_time=evaluation_time,
                existing_episodes_df=persisted,
            ).collect()
            == []
        )


@pytest.mark.requires_spark
@pytest.mark.parametrize(
    "limits, emitted_event",
    [
        ({"expires_after_seconds": 300}, "episode.temperature_high_active.expired"),
        ({"max_duration_seconds": 300}, "episode.temperature_high_active.invalidated"),
    ],
)
def test_determination_pipe_emits_closure_its_episode_pipe_just_persisted(
    spark, limits, emitted_event
):
    """Per-declaration lowering runs the episode pipe first, so the
    determination pipe's prior state already holds this batch's synthetic
    closure; its event must still be emitted (gh#399 review)."""
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        TemporalPipeTranslator,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        subject_type="machine",
        **limits,
    )
    boundaries = ConditionEngineRunner().execute(_unclosed_events_df(spark), _conditions_df(spark))
    evaluation_time = observed_at + timedelta(minutes=10)

    episodes = TemporalPipeTranslator.episode_execute(episode)(
        silver_events=boundaries,
        temporal_evaluation_time=evaluation_time,
        silver_episodes=None,
    )
    persisted = spark.createDataFrame(episodes.collect(), episodes.schema)
    assert persisted.collect()[0].end_event_synthetic is True

    events = TemporalPipeTranslator.episode_determination_event_execute(episode)(
        silver_events=boundaries,
        temporal_evaluation_time=evaluation_time,
        silver_episodes=persisted,
    ).collect()

    assert [e.event_type for e in events] == [emitted_event]
    assert events[0].correlation_id == persisted.collect()[0].episode_id


@pytest.mark.requires_spark
def test_episode_runner_late_real_end_supersedes_synthetic_closure_under_earlier_horizon(spark):
    """gh#399: the no-reopen rule must not block a real end that arrives late."""
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()
    _, persisted = _persisted_synthetic_closure(spark, runner, episode, observed_at)
    persisted_row = persisted.collect()[0]
    assert persisted_row.status == "expired"

    # The real end lands before the expiry instant; no evaluation time, so the
    # horizon (the end's own event_ts) precedes the persisted synthetic end.
    late_end = ConditionEngineRunner().execute(
        _end_only_events_df(spark, observed_at + timedelta(minutes=4)), _conditions_df(spark)
    )
    revised = runner.execute(late_end, episode, existing_episodes_df=persisted).collect()
    events = runner.execute_determination_events(
        late_end, episode, existing_episodes_df=persisted
    ).collect()

    assert len(revised) == 1
    assert revised[0].episode_id == persisted_row.episode_id
    assert revised[0].status == "closed"
    assert revised[0].end_event_synthetic is False
    assert revised[0].end_time == observed_at + timedelta(minutes=4)
    assert [e.event_type for e in events] == ["episode.temperature_high_active.closed"]
    assert events[0].correlation_id == persisted_row.episode_id


@pytest.mark.requires_spark
def test_episode_runner_replayed_start_keeps_synthetic_closure(spark):
    """gh#399: re-running the slice that holds the start (a backfill or a
    watermark reset) with an earlier horizon must not reopen the episode."""
    from kindling_ext_temporal import EpisodeMetadata, EpisodeRunner

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()
    boundaries, persisted = _persisted_synthetic_closure(spark, runner, episode, observed_at)
    assert persisted.collect()[0].status == "expired"

    for evaluation_time in (None, observed_at + timedelta(minutes=1)):
        replayed = runner.execute(
            boundaries,
            episode,
            evaluation_time=evaluation_time,
            existing_episodes_df=persisted,
        ).collect()
        assert replayed == []


@pytest.mark.requires_spark
def test_episode_runner_deduplicates_replayed_start_against_persisted_episode(spark):
    from kindling_ext_temporal import (
        ConditionEngineRunner,
        EpisodeMetadata,
        EpisodeRunner,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    episode = EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        expires_after_seconds=300,
        subject_type="machine",
    )
    runner = EpisodeRunner()

    first_batch_boundaries = ConditionEngineRunner().execute(
        _unclosed_events_df(spark), _conditions_df(spark)
    )
    persisted = runner.execute(
        first_batch_boundaries, episode, evaluation_time=observed_at + timedelta(minutes=1)
    )
    persisted_row = persisted.collect()[0]
    assert persisted_row.status == "open"

    replayed = runner.execute(
        first_batch_boundaries,
        episode,
        evaluation_time=observed_at + timedelta(minutes=1),
        existing_episodes_df=persisted,
    ).collect()

    assert len(replayed) == 1
    assert replayed[0].episode_id == persisted_row.episode_id
    assert replayed[0].status == "open"


class _RecordingProvider:
    def __init__(self):
        self.merged = []
        self.appended = []

    def merge_to_entity(self, df, entity):
        self.merged.append((df, entity))

    def append_to_entity(self, df, entity):
        self.appended.append((df, entity))


class _NonMergingProvider:
    """A provider double with no merge_to_entity — e.g. csv/parquet/sql/adx today."""

    def __init__(self):
        self.appended = []

    def append_to_entity(self, df, entity):
        self.appended.append((df, entity))


def _conditions_rows_df(spark, rows):
    from kindling_ext_temporal import conditions_schema

    return spark.createDataFrame(rows, conditions_schema())


@pytest.mark.requires_spark
def test_ingest_conditions_upserts_valid_rows_and_quarantines_invalid(spark):
    from kindling_ext_temporal import SimpleTemporalEntityResolver, ingest_conditions

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "condition.temperature_high",
            ["telemetry.observed"],
            "machine",
            {
                "enter_when": "cast(payload['temperature'] as double) > 90",
                "exit_when": "cast(payload['temperature'] as double) <= 90",
            },
            True,
            observed_at,
            None,
        ),
        (
            "condition.pressure_high",
            ["telemetry.observed"],
            "machine",
            {
                "enter_when": "cast(payload['pressure'] as double) > 5",
                "exit_when": "cast(payload['pressure'] as double) <= 5",
            },
            False,
            observed_at,
            None,
        ),
        (
            "condition.broken",
            ["telemetry.observed"],
            "machine",
            {"enter_when": "this is ((( not sql", "exit_when": "false"},
            True,
            observed_at,
            None,
        ),
    ]
    provider = _RecordingProvider()

    result = ingest_conditions(
        _conditions_rows_df(spark, rows),
        resolver=SimpleTemporalEntityResolver(),
        provider_factory=lambda entity: provider,
        quarantine_entity_id="silver.conditions_quarantine",
    )

    assert result.ingested_count == 2
    assert result.is_clean is False
    assert [invalid.condition_id for invalid in result.quarantined] == ["condition.broken"]
    assert result.quarantine_entity_id == "silver.conditions_quarantine"

    merged_df, merged_entity = provider.merged[0]
    assert merged_entity.entityid == "silver.conditions"
    merged_ids = sorted(row.condition_id for row in merged_df.collect())
    assert merged_ids == ["condition.pressure_high", "condition.temperature_high"]

    quarantine_df, quarantine_entity = provider.appended[0]
    assert quarantine_entity.entityid == "silver.conditions_quarantine"
    quarantine_rows = quarantine_df.collect()
    assert len(quarantine_rows) == 1
    assert quarantine_rows[0].condition_id == "condition.broken"
    assert quarantine_rows[0].errors
    assert quarantine_rows[0].raw_row
    assert quarantine_rows[0].quarantined_at is not None


@pytest.mark.requires_spark
def test_ingest_conditions_merges_into_the_registered_conditions_entity(spark):
    """gh#415: an app that registered silver.conditions with its own storage
    tags gets the rules merged there, where the chain reads them, not into
    the resolver's default definition."""
    from dataclasses import replace

    from kindling.data_entities import DataEntityRegistry
    from kindling_ext_temporal import SimpleTemporalEntityResolver, ingest_conditions

    resolver = SimpleTemporalEntityResolver()
    default = resolver.get_conditions_entity()
    registered = replace(
        default,
        tags={**default.tags, "provider.table_name": "app_schema.app_conditions"},
    )
    entity_registry = Mock()
    entity_registry.get_entity_definition.side_effect = lambda entity_id: (
        registered if entity_id == default.entityid else None
    )

    def _get(dep):
        if dep is DataEntityRegistry:
            return entity_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    rows = [
        (
            "condition.temperature_high",
            ["telemetry.observed"],
            "machine",
            {
                "enter_when": "cast(payload['temperature'] as double) > 90",
                "exit_when": "cast(payload['temperature'] as double) <= 90",
            },
            True,
            datetime(2026, 7, 14, 12, 0, 0),
            None,
        ),
    ]
    provider = _RecordingProvider()

    with patch("kindling.injection.GlobalInjector.get", side_effect=_get):
        result = ingest_conditions(
            _conditions_rows_df(spark, rows),
            resolver=resolver,
            provider_factory=lambda entity: provider,
            quarantine_entity_id=None,
        )

    assert result.ingested_count == 1
    [(merged_df, merged_entity)] = provider.merged
    assert merged_entity is registered
    assert merged_entity.tags["provider.table_name"] == "app_schema.app_conditions"
    assert [row.condition_id for row in merged_df.collect()] == ["condition.temperature_high"]
    entity_registry.get_entity_definition.assert_called_once_with("silver.conditions")


@pytest.mark.requires_spark
def test_ingest_conditions_without_quarantine_entity_only_returns_rejects(spark):
    from kindling_ext_temporal import SimpleTemporalEntityResolver, ingest_conditions

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "condition.broken",
            ["telemetry.observed"],
            "machine",
            {"enter_when": "((( nope", "exit_when": "false"},
            True,
            observed_at,
            None,
        ),
    ]
    provider = _RecordingProvider()

    result = ingest_conditions(
        _conditions_rows_df(spark, rows),
        resolver=SimpleTemporalEntityResolver(),
        provider_factory=lambda entity: provider,
        quarantine_entity_id=None,
    )

    assert result.ingested_count == 0
    assert len(result.quarantined) == 1
    assert result.quarantine_entity_id is None
    assert provider.merged == []
    assert provider.appended == []


@pytest.mark.requires_spark
def test_ingest_conditions_raises_on_event_type_graph_cycle(spark):
    from kindling_ext_temporal import (
        ConditionValidationError,
        SimpleTemporalEntityResolver,
        ingest_conditions,
    )

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "condition.a",
            ["condition.b.entered"],
            "machine",
            {"enter_when": "true", "exit_when": "false"},
            True,
            observed_at,
            None,
        ),
        (
            "condition.b",
            ["condition.a.entered"],
            "machine",
            {"enter_when": "true", "exit_when": "false"},
            True,
            observed_at,
            None,
        ),
    ]
    provider = _RecordingProvider()

    with pytest.raises(ConditionValidationError, match="not ingestible"):
        ingest_conditions(
            _conditions_rows_df(spark, rows),
            resolver=SimpleTemporalEntityResolver(),
            provider_factory=lambda entity: provider,
        )
    assert provider.merged == []


@pytest.mark.requires_spark
def test_ingest_conditions_raises_for_non_merge_capable_provider(spark):
    from kindling_ext_temporal import SimpleTemporalEntityResolver, ingest_conditions

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "condition.temperature_high",
            ["telemetry.observed"],
            "machine",
            {
                "enter_when": "cast(payload['temperature'] as double) > 90",
                "exit_when": "cast(payload['temperature'] as double) <= 90",
            },
            True,
            observed_at,
            None,
        ),
    ]
    provider = _NonMergingProvider()

    with pytest.raises(ValueError) as exc_info:
        ingest_conditions(
            _conditions_rows_df(spark, rows),
            resolver=SimpleTemporalEntityResolver(),
            provider_factory=lambda entity: provider,
            quarantine_entity_id=None,
        )

    message = str(exc_info.value)
    assert "silver.conditions" in message
    assert "merge-capable provider" in message
    assert f"{type(provider).__module__}.{type(provider).__qualname__}" in message
    assert provider.appended == []


@pytest.mark.requires_spark
def test_validated_conditions_transform_gates_file_drop(spark):
    from kindling_ext_temporal import (
        ConditionValidationError,
        validated_conditions_transform,
    )

    valid_df = _conditions_df(spark)
    assert validated_conditions_transform(valid_df) is valid_df

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    invalid_df = _conditions_rows_df(
        spark,
        [
            (
                "condition.broken",
                ["telemetry.observed"],
                "machine",
                {"enter_when": "((( nope", "exit_when": "false"},
                True,
                observed_at,
                None,
            )
        ],
    )
    with pytest.raises(ConditionValidationError):
        validated_conditions_transform(invalid_df)


@pytest.mark.requires_spark
def test_ingest_conditions_quarantines_duplicate_condition_ids(spark):
    from kindling_ext_temporal import SimpleTemporalEntityResolver, ingest_conditions

    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    good = {
        "enter_when": "cast(payload['temperature'] as double) > 90",
        "exit_when": "cast(payload['temperature'] as double) <= 90",
    }
    rows = [
        ("condition.dup", ["telemetry.observed"], "machine", good, True, observed_at, None),
        ("condition.dup", ["telemetry.observed"], "machine", good, False, observed_at, None),
        ("condition.unique", ["telemetry.observed"], "machine", good, True, observed_at, None),
    ]
    provider = _RecordingProvider()

    result = ingest_conditions(
        _conditions_rows_df(spark, rows),
        resolver=SimpleTemporalEntityResolver(),
        provider_factory=lambda entity: provider,
        quarantine_entity_id=None,
    )

    assert result.ingested_count == 1
    assert sorted(invalid.condition_id for invalid in result.quarantined) == [
        "condition.dup",
        "condition.dup",
    ]
    assert all("appears 2 times" in invalid.errors[0] for invalid in result.quarantined)
    merged_ids = [row.condition_id for row in provider.merged[0][0].collect()]
    assert merged_ids == ["condition.unique"]


@pytest.mark.requires_spark
def test_ingest_conditions_explicit_none_disables_configured_quarantine(spark, monkeypatch):
    from kindling_ext_temporal import SimpleTemporalEntityResolver
    from kindling_ext_temporal import conditions as conditions_module
    from kindling_ext_temporal import ingest_conditions

    monkeypatch.setattr(
        conditions_module, "_resolve_quarantine_entity_id", lambda: "silver.conditions_quarantine"
    )
    observed_at = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "condition.broken",
            ["telemetry.observed"],
            "machine",
            {"enter_when": "((( nope", "exit_when": "false"},
            True,
            observed_at,
            None,
        ),
    ]

    default_provider = _RecordingProvider()
    defaulted = ingest_conditions(
        _conditions_rows_df(spark, rows),
        resolver=SimpleTemporalEntityResolver(),
        provider_factory=lambda entity: default_provider,
    )
    assert defaulted.quarantine_entity_id == "silver.conditions_quarantine"
    assert len(default_provider.appended) == 1

    disabled_provider = _RecordingProvider()
    disabled = ingest_conditions(
        _conditions_rows_df(spark, rows),
        resolver=SimpleTemporalEntityResolver(),
        provider_factory=lambda entity: disabled_provider,
        quarantine_entity_id=None,
    )
    assert disabled.quarantine_entity_id is None
    assert disabled_provider.appended == []


def _logger_provider():
    provider = MagicMock()
    provider.get_logger.return_value = MagicMock()
    return provider


# --- gh#222: ingest_conditions against a real provider, and callable predicates ---


def _condition_row(**overrides):
    row = {
        "condition_id": "condition.temperature_high",
        "consumes_event_type": ["telemetry.observed"],
        "subject_type": "machine",
        "parameters": {
            "enter_when": "cast(payload['temperature'] as double) > 90",
            "exit_when": "cast(payload['temperature'] as double) <= 90",
        },
        "enabled": True,
    }
    row.update(overrides)
    return row


@pytest.mark.requires_spark
def test_ingest_conditions_end_to_end_against_memory_provider(spark, monkeypatch):
    """Acceptance criterion #2: ingest_conditions() against a real MemoryEntityProvider
    — validation/quarantine on first ingest, then an SCD2 re-ingest that changes a
    tracked field (enabled) closes the old version and opens exactly one new one."""
    from kindling.entity_provider_memory import MemoryEntityProvider
    from kindling_ext_temporal import (
        SimpleTemporalEntityResolver,
        conditions_schema,
        ingest_conditions,
    )

    monkeypatch.setattr(
        "kindling.entity_provider_memory.get_or_create_spark_session", lambda: MagicMock()
    )
    memory_provider = MemoryEntityProvider(_logger_provider())
    memory_provider.spark = spark

    resolver = SimpleTemporalEntityResolver()
    valid_from = datetime(2026, 1, 1)

    df = spark.createDataFrame(
        [
            _condition_row(condition_id="condition.temperature_high", valid_from=valid_from),
            _condition_row(
                condition_id="condition.bad",
                valid_from=valid_from,
                parameters={
                    "enter_when": "",
                    "exit_when": "cast(payload['temperature'] as double) <= 90",
                },
            ),
        ],
        conditions_schema(),
    )

    result = ingest_conditions(
        df,
        resolver=resolver,
        provider_factory=lambda entity: memory_provider,
        quarantine_entity_id=None,
    )

    assert result.ingested_count == 1
    assert [invalid.condition_id for invalid in result.quarantined] == ["condition.bad"]

    stored = memory_provider.read_entity(resolver.get_conditions_entity()).collect()
    current = [row for row in stored if row["__is_current"]]
    assert len(current) == 1
    assert current[0]["condition_id"] == "condition.temperature_high"
    assert current[0]["enabled"] is True

    # Re-ingest the same condition with a tracked field (enabled) flipped.
    changed_df = spark.createDataFrame(
        [
            _condition_row(
                condition_id="condition.temperature_high", enabled=False, valid_from=valid_from
            )
        ],
        conditions_schema(),
    )
    ingest_conditions(
        changed_df,
        resolver=resolver,
        provider_factory=lambda entity: memory_provider,
        quarantine_entity_id=None,
    )

    all_rows = memory_provider.read_entity(resolver.get_conditions_entity()).collect()
    current_rows = [row for row in all_rows if row["__is_current"]]
    closed_rows = [row for row in all_rows if not row["__is_current"]]
    assert len(current_rows) == 1
    assert current_rows[0]["enabled"] is False
    assert len(closed_rows) == 1, "exactly one prior version must be closed, not duplicated"
    assert closed_rows[0]["enabled"] is True


def _predicate_events_df(spark):
    from kindling_ext_temporal import events_schema

    now = datetime(2026, 7, 14, 12, 0, 0)
    rows = [
        (
            "evt-hot",
            "telemetry.observed",
            0,
            "base",
            "machine",
            "machine-1",
            now,
            "test",
            None,
            {"temperature": "95.0"},
            None,
            now,
        ),
        (
            "evt-cold",
            "telemetry.observed",
            0,
            "base",
            "machine",
            "machine-1",
            now,
            "test",
            None,
            {"temperature": "50.0"},
            None,
            now,
        ),
    ]
    return spark.createDataFrame(rows, events_schema())


@pytest.mark.requires_spark
def test_execute_rules_invokes_callable_predicate_and_filters_on_returned_column(spark):
    from kindling_ext_temporal import ConditionEngineRunner, ConditionRule

    events_df = _predicate_events_df(spark)
    enter_calls = []
    exit_calls = []

    def enter_when(events):
        enter_calls.append(events)
        return events["payload"]["temperature"].cast("double") > 90

    def exit_when(events):
        exit_calls.append(events)
        return events["payload"]["temperature"].cast("double") <= 90

    rule = ConditionRule(
        condition_id="condition.registry_overheat",
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters={"enter_when": enter_when, "exit_when": exit_when},
    )

    result = ConditionEngineRunner().execute_rules(events_df, [rule])
    event_types = {row.event_type for row in result.collect()}

    assert len(enter_calls) == 1
    assert len(exit_calls) == 1
    assert "payload" in enter_calls[0].columns
    assert "condition.registry_overheat.entered" in event_types
    assert "condition.registry_overheat.exited" in event_types


@pytest.mark.requires_spark
def test_execute_rules_raises_clearly_when_predicate_builder_returns_non_column(spark):
    from kindling_ext_temporal import ConditionEngineRunner, ConditionRule

    events_df = _predicate_events_df(spark)
    rule = ConditionRule(
        condition_id="condition.bad_builder",
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters={
            "enter_when": lambda events: True,  # not a Column
            "exit_when": lambda events: events["payload"]["temperature"].cast("double") <= 90,
        },
    )

    with pytest.raises(TypeError, match="expected a Column"):
        ConditionEngineRunner().execute_rules(events_df, [rule])


@pytest.mark.requires_spark
def test_execute_rules_runs_table_and_registry_rules_side_by_side(spark):
    from kindling_ext_temporal import ConditionEngineRunner, ConditionRule

    events_df = _predicate_events_df(spark)
    table_rule = ConditionRule(
        condition_id="condition.table_overheat",
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters={
            "enter_when": "cast(payload['temperature'] as double) > 90",
            "exit_when": "cast(payload['temperature'] as double) <= 90",
        },
    )
    registry_rule = ConditionRule(
        condition_id="condition.registry_overheat",
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters={
            "enter_when": lambda events: events["payload"]["temperature"].cast("double") > 90,
            "exit_when": lambda events: events["payload"]["temperature"].cast("double") <= 90,
        },
    )

    result = ConditionEngineRunner().execute_rules(events_df, [table_rule, registry_rule])
    event_types = {row.event_type for row in result.collect()}

    assert "condition.table_overheat.entered" in event_types
    assert "condition.table_overheat.exited" in event_types
    assert "condition.registry_overheat.entered" in event_types
    assert "condition.registry_overheat.exited" in event_types


@pytest.mark.parametrize(
    "expression, valid",
    [
        ("this is ! not (valid sql", False),
        ("this is ((( not sql", False),
        ("a +", False),
        ("cast(payload['temperature'] as double) > 90", True),
        ("false", True),
        ("no_such_fn(payload['x']) > 1", True),  # functions resolve at evaluation
    ],
)
def test_expression_parser_rejects_only_syntax_errors(spark, expression, valid):
    from kindling_ext_temporal.validation import ActiveSparkSqlExpressionParser

    parser = ActiveSparkSqlExpressionParser(spark)
    if valid:
        parser.parse(expression)
    else:
        with pytest.raises(Exception, match="PARSE_SYNTAX_ERROR|Syntax error"):
            parser.parse(expression)


# --- Late, earlier real end re-pairs within the grace period (#206) ---------


def _cooling_events_df(spark, cooled_at, source_event_id):
    from kindling_ext_temporal import events_schema

    return spark.createDataFrame(
        [
            (
                source_event_id,
                "telemetry.observed",
                0,
                "base",
                "machine",
                "machine-1",
                cooled_at,
                "sensor",
                None,
                {"temperature": "80"},
                None,
                cooled_at,
            ),
        ],
        events_schema(),
    )


def _grace_episode(late_event_grace_seconds):
    from kindling_ext_temporal import EpisodeMetadata

    return EpisodeMetadata(
        episodeid="episode.temperature_high_active",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.temperature_high.entered",
        end_event="condition.temperature_high.exited",
        condition_id="condition.temperature_high",
        determination_event="episode.temperature_high_active.closed",
        subject_type="machine",
        late_event_grace_seconds=late_event_grace_seconds,
    )


def _persisted_closed(spark, episode):
    """The episode closed by its 12:10 real end, with its determination event."""
    from kindling_ext_temporal import ConditionEngineRunner, EpisodeRunner

    boundaries = ConditionEngineRunner().execute(_events_df(spark), _conditions_df(spark))
    runner = EpisodeRunner()
    persisted = runner.execute(boundaries, episode).localCheckpoint(eager=True)
    [determination] = runner.execute_determination_events(boundaries, episode).collect()
    [row] = persisted.collect()
    assert (row.status, row.end_time) == ("closed", datetime(2026, 7, 14, 12, 10, 0))
    return persisted, row, determination


@pytest.mark.requires_spark
def test_late_earlier_real_end_repairs_a_closed_episode_within_the_grace_period(spark):
    from kindling_ext_temporal import ConditionEngineRunner, EpisodeRunner

    episode = _grace_episode(3600)
    persisted, closed, determination = _persisted_closed(spark, episode)
    late_at = datetime(2026, 7, 14, 12, 4, 0)
    late = ConditionEngineRunner().execute(
        _cooling_events_df(spark, late_at, "source-cool-late"), _conditions_df(spark)
    )
    runner = EpisodeRunner()

    [revised] = runner.execute(late, episode, existing_episodes_df=persisted).collect()
    assert revised.episode_id == closed.episode_id
    assert revised.start_event_id == closed.start_event_id
    assert revised.end_event_id != closed.end_event_id
    assert (revised.status, revised.close_reason) == ("closed", "end_event")
    assert revised.end_event_synthetic is False
    assert revised.end_time == late_at
    assert revised.duration_ms == 240000

    # The chain computes determination events against the pre-revision
    # priors without the batch-closed reconstruction: the re-pair still
    # revises the .closed event in place (same event_id, earlier event_ts).
    [event] = runner.execute_determination_events(
        late, episode, existing_episodes_df=persisted, reconstruct_batch_closed=False
    ).collect()
    assert event.event_id == determination.event_id
    assert event.event_ts == late_at
    assert event.payload["end_event_id"] == revised.end_event_id
    assert event.payload["duration_ms"] == "240000"

    # Replaying the late end against the revised state changes nothing.
    revised_state = runner.execute(late, episode, existing_episodes_df=persisted).localCheckpoint(
        eager=True
    )
    assert runner.execute(late, episode, existing_episodes_df=revised_state).count() == 0

    # The per-declaration lowering revises episodes first, then computes
    # determination events against the revised state with the batch-closed
    # reconstruction on: the same revised event comes out.
    [per_declaration_event] = runner.execute_determination_events(
        late, episode, existing_episodes_df=revised_state
    ).collect()
    assert per_declaration_event.event_id == determination.event_id
    assert per_declaration_event.event_ts == late_at


@pytest.mark.requires_spark
@pytest.mark.parametrize(
    "grace, late_at, evaluation_time, why",
    [
        (None, datetime(2026, 7, 14, 12, 4, 0), None, "no grace declared: a real end is final"),
        (
            60,
            datetime(2026, 7, 14, 12, 4, 0),
            datetime(2026, 7, 14, 12, 30, 0),
            "the accepted end is older than the grace period",
        ),
        (3600, datetime(2026, 7, 14, 12, 20, 0), None, "the late end is after the accepted one"),
        (3600, datetime(2026, 7, 14, 11, 50, 0), None, "the late end is before the start"),
    ],
)
def test_late_real_end_leaves_a_closed_episode_alone(spark, grace, late_at, evaluation_time, why):
    from kindling_ext_temporal import ConditionEngineRunner, EpisodeRunner

    episode = _grace_episode(grace)
    persisted, _, _ = _persisted_closed(spark, episode)
    late = ConditionEngineRunner().execute(
        _cooling_events_df(spark, late_at, "source-cool-late"), _conditions_df(spark)
    )
    runner = EpisodeRunner()

    assert (
        runner.execute(
            late, episode, evaluation_time=evaluation_time, existing_episodes_df=persisted
        ).count()
        == 0
    ), why
    assert (
        runner.execute_determination_events(
            late,
            episode,
            evaluation_time=evaluation_time,
            existing_episodes_df=persisted,
            reconstruct_batch_closed=False,
        ).count()
        == 0
    ), why
