from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest

EXTENSION_PACKAGE_ROOT = (
    Path(__file__).resolve().parents[2] / "packages" / "extensions" / "kindling_ext_temporal"
)


@pytest.fixture(autouse=True)
def _extension_package_on_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXTENSION_PACKAGE_ROOT))


def _logger_provider():
    provider = MagicMock()
    provider.get_logger.return_value = MagicMock()
    return provider


def _temporal_service_get(
    *,
    event_registry=None,
    episode_registry=None,
    condition_registry=None,
    entity_registry=None,
    pipe_registry=None,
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

    def _get(dep):
        if dep is TemporalEntityResolver:
            return SimpleTemporalEntityResolver()
        if dep is TemporalEventRegistry and event_registry is not None:
            return event_registry
        if dep is TemporalEpisodeRegistry and episode_registry is not None:
            return episode_registry
        if dep is TemporalConditionRegistry and condition_registry is not None:
            return condition_registry
        if dep is DataEntityRegistry and entity_registry is not None:
            return entity_registry
        if dep is DataPipesRegistry and pipe_registry is not None:
            return pipe_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    return _get


def _condition_registry():
    from kindling_ext_temporal import TemporalConditionRegistryManager

    return TemporalConditionRegistryManager(_logger_provider())


def test_default_resolver_returns_canonical_entities():
    from kindling_ext_temporal import SimpleTemporalEntityResolver

    resolver = SimpleTemporalEntityResolver()

    assert resolver.get_events_entity().entityid == "silver.events"
    assert resolver.get_conditions_entity().entityid == "silver.conditions"
    assert resolver.get_episodes_entity().entityid == "silver.episodes"


def test_conditions_entity_is_scd2_tagged():
    from kindling_ext_temporal import SimpleTemporalEntityResolver

    entity = SimpleTemporalEntityResolver().get_conditions_entity()

    assert entity.merge_columns == ["condition_id"]
    assert entity.tags["scd.type"] == "2"
    assert entity.tags["scd.current_entity_id"] == "silver.conditions.current"


def test_conditions_schema_supports_multiple_consumed_event_types():
    from kindling_ext_temporal import conditions_schema
    from pyspark.sql.types import ArrayType, StringType

    consumes_field = conditions_schema()["consumes_event_type"]

    assert isinstance(consumes_field.dataType, ArrayType)
    assert isinstance(consumes_field.dataType.elementType, StringType)


def test_events_schema_matches_proposal_envelope():
    from kindling_ext_temporal import events_schema

    columns = events_schema().fieldNames()

    assert columns == [
        "event_id",
        "event_type",
        "generation",
        "event_class",
        "subject_type",
        "subject_id",
        "event_ts",
        "source_system",
        "correlation_id",
        "payload",
        "attributes",
        "ingested_at",
    ]


def test_base_event_pipe_id_is_namespaced():
    from kindling_ext_temporal import TemporalPipeTranslator

    assert (
        TemporalPipeTranslator.base_event_pipe_id("telemetry.base")
        == "temporal.event.telemetry.base"
    )


def test_base_event_decorator_registers_metadata():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEvents, TemporalEventRegistryManager

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=event_registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):

        @DataEvents.base_event(
            eventid="telemetry.base",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="event_ts",
            event_type="telemetry.observed",
            payload_columns=["temperature"],
            use_watermark=True,
            tags={"domain": "iot"},
        )
        def normalize(df):
            return df

    metadata = event_registry.get_base_event_definition("telemetry.base")
    assert metadata.input_entity_id == "bronze.telemetry"
    assert metadata.output_entity_id == "silver.events"
    assert metadata.subject_keys == ["machine_id"]
    assert metadata.use_watermark is True
    assert metadata.transform is normalize

    pipe = pipe_registry.get_pipe_definition("temporal.event.telemetry.base")
    assert pipe.input_entity_ids == ["bronze.telemetry"]
    assert pipe.output_entity_id == "silver.events"
    assert pipe.output_type == "delta"
    assert pipe.use_watermark is True
    assert pipe.tags["pipe_type"] == "temporal.base_event"
    assert pipe.tags["temporal.event_type"] == "telemetry.observed"
    assert pipe.tags["domain"] == "iot"
    assert callable(pipe.execute)

    entity = entity_registry.get_entity_definition("silver.events")
    assert entity is not None
    assert entity.merge_columns == ["event_id"]


def test_base_event_registration_accepts_none_tags_and_requires_metadata():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEvents, TemporalEventRegistryManager

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=event_registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):

        @DataEvents.base_event(
            eventid="telemetry.null_tags",
            input_entity_id="bronze.telemetry",
            subject_type="machine",
            subject_keys=["machine_id"],
            time_column="event_ts",
            event_type="telemetry.observed",
            tags=None,
        )
        def normalize(df):
            return df

    pipe = pipe_registry.get_pipe_definition("temporal.event.telemetry.null_tags")
    assert pipe.tags["pipe_type"] == "temporal.base_event"

    DataEvents.reset()
    missing_metadata_registry = MagicMock()
    missing_metadata_registry.get_base_event_definition.return_value = None

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=missing_metadata_registry,
            entity_registry=DataEntityManager(),
            pipe_registry=DataPipesManager(_logger_provider()),
        ),
    ):
        with pytest.raises(ValueError, match="Temporal base event 'telemetry.missing'"):

            @DataEvents.base_event(
                eventid="telemetry.missing",
                input_entity_id="bronze.telemetry",
                subject_type="machine",
                subject_keys=["machine_id"],
                time_column="event_ts",
                event_type="telemetry.observed",
            )
            def missing(df):
                return df


def test_condition_engine_registration_is_not_condition_specific():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEvents, TemporalEventRegistryManager

    DataEvents.reset()
    registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):
        DataEvents.condition_engine(engineid="condition_engine.default")

    metadata = registry.get_condition_engine_definition("condition_engine.default")
    assert metadata.engineid == "condition_engine.default"
    assert metadata.events_entity_id == "silver.events"
    assert metadata.conditions_entity_id == "silver.conditions"
    assert metadata.conditions_current_entity_id == "silver.conditions.current"
    assert entity_registry.get_entity_definition("silver.conditions") is not None
    assert entity_registry.get_entity_definition("silver.conditions.current") is not None

    pipe = pipe_registry.get_pipe_definition("temporal.condition.condition_engine.default")
    assert pipe.input_entity_ids == ["silver.events", "silver.conditions.current"]
    assert pipe.output_entity_id == "silver.events"
    assert pipe.output_type == "delta"
    assert pipe.use_watermark is True
    assert pipe.tags["pipe_type"] == "temporal.condition_engine"
    assert callable(pipe.execute)


def test_episode_registration_uses_canonical_entities():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEpisodes, TemporalEpisodeRegistryManager

    DataEpisodes.reset()
    registry = TemporalEpisodeRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            episode_registry=registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):
        DataEpisodes.episode(
            episodeid="episode.machine_cycle",
            start_event="condition.machine_running.entered",
            end_event="condition.machine_running.exited",
            subject_type="machine",
            expires_after_seconds=28800,
        )

    metadata = registry.get_episode_definition("episode.machine_cycle")
    assert metadata.output_entity_id == "silver.episodes"
    assert metadata.events_entity_id == "silver.events"
    assert metadata.start_event == "condition.machine_running.entered"
    assert metadata.end_event == "condition.machine_running.exited"
    assert metadata.condition_id == "condition.machine_running"
    assert metadata.determination_event == "episode.machine_cycle.closed"
    assert metadata.expiration_event == "episode.machine_cycle.expired"
    assert metadata.invalidation_event == "episode.machine_cycle.invalidated"
    assert metadata.expires_after_seconds == 28800
    assert entity_registry.get_entity_definition("silver.events") is not None
    assert entity_registry.get_entity_definition("silver.episodes") is not None

    pipe = pipe_registry.get_pipe_definition("temporal.episode.episode.machine_cycle")
    assert pipe.input_entity_ids == ["silver.events"]
    assert pipe.output_entity_id == "silver.episodes"
    assert pipe.output_type == "delta"
    assert pipe.use_watermark is True
    assert pipe.tags["pipe_type"] == "temporal.episode"
    assert pipe.tags["temporal.start_event"] == "condition.machine_running.entered"
    assert pipe.tags["temporal.end_event"] == "condition.machine_running.exited"
    assert pipe.tags["temporal.reads_prior_state"] == "true"
    assert callable(pipe.execute)

    event_pipe = pipe_registry.get_pipe_definition("temporal.episode_event.episode.machine_cycle")
    assert event_pipe.input_entity_ids == ["silver.events"]
    assert event_pipe.tags["temporal.reads_prior_state"] == "true"
    assert event_pipe.output_entity_id == "silver.events"
    assert event_pipe.output_type == "delta"
    assert event_pipe.use_watermark is True
    assert event_pipe.tags["pipe_type"] == "temporal.episode_event"
    assert event_pipe.tags["temporal.event_type"] == "episode.machine_cycle.closed"
    assert event_pipe.tags["temporal.expiration_event_type"] == "episode.machine_cycle.expired"
    assert (
        event_pipe.tags["temporal.invalidation_event_type"] == "episode.machine_cycle.invalidated"
    )
    assert event_pipe.tags["temporal.start_event"] == "condition.machine_running.entered"
    assert event_pipe.tags["temporal.end_event"] == "condition.machine_running.exited"
    assert callable(event_pipe.execute)


@pytest.mark.parametrize("grace", [-1, 1.5, "300", True])
def test_episode_registration_rejects_an_invalid_late_event_grace(grace):
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEpisodes, TemporalEpisodeRegistryManager

    DataEpisodes.reset()
    registry = TemporalEpisodeRegistryManager(_logger_provider())
    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            episode_registry=registry,
            entity_registry=DataEntityManager(),
            pipe_registry=DataPipesManager(_logger_provider()),
        ),
    ):
        with pytest.raises(ValueError, match="late_event_grace_seconds"):
            DataEpisodes.episode(
                episodeid="episode.machine_cycle",
                start_event="condition.machine_running.entered",
                end_event="condition.machine_running.exited",
                late_event_grace_seconds=grace,
            )
    assert registry.get_episode_definition("episode.machine_cycle") is None


def test_episode_registration_accepts_explicit_determination_event_and_pipe_id():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEpisodes, TemporalEpisodeRegistryManager

    DataEpisodes.reset()
    registry = TemporalEpisodeRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            episode_registry=registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):
        DataEpisodes.episode(
            episodeid="episode.machine_cycle",
            start_event="condition.machine_running.entered",
            end_event="condition.machine_running.exited",
            determination_event="episode.machine_cycle.completed",
            expiration_event="episode.machine_cycle.timed_out",
            invalidation_event="episode.machine_cycle.rejected",
            determination_pipeid="temporal.episode_event.machine_cycle_completed",
        )

    metadata = registry.get_episode_definition("episode.machine_cycle")
    assert metadata.determination_event == "episode.machine_cycle.completed"
    assert metadata.expiration_event == "episode.machine_cycle.timed_out"
    assert metadata.invalidation_event == "episode.machine_cycle.rejected"

    event_pipe = pipe_registry.get_pipe_definition("temporal.episode_event.machine_cycle_completed")
    assert event_pipe.output_entity_id == "silver.events"
    assert event_pipe.tags["temporal.event_type"] == "episode.machine_cycle.completed"
    assert event_pipe.tags["temporal.expiration_event_type"] == "episode.machine_cycle.timed_out"
    assert event_pipe.tags["temporal.invalidation_event_type"] == "episode.machine_cycle.rejected"


def _episode_metadata_for_resolution():
    from kindling_ext_temporal import EpisodeMetadata

    return EpisodeMetadata(
        episodeid="episode.machine_cycle",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.machine_running.entered",
        end_event="condition.machine_running.exited",
    )


def test_translator_prior_episodes_prefers_execution_parameter():
    from kindling_ext_temporal import TemporalPipeTranslator

    state_df = object()
    with patch("kindling.injection.GlobalInjector.get") as injector_get:
        resolved = TemporalPipeTranslator.resolve_prior_episodes(
            {"silver_events": None, "silver_episodes": state_df},
            _episode_metadata_for_resolution(),
        )

    assert resolved is state_df
    injector_get.assert_not_called()


def test_translator_prior_episodes_reads_existing_entity_through_provider():
    from kindling.data_entities import DataEntityRegistry
    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.spark_config import ConfigService
    from kindling_ext_temporal import TemporalPipeTranslator

    state_df = object()
    entity = Mock(entityid="silver.episodes")
    entity_registry = Mock()
    entity_registry.get_entity_definition.return_value = entity
    provider = Mock()
    provider.check_entity_exists.return_value = True
    provider.read_entity.return_value = state_df
    provider_registry = Mock()
    provider_registry.get_provider_for_entity.return_value = provider
    config_service = Mock()
    config_service.get.return_value = True

    def _get(dep):
        if dep is ConfigService:
            return config_service
        if dep is DataEntityRegistry:
            return entity_registry
        if dep is EntityProviderRegistry:
            return provider_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_get):
        resolved = TemporalPipeTranslator.resolve_prior_episodes(
            {"silver_events": None}, _episode_metadata_for_resolution()
        )

    assert resolved is state_df
    config_service.get.assert_called_once_with("kindling.temporal.revise_persisted", True)
    provider.read_entity.assert_called_once_with(entity)


def test_translator_prior_episodes_none_when_entity_missing_or_disabled():
    from kindling.data_entities import DataEntityRegistry
    from kindling.entity_provider_registry import EntityProviderRegistry
    from kindling.spark_config import ConfigService
    from kindling_ext_temporal import TemporalPipeTranslator

    entity_registry = Mock()
    entity_registry.get_entity_definition.return_value = Mock(entityid="silver.episodes")
    provider = Mock()
    provider.check_entity_exists.return_value = False
    provider_registry = Mock()
    provider_registry.get_provider_for_entity.return_value = provider

    def _get_enabled(dep):
        if dep is ConfigService:
            service = Mock()
            service.get.return_value = True
            return service
        if dep is DataEntityRegistry:
            return entity_registry
        if dep is EntityProviderRegistry:
            return provider_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_get_enabled):
        assert (
            TemporalPipeTranslator.resolve_prior_episodes(
                {"silver_events": None}, _episode_metadata_for_resolution()
            )
            is None
        )
    provider.read_entity.assert_not_called()

    def _get_disabled(dep):
        if dep is ConfigService:
            service = Mock()
            service.get.return_value = "false"
            return service
        raise AssertionError(f"Unexpected service request: {dep}")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_get_disabled):
        assert (
            TemporalPipeTranslator.resolve_prior_episodes(
                {"silver_events": None}, _episode_metadata_for_resolution()
            )
            is None
        )


def test_translator_prior_episodes_none_without_bound_services():
    from kindling_ext_temporal import TemporalPipeTranslator

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=RuntimeError("no bindings"),
    ):
        assert (
            TemporalPipeTranslator.resolve_prior_episodes(
                {"silver_events": None}, _episode_metadata_for_resolution()
            )
            is None
        )


def test_translator_evaluation_time_prefers_execution_parameter():
    from kindling_ext_temporal import TemporalPipeTranslator

    explicit = datetime(2026, 7, 14, 12, 10, 0)
    with patch("kindling.injection.GlobalInjector.get") as injector_get:
        resolved = TemporalPipeTranslator.resolve_evaluation_time(
            {"temporal_evaluation_time": explicit}
        )

    assert resolved == explicit
    injector_get.assert_not_called()


def test_translator_evaluation_time_falls_back_to_config():
    from kindling_ext_temporal import TemporalPipeTranslator

    configured = datetime(2026, 7, 14, 12, 10, 0)

    class _ConfigService:
        def __init__(self):
            self.requested = []

        def get(self, key, default=None):
            self.requested.append(key)
            return configured

    config_service = _ConfigService()
    with patch("kindling.injection.GlobalInjector.get", return_value=config_service):
        resolved = TemporalPipeTranslator.resolve_evaluation_time({"silver_events": None})

    assert resolved == configured
    assert config_service.requested == ["kindling.temporal.evaluation_time"]


def test_translator_evaluation_time_defaults_to_none_without_config_service():
    from kindling_ext_temporal import TemporalPipeTranslator

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=RuntimeError("no ConfigService binding"),
    ):
        assert TemporalPipeTranslator.resolve_evaluation_time({"silver_events": None}) is None


def test_translator_handles_none_tags_on_temporal_metadata_and_entities():
    from kindling.data_entities import DataEntityManager, EntityMetadata
    from kindling_ext_temporal import (
        BaseEventMetadata,
        ConditionEngineMetadata,
        EpisodeMetadata,
        TemporalPipeTranslator,
        events_schema,
    )

    base_event = BaseEventMetadata(
        eventid="telemetry.none_tags",
        input_entity_id="bronze.telemetry",
        output_entity_id="silver.events",
        subject_type="machine",
        subject_keys=["machine_id"],
        time_column="event_ts",
        event_type="telemetry.observed",
        tags=None,
    )
    condition_engine = ConditionEngineMetadata(
        engineid="condition_engine.none_tags",
        events_entity_id="silver.events",
        conditions_entity_id="silver.conditions",
        conditions_current_entity_id="silver.conditions.current",
        tags=None,
    )
    episode = EpisodeMetadata(
        episodeid="episode.none_tags",
        output_entity_id="silver.episodes",
        events_entity_id="silver.events",
        start_event="condition.none.entered",
        end_event="condition.none.exited",
        determination_event="episode.none.closed",
        expiration_event="episode.none.expired",
        invalidation_event="episode.none.invalidated",
        tags=None,
    )

    assert (
        TemporalPipeTranslator.base_event_pipe_params(base_event)["tags"]["pipe_type"]
        == "temporal.base_event"
    )
    assert (
        TemporalPipeTranslator.condition_engine_pipe_params(condition_engine)["tags"]["pipe_type"]
        == "temporal.condition_engine"
    )
    assert (
        TemporalPipeTranslator.episode_pipe_params(episode)["tags"]["pipe_type"]
        == "temporal.episode"
    )
    assert (
        TemporalPipeTranslator.episode_determination_event_pipe_params(episode)["tags"]["pipe_type"]
        == "temporal.episode_event"
    )

    registry = DataEntityManager()
    TemporalPipeTranslator.ensure_entity(
        registry,
        EntityMetadata(
            entityid="silver.events",
            name="events",
            merge_columns=["event_id"],
            tags=None,
            schema=events_schema(),
        ),
    )

    assert registry.get_entity_definition("silver.events").tags == {}


class RecordingExpressionParser:
    def __init__(self, invalid_expressions=None):
        self.invalid_expressions = set(invalid_expressions or [])
        self.parsed = []

    def parse(self, expression):
        self.parsed.append(expression)
        if expression in self.invalid_expressions:
            raise ValueError("parse failed")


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


def test_condition_validator_rejects_bad_expression_per_row():
    from kindling_ext_temporal import TemporalConditionValidator

    parser = RecordingExpressionParser(invalid_expressions={"bad spark sql"})
    validator = TemporalConditionValidator(expression_parser=parser)

    report = validator.validate(
        [
            _condition_row(condition_id="condition.good"),
            _condition_row(
                condition_id="condition.bad",
                parameters={
                    "enter_when": "bad spark sql",
                    "exit_when": "cast(payload['temperature'] as double) <= 90",
                },
            ),
        ]
    )

    assert report.is_valid is False
    assert [rule.condition_id for rule in report.valid_rules] == ["condition.good"]
    assert report.invalid_conditions[0].condition_id == "condition.bad"
    assert "parameters.enter_when is invalid" in report.invalid_conditions[0].errors[0]
    assert "bad spark sql" in parser.parsed


def test_condition_validator_requires_enter_and_exit_expressions():
    from kindling_ext_temporal import TemporalConditionValidator

    report = TemporalConditionValidator(expression_parser=RecordingExpressionParser()).validate(
        [
            _condition_row(
                parameters={
                    "enter_when": "",
                }
            )
        ]
    )

    assert report.is_valid is False
    assert report.invalid_conditions[0].errors == [
        "parameters.enter_when is required",
        "parameters.exit_when is required",
    ]


def test_condition_validator_computes_event_type_generations():
    from kindling_ext_temporal import TemporalConditionValidator

    validator = TemporalConditionValidator(expression_parser=RecordingExpressionParser())
    assert validator.graph_builder.registry is not None

    report = validator.validate(
        [
            _condition_row(condition_id="condition.temperature_high"),
            _condition_row(
                condition_id="condition.thermal_excursion",
                consumes_event_type=["condition.temperature_high.entered"],
            ),
        ]
    )

    assert report.is_valid is True
    assert report.generations == [
        ["telemetry.observed"],
        ["condition.temperature_high.entered", "condition.temperature_high.exited"],
        ["condition.thermal_excursion.entered", "condition.thermal_excursion.exited"],
    ]


def test_condition_validator_rejects_event_type_cycles():
    from kindling_ext_temporal import TemporalConditionValidator

    report = TemporalConditionValidator(expression_parser=RecordingExpressionParser()).validate(
        [
            _condition_row(
                condition_id="condition.first",
                consumes_event_type=["condition.second.entered"],
            ),
            _condition_row(
                condition_id="condition.second",
                consumes_event_type=["condition.first.entered"],
            ),
        ]
    )

    assert report.is_valid is False
    assert "Cycle detected in pipe dependencies" in report.invalid_conditions[0].errors[0]


def test_conditions_ingestion_result_is_clean():
    from kindling_ext_temporal import ConditionsIngestionResult

    assert ConditionsIngestionResult(ingested_count=3).is_clean is True
    assert ConditionsIngestionResult(ingested_count=0, quarantined=[object()]).is_clean is False


# --- gh#415: ingest_conditions writes where the chain reads ------------------


def _conditions_entity_with_registry(get_definition):
    from kindling.data_entities import DataEntityRegistry
    from kindling_ext_temporal import SimpleTemporalEntityResolver
    from kindling_ext_temporal.conditions import _conditions_entity

    entity_registry = Mock()
    entity_registry.get_entity_definition.side_effect = get_definition

    def _get(dep):
        if dep is DataEntityRegistry:
            return entity_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    with patch("kindling.injection.GlobalInjector.get", side_effect=_get):
        return _conditions_entity(SimpleTemporalEntityResolver())


def test_conditions_entity_prefers_the_registered_definition():
    registered = Mock(entityid="silver.conditions")

    entity = _conditions_entity_with_registry(
        lambda entity_id: registered if entity_id == "silver.conditions" else None
    )

    assert entity is registered


def test_conditions_entity_falls_back_to_the_resolver_when_unregistered():
    entity = _conditions_entity_with_registry(lambda entity_id: None)

    assert entity.entityid == "silver.conditions"
    assert entity.tags.get("temporal.kind") == "conditions"


def test_conditions_entity_falls_back_to_the_resolver_without_a_registry():
    from kindling_ext_temporal import SimpleTemporalEntityResolver
    from kindling_ext_temporal.conditions import _conditions_entity

    with patch("kindling.injection.GlobalInjector.get", side_effect=RuntimeError("no injector")):
        entity = _conditions_entity(SimpleTemporalEntityResolver())

    assert entity.entityid == "silver.conditions"


def test_conditions_entity_registry_errors_propagate():
    """A pending derivation must not fall back to the resolver default: that
    would write to a location the registered entity does not read from."""
    from kindling.data_entities import DerivationError

    def _pending(entity_id):
        raise DerivationError(f"Entity '{entity_id}' is not available")

    with pytest.raises(DerivationError):
        _conditions_entity_with_registry(_pending)


# --- gh#222: registry-declared temporal conditions ---------------------------


def test_data_conditions_register_is_retrievable_via_registry():
    from kindling_ext_temporal import DataConditions

    condition_registry = _condition_registry()

    def enter_when(events):
        return events["payload"]["temperature"] > 90

    def exit_when(events):
        return events["payload"]["temperature"] <= 90

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=condition_registry),
    ):
        DataConditions.register(
            condition_id="condition.overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=enter_when,
            exit_when=exit_when,
        )

    rule = condition_registry.get_condition_definition("condition.overheat")
    assert rule.condition_id == "condition.overheat"
    assert rule.consumes_event_type == ["telemetry.observed"]
    assert rule.subject_type == "machine"
    assert rule.parameters["enter_when"] is enter_when
    assert rule.parameters["exit_when"] is exit_when
    assert rule.enabled is True
    assert condition_registry.get_condition_ids() == ["condition.overheat"]
    assert condition_registry.get_all_conditions() == [rule]


def test_data_conditions_register_requires_condition_id():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(ConditionValidationError, match="condition_id is required"):
            DataConditions.register(
                condition_id="",
                consumes_event_type=["telemetry.observed"],
                subject_type="machine",
                enter_when=lambda events: events,
                exit_when=lambda events: events,
            )


def test_data_conditions_register_requires_subject_type():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(ConditionValidationError, match="subject_type is required"):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=["telemetry.observed"],
                subject_type="",
                enter_when=lambda events: events,
                exit_when=lambda events: events,
            )


def test_data_conditions_register_requires_consumes_event_type():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(
            ConditionValidationError,
            match="consumes_event_type must contain at least one non-empty event type",
        ):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=[],
                subject_type="machine",
                enter_when=lambda events: events,
                exit_when=lambda events: events,
            )


def test_data_conditions_register_rejects_effectively_empty_event_types():
    """Whitespace-only entries must be rejected, not silently accepted.

    Table-backed rules normalize/strip/dedupe event types via
    ``ConditionRule.from_row`` -- registry-declared rules must reject the
    same effectively-empty values (e.g. a single blank string) rather than
    passing a bare truthiness check and registering a condition that
    consumes an empty event type.
    """
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(
            ConditionValidationError,
            match="consumes_event_type must contain at least one non-empty event type",
        ):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=[" "],
                subject_type="machine",
                enter_when=lambda events: events,
                exit_when=lambda events: events,
            )


def test_data_conditions_register_normalizes_event_types():
    """Duplicate/whitespace-padded event types are deduped and stripped,
    mirroring the table-backed path's ``ConditionRule.from_row`` behavior.
    """
    from kindling_ext_temporal import DataConditions

    condition_registry = _condition_registry()

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=condition_registry),
    ):
        DataConditions.register(
            condition_id="condition.overheat",
            consumes_event_type=[" telemetry.observed ", "telemetry.observed", "telemetry.alert"],
            subject_type="machine",
            enter_when=lambda events: events,
            exit_when=lambda events: events,
        )

    rule = condition_registry.get_condition_definition("condition.overheat")
    assert rule.consumes_event_type == ["telemetry.observed", "telemetry.alert"]


def test_data_conditions_register_requires_callable_enter_when():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(ConditionValidationError, match="enter_when must be callable"):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=["telemetry.observed"],
                subject_type="machine",
                enter_when="not callable",
                exit_when=lambda events: events,
            )


def test_data_conditions_register_requires_callable_exit_when():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=_condition_registry()),
    ):
        with pytest.raises(ConditionValidationError, match="exit_when must be callable"):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=["telemetry.observed"],
                subject_type="machine",
                enter_when=lambda events: events,
                exit_when="not callable",
            )


def test_data_conditions_register_rejects_duplicate_condition_id():
    from kindling_ext_temporal import ConditionValidationError, DataConditions

    condition_registry = _condition_registry()

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=condition_registry),
    ):
        DataConditions.register(
            condition_id="condition.overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=lambda events: events,
            exit_when=lambda events: events,
        )
        with pytest.raises(ConditionValidationError, match="Duplicate condition_id"):
            DataConditions.register(
                condition_id="condition.overheat",
                consumes_event_type=["telemetry.observed"],
                subject_type="machine",
                enter_when=lambda events: events,
                exit_when=lambda events: events,
            )


def test_data_conditions_reset_clears_registered_conditions():
    from kindling_ext_temporal import DataConditions

    condition_registry = _condition_registry()

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(condition_registry=condition_registry),
    ):
        DataConditions.register(
            condition_id="condition.overheat",
            consumes_event_type=["telemetry.observed"],
            subject_type="machine",
            enter_when=lambda events: events,
            exit_when=lambda events: events,
        )
        DataConditions.reset()

    assert condition_registry.get_all_conditions() == []
    assert condition_registry.get_condition_ids() == []


def test_condition_engine_registry_source_has_no_table_entities():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEvents, TemporalEventRegistryManager

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())
    condition_registry = _condition_registry()

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=event_registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
            condition_registry=condition_registry,
        ),
    ):
        DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")

    metadata = event_registry.get_condition_engine_definition("static_conditions")
    assert metadata.condition_source == "registry"
    assert metadata.conditions_entity_id is None
    assert metadata.conditions_current_entity_id is None
    assert metadata.events_entity_id == "silver.events"
    assert entity_registry.get_entity_definition("silver.events") is not None
    assert entity_registry.get_entity_definition("silver.conditions") is None
    assert entity_registry.get_entity_definition("silver.conditions.current") is None

    pipe = pipe_registry.get_pipe_definition("temporal.condition.static_conditions")
    assert pipe.input_entity_ids == ["silver.events"]
    assert pipe.output_entity_id == "silver.events"
    assert callable(pipe.execute)


def test_condition_engine_rejects_invalid_condition_source():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import DataEvents, TemporalEventRegistryManager

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=event_registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
        ),
    ):
        with pytest.raises(ValueError, match="condition_source must be"):
            DataEvents.condition_engine(engineid="bogus", condition_source="both")

    assert event_registry.get_condition_engine_definition("bogus") is None


def test_condition_engine_registry_source_rejects_cycle_at_declaration_time():
    from kindling.data_entities import DataEntityManager
    from kindling.data_pipes import DataPipesManager
    from kindling_ext_temporal import (
        ConditionRule,
        ConditionValidationError,
        DataEvents,
        TemporalEventRegistryManager,
    )

    DataEvents.reset()
    event_registry = TemporalEventRegistryManager(_logger_provider())
    entity_registry = DataEntityManager()
    pipe_registry = DataPipesManager(_logger_provider())
    condition_registry = _condition_registry()
    # Neither rule is cyclic alone; each consumes the OTHER's produced
    # boundary event type, forming a 2-condition cycle in the registry's
    # current contents -- mirrors test_condition_validator_rejects_event_
    # type_cycles, but through the registry's own declaration-time check
    # (registry.py's condition_engine()) rather than TemporalConditionValidator
    # .validate() directly.
    condition_registry.register_condition(
        ConditionRule(
            condition_id="condition.first",
            consumes_event_type=["condition.second.entered"],
            subject_type="machine",
            parameters={"enter_when": lambda events: events, "exit_when": lambda events: events},
        )
    )
    condition_registry.register_condition(
        ConditionRule(
            condition_id="condition.second",
            consumes_event_type=["condition.first.entered"],
            subject_type="machine",
            parameters={"enter_when": lambda events: events, "exit_when": lambda events: events},
        )
    )

    with patch(
        "kindling.injection.GlobalInjector.get",
        side_effect=_temporal_service_get(
            event_registry=event_registry,
            entity_registry=entity_registry,
            pipe_registry=pipe_registry,
            condition_registry=condition_registry,
        ),
    ):
        with pytest.raises(ConditionValidationError, match="Conditions set is not ingestible"):
            DataEvents.condition_engine(engineid="static_conditions", condition_source="registry")

    # The rejected declaration must not have partially registered the engine.
    assert event_registry.get_condition_engine_definition("static_conditions") is None


def test_condition_engine_pipe_params_registry_source_omits_conditions_current():
    from kindling_ext_temporal import ConditionEngineMetadata, TemporalPipeTranslator

    metadata = ConditionEngineMetadata(
        engineid="static_conditions",
        events_entity_id="silver.events",
        condition_source="registry",
    )

    params = TemporalPipeTranslator.condition_engine_pipe_params(metadata)

    assert params["input_entity_ids"] == ["silver.events"]
    assert params["output_entity_id"] == "silver.events"


def test_condition_engine_pipe_params_table_source_requires_conditions_current_entity_id():
    """``ConditionEngineMetadata.conditions_current_entity_id`` defaults to
    ``None``; a table-sourced engine built without it must fail loudly here
    instead of producing an ``input_entity_ids`` entry of ``None`` that only
    crashes later, deep inside a ``.replace()`` call.
    """
    from kindling_ext_temporal import ConditionEngineMetadata, TemporalPipeTranslator

    metadata = ConditionEngineMetadata(
        engineid="static_conditions",
        events_entity_id="silver.events",
        condition_source="table",
    )

    with pytest.raises(
        ValueError,
        match="table-sourced condition engines require conditions_current_entity_id",
    ):
        TemporalPipeTranslator.condition_engine_pipe_params(metadata)


def test_condition_engine_execute_registry_source_calls_execute_rules_directly():
    from kindling_ext_temporal import (
        ConditionEngineMetadata,
        TemporalConditionRegistry,
        TemporalPipeTranslator,
    )

    metadata = ConditionEngineMetadata(
        engineid="static_conditions",
        events_entity_id="silver.events",
        condition_source="registry",
    )
    events_df = object()
    registry_rules = [object()]
    runner = MagicMock()
    runner.execute_rules.return_value = "boundary_events"

    def _get(dep):
        if dep is TemporalConditionRegistry:
            condition_registry = MagicMock()
            condition_registry.get_all_conditions.return_value = registry_rules
            return condition_registry
        raise AssertionError(f"Unexpected service request: {dep}")

    execute = TemporalPipeTranslator.condition_engine_execute(metadata)
    with (
        patch("kindling.injection.GlobalInjector.get", side_effect=_get),
        patch("kindling_ext_temporal.engine.ConditionEngineRunner", return_value=runner),
    ):
        # Deliberately no "silver_conditions_current" key -- a registry
        # engine must never look for a conditions-current input.
        result = execute(silver_events=events_df)

    assert result == "boundary_events"
    runner.execute_rules.assert_called_once_with(events_df, registry_rules)


class _LazyParseSession:
    """A session whose functions.expr never raises (Spark 4, classic and
    Connect, parse lazily) and whose analysis raises the given error."""

    def __init__(self, error=None):
        self.error = error

    def range(self, _n):
        session = self

        class _Frame:
            def select(self, *_columns):
                class _Projected:
                    @property
                    def schema(self):
                        if session.error is not None:
                            raise session.error
                        return "schema"

                return _Projected()

        return _Frame()


def _syntax_error():
    from pyspark.errors import ParseException

    return ParseException(message="[PARSE_SYNTAX_ERROR] Syntax error at or near 'not'.")


def _analysis_error():
    from pyspark.errors import AnalysisException

    return AnalysisException(message="[UNRESOLVED_COLUMN] payload cannot be resolved.")


class _WrappedParseError(Exception):
    def getErrorClass(self):
        return "PARSE_SYNTAX_ERROR"


@pytest.mark.parametrize(
    "error, invalid",
    [
        (None, False),
        (_syntax_error, True),
        (_WrappedParseError("wrapped"), True),
        (_analysis_error, False),  # unresolved column: not scoped to events yet
        (RuntimeError("Spark Connect RPC failed"), "unavailable"),  # no check ran
    ],
)
def test_expression_parser_forces_analysis_when_expr_parses_lazily(error, invalid):
    """Spark 4 defers parsing past functions.expr, so the parser must force
    analysis; only a parse error makes the expression invalid."""
    from kindling_ext_temporal.validation import ActiveSparkSqlExpressionParser

    failure = error() if callable(error) else error
    parser = ActiveSparkSqlExpressionParser(_LazyParseSession(failure))
    with patch("pyspark.sql.functions.expr", lambda expression: object()):
        if invalid == "unavailable":
            from kindling_ext_temporal.validation import ExpressionValidationUnavailable

            with pytest.raises(ExpressionValidationUnavailable):
                parser.parse("cast(payload['temperature'] as double) > 90")
        elif invalid:
            with pytest.raises(Exception):
                parser.parse("this is ! not (valid sql")
        else:
            parser.parse("cast(payload['temperature'] as double) > 90")


def test_validator_propagates_unavailable_validation_instead_of_rejecting():
    """A rule Spark could not check must fail validation loudly, not be
    turned into an InvalidCondition (and quarantined)."""
    from kindling_ext_temporal.validation import (
        ConditionRule,
        ExpressionValidationUnavailable,
        TemporalConditionValidator,
    )

    class _Unavailable:
        def parse(self, expression):
            raise ExpressionValidationUnavailable("session stopped")

    rule = ConditionRule(
        condition_id="condition.ok",
        consumes_event_type=["telemetry"],
        subject_type="machine",
        parameters={"enter_when": "true", "exit_when": "false"},
    )
    validator = TemporalConditionValidator(_Unavailable())
    with pytest.raises(ExpressionValidationUnavailable):
        validator._validate_rule(rule)


def test_expression_parser_without_a_session_is_unavailable_not_invalid(monkeypatch):
    """No session means no check ran: retryable failure, not a rejection."""
    from kindling_ext_temporal.validation import (
        ActiveSparkSqlExpressionParser,
        ExpressionValidationUnavailable,
    )

    monkeypatch.setattr("pyspark.sql.SparkSession.getActiveSession", staticmethod(lambda: None))
    with pytest.raises(ExpressionValidationUnavailable):
        ActiveSparkSqlExpressionParser().parse("true")
