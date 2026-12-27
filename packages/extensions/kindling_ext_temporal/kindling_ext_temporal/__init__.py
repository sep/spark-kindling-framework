"""Temporal event, condition, and episode primitives for Kindling."""

from .chain import (
    chain_episodes_pipe_id,
    chain_events_pipe_id,
    collapse_temporal_chain,
    declare_temporal_chain,
)
from .conditions import (
    ConditionsIngestionResult,
    ingest_conditions,
    validated_conditions_transform,
)
from .engine import ConditionEngineRunner, EpisodeRunner
from .entities import (
    SimpleTemporalEntityResolver,
    TemporalEntityResolver,
    condition_quarantine_schema,
    conditions_entity_schema,
    conditions_schema,
    episodes_schema,
    events_schema,
)
from .registry import (
    BaseEventMetadata,
    ConditionEngineMetadata,
    DataConditions,
    DataEpisodes,
    DataEvents,
    EpisodeMetadata,
    TemporalConditionRegistry,
    TemporalConditionRegistryManager,
    TemporalEpisodeRegistry,
    TemporalEpisodeRegistryManager,
    TemporalEventRegistry,
    TemporalEventRegistryManager,
)
from .streaming import (
    TemporalHandoffError,
    chain_stream_pipe_id,
    collapse_temporal_stream,
    declare_temporal_stream,
    handoff_temporal_stream_to_batch,
)
from .translation import TemporalPipeTranslator
from .validation import (
    ActiveSparkSqlExpressionParser,
    ConditionRule,
    ConditionValidationError,
    ConditionValidationReport,
    InvalidCondition,
    TemporalConditionValidator,
)

__all__ = [
    "ActiveSparkSqlExpressionParser",
    "BaseEventMetadata",
    "chain_episodes_pipe_id",
    "chain_events_pipe_id",
    "chain_stream_pipe_id",
    "collapse_temporal_chain",
    "collapse_temporal_stream",
    "conditions_entity_schema",
    "declare_temporal_chain",
    "declare_temporal_stream",
    "handoff_temporal_stream_to_batch",
    "ConditionEngineRunner",
    "ConditionEngineMetadata",
    "ConditionRule",
    "ConditionValidationError",
    "ConditionValidationReport",
    "ConditionsIngestionResult",
    "DataConditions",
    "DataEpisodes",
    "DataEvents",
    "EpisodeMetadata",
    "EpisodeRunner",
    "InvalidCondition",
    "SimpleTemporalEntityResolver",
    "TemporalConditionRegistry",
    "TemporalHandoffError",
    "TemporalConditionRegistryManager",
    "TemporalConditionValidator",
    "TemporalEntityResolver",
    "TemporalEpisodeRegistry",
    "TemporalEpisodeRegistryManager",
    "TemporalEventRegistry",
    "TemporalEventRegistryManager",
    "TemporalPipeTranslator",
    "condition_quarantine_schema",
    "conditions_schema",
    "episodes_schema",
    "events_schema",
    "ingest_conditions",
    "validated_conditions_transform",
]

__version__ = "0.14.4"


def _register_services():
    """Register extension services with Kindling's DI container."""
    from injector import singleton
    from kindling.injection import GlobalInjector

    injector = GlobalInjector.get_injector()
    injector.binder.bind(TemporalEventRegistry, to=TemporalEventRegistryManager, scope=singleton)
    injector.binder.bind(
        TemporalEpisodeRegistry, to=TemporalEpisodeRegistryManager, scope=singleton
    )
    injector.binder.bind(
        TemporalConditionRegistry, to=TemporalConditionRegistryManager, scope=singleton
    )


_register_services()
