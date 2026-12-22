"""Unit tests for the temporal streaming driver's Spark-free pieces (#397)."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

EXTENSION_PACKAGE_ROOT = (
    Path(__file__).resolve().parents[2] / "packages" / "extensions" / "kindling_ext_temporal"
)


@pytest.fixture(autouse=True)
def _extension_package_on_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXTENSION_PACKAGE_ROOT))


def _rule(condition_id, **parameters):
    from kindling_ext_temporal import ConditionRule

    return ConditionRule(
        condition_id=condition_id,
        consumes_event_type=["telemetry.observed"],
        subject_type="machine",
        parameters=parameters,
    )


def test_stream_pipe_id():
    from kindling_ext_temporal import chain_stream_pipe_id

    assert chain_stream_pipe_id("plant") == "temporal.stream.plant"


def test_registry_rules_digest_is_order_independent_and_tracks_changes():
    from kindling_ext_temporal.streaming import registry_rules_digest

    def enter(df):
        return df

    a = _rule("condition.a", enter_when=enter, exit_when="false")
    b = _rule("condition.b", enter_when="x > 1", exit_when="x <= 1")

    assert registry_rules_digest([a, b]) == registry_rules_digest([b, a])
    assert registry_rules_digest([a, b]) != registry_rules_digest([a])
    changed = _rule("condition.b", enter_when="x > 2", exit_when="x <= 1")
    assert registry_rules_digest([a, b]) != registry_rules_digest([a, changed])


def test_by_value_registration_skips_framework_spark_stdlib_and_main():
    import json

    from kindling_ext_temporal.streaming import _by_value_module, pack_sources

    def in_main():
        pass

    in_main.__module__ = "__main__"

    assert _by_value_module(pack_sources) is None  # kindling_ext_temporal
    assert _by_value_module(json.dumps) is None  # stdlib
    assert _by_value_module(in_main) is None
    from pyspark.sql import functions as F

    assert _by_value_module(F.col) is None


def test_by_value_registration_covers_an_app_module_and_is_undone(tmp_path, monkeypatch):
    import importlib

    from kindling_ext_temporal.streaming import callables_pickled_by_value
    from pyspark import cloudpickle

    (tmp_path / "acme_rules_mod.py").write_text("def enter(df):\n    return df\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    module = importlib.import_module("acme_rules_mod")

    with callables_pickled_by_value([module.enter]):
        assert "acme_rules_mod" in cloudpickle.list_registry_pickle_by_value()
    assert "acme_rules_mod" not in cloudpickle.list_registry_pickle_by_value()


def test_by_value_registration_unwraps_partials(tmp_path, monkeypatch):
    import functools
    import importlib

    from kindling_ext_temporal.streaming import callables_pickled_by_value
    from pyspark import cloudpickle

    (tmp_path / "acme_partial_rules.py").write_text("def enter(df, threshold):\n    return df\n")
    (tmp_path / "acme_partial_helpers.py").write_text("def scale(x):\n    return x\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    rules = importlib.import_module("acme_partial_rules")
    helpers = importlib.import_module("acme_partial_helpers")
    predicate = functools.partial(
        functools.partial(rules.enter, threshold=1), transform=helpers.scale
    )

    with callables_pickled_by_value([predicate]):
        registered = cloudpickle.list_registry_pickle_by_value()
        assert "acme_partial_rules" in registered
        assert "acme_partial_helpers" in registered
    assert "acme_partial_rules" not in cloudpickle.list_registry_pickle_by_value()


def _plan_services(entity_registry, provider):
    from kindling.data_entities import DataEntityRegistry
    from kindling.entity_provider_registry import EntityProviderRegistry

    provider_registry = MagicMock(spec=EntityProviderRegistry)
    provider_registry.get_provider_for_entity.return_value = provider
    services = {DataEntityRegistry: entity_registry, EntityProviderRegistry: provider_registry}

    def _get(dep):
        if dep in services:
            return services[dep]
        raise KeyError(dep)  # no ConfigService: defaults apply

    return patch("kindling.injection.GlobalInjector.get", side_effect=_get)


def _declarations(events_entity, episodes_entity):
    from kindling_ext_temporal.chain import ChainDeclarations

    return ChainDeclarations(
        chainid="default",
        base_defs=[],
        episode_defs=[MagicMock(name="episode")],
        driving_entity_ids=["bronze.telemetry"],
        has_table_engine=False,
        has_registry_engine=False,
        events_entity=events_entity,
        episodes_entity=episodes_entity,
        conditions_current_id=None,
    )


def _register(registry, entityid, **tags):
    registry.register_entity(
        entityid,
        name=entityid.split(".")[-1],
        merge_columns=["id"],
        tags={"provider_type": "delta", **tags},
        schema=None,
        partition_columns=[],
    )
    return registry.get_entity_definition(entityid)


def _resolver_default(entityid):
    """What a resolver hands back: same id, its own default definition."""
    from kindling.data_entities import DataEntityManager

    return _register(DataEntityManager(), entityid, default="resolver")


def test_trigger_plan_prepares_the_registry_definitions_not_the_resolver_defaults():
    from kindling.data_entities import DataEntityManager
    from kindling.entity_provider_delta import DeltaEntityProvider
    from kindling_ext_temporal.streaming import build_trigger_plan

    registry = DataEntityManager()
    events = _register(registry, "silver.events", owner="app")
    episodes = _register(registry, "silver.episodes", owner="app")
    provider = MagicMock(spec=DeltaEntityProvider)
    decl = _declarations(_resolver_default("silver.events"), _resolver_default("silver.episodes"))

    with _plan_services(registry, provider):
        build_trigger_plan(decl, "/chk/temporal.stream.default")

    merged = [call.args[0] for call in provider.prepare_batch_merge.call_args_list]
    read = [call.args[0] for call in provider.prepare_batch_read.call_args_list]
    assert merged == [episodes, events]
    assert all(entity is not decl.events_entity for entity in merged)
    assert read == [episodes]


@pytest.mark.parametrize("derived_id", ["silver.events", "silver.episodes"])
def test_trigger_plan_rejects_a_derived_output_entity(derived_id):
    from kindling.data_entities import DataEntityManager
    from kindling.entity_provider_delta import DeltaEntityProvider
    from kindling_ext_temporal.streaming import build_trigger_plan

    registry = DataEntityManager()
    for entityid in ("silver.events", "silver.episodes"):
        tags = {"dataset.kind": "derived"} if entityid == derived_id else {}
        _register(registry, entityid, **tags)
    provider = MagicMock(spec=DeltaEntityProvider)
    decl = _declarations(_resolver_default("silver.events"), _resolver_default("silver.episodes"))

    with _plan_services(registry, provider), pytest.raises(TypeError, match="derived dataset"):
        build_trigger_plan(decl, "/chk/temporal.stream.default")
    provider.prepare_batch_merge.assert_not_called()


def test_single_source_is_not_packed():
    from kindling_ext_temporal.streaming import pack_sources

    frame = MagicMock(name="stream")
    assert pack_sources(["bronze.a"], {"bronze.a": frame}) is frame


def test_manifest_paths_are_per_batch():
    from kindling_ext_temporal.streaming import BatchManifest

    manifest = BatchManifest("/chk/temporal.stream.default/temporal_batches")
    assert manifest._batch_path(7) == "/chk/temporal.stream.default/temporal_batches/batch_id=7"


def test_collapse_temporal_stream_replaces_declared_and_this_chains_batch_pipes():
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
        collapse_temporal_stream,
        declare_temporal_chain,
    )

    def logger_provider():
        provider = MagicMock()
        provider.get_logger.return_value = MagicMock()
        return provider

    DataEvents.reset()
    DataEpisodes.reset()
    pipe_registry = DataPipesManager(logger_provider())
    services = {
        TemporalEntityResolver: SimpleTemporalEntityResolver(),
        TemporalEventRegistry: TemporalEventRegistryManager(logger_provider()),
        TemporalEpisodeRegistry: TemporalEpisodeRegistryManager(logger_provider()),
        DataEntityRegistry: DataEntityManager(),
        DataPipesRegistry: pipe_registry,
    }

    def get(dep):
        try:
            return services[dep]
        except KeyError as exc:
            raise AssertionError(f"Unexpected service request: {dep}") from exc

    with patch("kindling.injection.GlobalInjector.get", side_effect=get):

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

        DataEvents.condition_engine(engineid="default")
        DataEpisodes.episode(
            episodeid="episode.hot",
            start_event="condition.hot.entered",
            end_event="condition.hot.exited",
            subject_type="machine",
        )
        pipe_registry.register_pipe(
            "unrelated",
            name="unrelated",
            execute=lambda df: df,
            tags={},
            input_entity_ids=["bronze.telemetry"],
            output_entity_id="silver.other",
            output_type="delta",
        )
        declare_temporal_chain()

        remaining = collapse_temporal_stream()

    assert remaining == ["unrelated", "temporal.stream.default"]
    stream = pipe_registry.get_pipe_definition("temporal.stream.default")
    assert stream.tags["temporal.lowering"] == "stream"
    assert stream.tags["temporal.writes"] == "silver.episodes"
    assert stream.input_entity_ids == ["bronze.telemetry", "silver.conditions.current"]
    assert stream.driving_entity_ids == ["bronze.telemetry"]
    assert stream.output_entity_id == "silver.events"
    assert callable(stream.stream_sink_builder)
