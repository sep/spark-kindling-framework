"""Streaming driver for the temporal chain (Phase 1: data triggers).

``collapse_temporal_stream`` lowers the registered temporal declarations
into ONE streaming pipe, ``temporal.stream.<chainid>``, that owns both
temporal tables. Its stream reads only the base sources. Its sink is a
``foreachBatch`` callback (``TemporalStreamBatch``) that runs the same chain
computation the batch chain pipes run (``compute_chain_events`` /
``compute_chain_episodes``) over each micro-batch, then merges the events
and the episodes.

Everything the callback needs is resolved on the driver when the query
starts, into a frozen, picklable ``TemporalTriggerPlan``. Under Spark
Connect the callback runs in a worker process that never bootstrapped the
framework, so it must not touch the DI container; the plan is what makes
that possible, and it is also what makes the same code path work on classic
Spark.

Per micro-batch:

1. Split the batch into per-source frames (several driving entities are
   packed into one stream; see ``pack_sources``).
2. Pin the batch: the conditions base table version is looked up in, or
   recorded to, the batch manifest under the query's checkpoint, so every
   attempt at a batch uses the same rule set.
3. Read table rules at the pinned version and combine them with the
   registry rules captured in the plan.
4. Read prior episode state at the episodes table's current version.
5. Compute events against the slice's own horizon (no evaluation time:
   the engine falls back to the slice's max ``event_ts``), merge them into
   the events table, then compute and merge episodes from the same events
   and priors. Events are written first, so a replayed batch is idempotent.

Design: ``docs/proposals/temporal_streaming_driver.md``. Idle ticks and the
batch/stream cursor handoff are Phase 2.
"""

import functools
import hashlib
import logging
import sys
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from functools import reduce
from typing import Any, Dict, Iterable, List, Optional, Tuple

from kindling.data_pipes import DataPipesRegistry
from kindling.injection import GlobalInjector

from .chain import (
    DEFAULT_MAX_GENERATIONS,
    ChainDeclarations,
    _checkpoint,
    compute_chain_episodes,
    compute_chain_events,
    resolve_chain_declarations,
    validate_table_rules,
)
from .registry import TemporalConditionRegistry
from .translation import TemporalPipeTranslator, parse_bool_config

STREAM_PIPE_PREFIX = "temporal.stream."
SOURCE_COLUMN = "__source"
MANIFEST_DIR = "temporal_batches"

_LOG = logging.getLogger(__name__)


def chain_stream_pipe_id(chainid: str) -> str:
    return f"{STREAM_PIPE_PREFIX}{chainid}"


# --------------------------------------------------------------------------
# Source packing: several driving streams into one, and back
# --------------------------------------------------------------------------


def _packed_column(index: int, column: str) -> str:
    return f"__{index}__{column}"


def pack_sources(driving_entity_ids: List[str], frames: Dict[str, Any]):
    """Combine the driving streams into the one stream ``foreachBatch`` needs.

    One driving entity is returned as is. Several are each projected to
    ``__source = '<entity id>'`` plus their columns renamed
    ``__<n>__<column>`` (``n`` = the entity's position in
    ``driving_entity_ids``), then unioned with ``allowMissingColumns``.
    Prefixing keeps same-named columns with different types apart, and no
    JSON round trip is involved, so nested and decimal types survive.
    """
    if len(driving_entity_ids) == 1:
        return frames[driving_entity_ids[0]]

    from pyspark.sql import functions as F

    projections = [
        frames[entity_id].select(
            F.lit(entity_id).alias(SOURCE_COLUMN),
            *[
                F.col(f"`{column}`").alias(_packed_column(index, column))
                for column in frames[entity_id].columns
            ],
        )
        for index, entity_id in enumerate(driving_entity_ids)
    ]
    return reduce(
        lambda left, right: left.unionByName(right, allowMissingColumns=True), projections
    )


def split_sources(driving_entity_ids: Tuple[str, ...], batch_df) -> Dict[str, Any]:
    """Undo ``pack_sources`` for one bounded batch.

    Returns entity id -> frame with the source's original column names and
    types, holding only the sources that have rows in this batch. The
    column layout is read from the batch itself, so no schema has to travel
    in the plan.
    """
    if len(driving_entity_ids) == 1:
        return {} if batch_df.isEmpty() else {driving_entity_ids[0]: batch_df}

    from pyspark.sql import functions as F

    frames = {}
    for index, entity_id in enumerate(driving_entity_ids):
        prefix = f"__{index}__"
        columns = [column for column in batch_df.columns if column.startswith(prefix)]
        frame = batch_df.filter(F.col(SOURCE_COLUMN) == F.lit(entity_id)).select(
            *[F.col(f"`{column}`").alias(column[len(prefix) :]) for column in columns]
        )
        if not frame.isEmpty():
            frames[entity_id] = frame
    return frames


# --------------------------------------------------------------------------
# By-value pickling of user callables
# --------------------------------------------------------------------------

_INSTALLED_TOP_LEVEL = {"pyspark", "delta", "py4j", "builtins", "numpy", "pandas", "pyarrow"}


def _underlying_callables(func: Any) -> List[Any]:
    """``func`` itself, or what a ``functools.partial`` wraps.

    A partial reports ``functools`` as its module, so the app function it
    wraps (and any callable bound into its arguments) would otherwise be
    pickled by reference.
    """
    if not isinstance(func, functools.partial):
        return [func]
    found = _underlying_callables(func.func)
    for value in (*func.args, *func.keywords.values()):
        if callable(value):
            found.extend(_underlying_callables(value))
    return found


def _by_value_module(func: Any) -> Optional[Any]:
    """The module ``func`` should travel by value from, or None."""
    module_name = getattr(func, "__module__", None) or ""
    module = sys.modules.get(module_name)
    if module is None or module_name == "__main__":
        return None
    top_level = module_name.split(".")[0]
    if top_level.startswith("kindling") or top_level in _INSTALLED_TOP_LEVEL:
        return None
    if top_level in getattr(sys, "stdlib_module_names", ()):
        return None
    return module


@contextmanager
def callables_pickled_by_value(callables: Iterable[Any]):
    """Pickle the modules of user callables by value inside this context.

    cloudpickle pickles an importable module-level function by reference
    (module + name). A Spark Connect ``foreachBatch`` worker may not be able
    to import an app module (a notebook module, a module on the driver's
    path only), so the callback would fail to load there. Spark Connect
    serializes the callback inside ``DataStreamWriter.foreachBatch()``, so
    that call must run inside this context. Kindling, Spark and standard
    library modules are left by reference.
    """
    from pyspark import cloudpickle

    registered = []
    try:
        for func in callables:
            for underlying in _underlying_callables(func):
                module = _by_value_module(underlying)
                if module is None:
                    continue
                if module.__name__ in cloudpickle.list_registry_pickle_by_value():
                    continue
                cloudpickle.register_pickle_by_value(module)
                registered.append(module)
        yield
    finally:
        for module in registered:
            cloudpickle.unregister_pickle_by_value(module)


def _rule_callables(rules: Iterable[Any]) -> List[Any]:
    found = []
    for rule in rules:
        for value in (getattr(rule, "parameters", None) or {}).values():
            if callable(value):
                found.append(value)
    return found


def _callable_name(value: Any) -> str:
    return f"{getattr(value, '__module__', '')}.{getattr(value, '__qualname__', repr(value))}"


def registry_rules_digest(rules: Iterable[Any]) -> str:
    """A stable digest of registry rules, for diagnosing redeploys mid-batch."""
    parts = []
    for rule in sorted(rules, key=lambda r: r.condition_id):
        parameters = {
            key: _callable_name(value) if callable(value) else repr(value)
            for key, value in sorted((rule.parameters or {}).items())
        }
        parts.append(
            repr(
                (
                    rule.condition_id,
                    sorted(rule.consumes_event_type),
                    rule.subject_type,
                    parameters,
                    rule.enabled,
                )
            )
        )
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------
# The batch manifest: per-batch pins under the query's checkpoint
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class BatchManifest:
    """Per-batch pins, one small JSON directory per ``batch_id``.

    JSON files, not a Delta table: the manifest lives under the streaming
    checkpoint, and on Unity Catalog that location is often a volume, where
    Delta tables are not supported. Each batch writes its own directory once,
    so there is no concurrent writer to coordinate.
    """

    path: str

    def _batch_path(self, batch_id: int) -> str:
        return f"{self.path}/batch_id={int(batch_id)}"

    @staticmethod
    def _schema():
        from pyspark.sql.types import LongType, StringType, StructField, StructType

        return StructType(
            [
                StructField("batch_id", LongType(), False),
                StructField("conditions_version", LongType(), True),
                StructField("registry_rules_digest", StringType(), True),
            ]
        )

    def lookup(self, spark, batch_id: int) -> Optional[Any]:
        """The recorded row for ``batch_id``, or None on its first attempt."""
        from pyspark.errors import AnalysisException

        try:
            return spark.read.schema(self._schema()).json(self._batch_path(batch_id)).first()
        except AnalysisException:
            return None

    def record(self, spark, batch_id: int, conditions_version: Optional[int], digest: str) -> None:
        row = (int(batch_id), conditions_version, digest)
        (
            spark.createDataFrame([row], self._schema())
            .coalesce(1)
            .write.mode("overwrite")
            .json(self._batch_path(batch_id))
        )


# --------------------------------------------------------------------------
# The trigger plan and the per-batch callback
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class ConditionsReadPlan:
    """How the callback reads the conditions current view without DI.

    The current view is virtual (a filter over the SCD2 base table), so the
    plan carries the base table's reader and the current-row column.
    """

    base: Any
    is_current_column: str


@dataclass(frozen=True)
class TemporalTriggerPlan:
    """Everything one micro-batch needs, resolved on the driver at query start.

    Plain, picklable values only: declarations, rules, prepared merges and
    readers. No provider instance, no SparkSession, no DI service.
    """

    chainid: str
    driving_entity_ids: Tuple[str, ...]
    base_defs: Tuple[Any, ...]
    episode_defs: Tuple[Any, ...]
    registry_rules: Tuple[Any, ...]
    registry_rules_digest: str
    has_table_engine: bool
    has_registry_engine: bool
    conditions: Optional[ConditionsReadPlan]
    max_generations: int
    events_merge: Any
    episodes_merge: Optional[Any]
    episodes_read: Optional[Any]
    revise_persisted: bool
    manifest: BatchManifest

    def user_callables(self) -> List[Any]:
        transforms = [metadata.transform for metadata in self.base_defs if metadata.transform]
        return transforms + _rule_callables(self.registry_rules)


def _pin_conditions_version(plan: TemporalTriggerPlan, spark, batch_id: int) -> Optional[int]:
    """The conditions version every attempt at ``batch_id`` uses."""
    recorded = plan.manifest.lookup(spark, batch_id)
    if recorded is not None:
        if recorded["registry_rules_digest"] != plan.registry_rules_digest:
            _LOG.warning(
                "Temporal stream '%s': batch %s is retried with different registry "
                "rules than its first attempt (the app was redeployed); registry rules "
                "are code and cannot be pinned, so the retry uses the new ones",
                plan.chainid,
                batch_id,
            )
        return recorded["conditions_version"]
    version = plan.conditions.base.current_version(spark) if plan.conditions else None
    plan.manifest.record(spark, batch_id, version, plan.registry_rules_digest)
    return version


def run_trigger(plan: TemporalTriggerPlan, batch_df, batch_id: int) -> None:
    """Run the chain over one micro-batch and write events, then episodes."""
    from pyspark.sql import functions as F

    from .validation import combine_condition_rules

    spark = batch_df.sparkSession
    source_frames = split_sources(plan.driving_entity_ids, batch_df)
    if not source_frames:
        return

    table_rules: List[Any] = []
    if plan.conditions is not None:
        version = _pin_conditions_version(plan, spark, batch_id)
        conditions_df = plan.conditions.base.read(spark, version).filter(
            F.col(plan.conditions.is_current_column) == F.lit(True)
        )
        table_rules = validate_table_rules(conditions_df, spark)
    combined_rules = combine_condition_rules(
        table_rules,
        list(plan.registry_rules),
        has_table_engine=plan.has_table_engine,
        has_registry_engine=plan.has_registry_engine,
    )

    prior = None
    if plan.episodes_read is not None and plan.revise_persisted:
        # Pinned to the version current before this attempt writes anything,
        # so the events and the episodes computations see one prior state.
        prior = plan.episodes_read.read(spark, plan.episodes_read.current_version(spark))
    priors = {episode.episodeid: prior for episode in plan.episode_defs}

    events = _checkpoint(
        compute_chain_events(
            source_frames,
            driving_entity_ids=list(plan.driving_entity_ids),
            base_defs=list(plan.base_defs),
            episode_defs=list(plan.episode_defs),
            combined_rules=combined_rules,
            priors=priors,
            evaluation_time=None,
            max_generations=plan.max_generations,
        )
    )
    plan.events_merge(events)

    if plan.episode_defs:
        episodes = compute_chain_episodes(
            events, list(plan.episode_defs), priors=priors, evaluation_time=None
        )
        plan.episodes_merge(episodes)


@dataclass(frozen=True, eq=False)
class TemporalStreamBatch:
    """The ``foreachBatch`` callback: a plan plus the code that runs it."""

    plan: TemporalTriggerPlan

    def __call__(self, batch_df, batch_id) -> None:
        run_trigger(self.plan, batch_df, batch_id)

    @contextmanager
    def pickled_by_value(self):
        """Wrap ``foreachBatch()`` in this (``SimplePipeStreamStarter`` does)."""
        with ExitStack() as stack:
            stack.enter_context(callables_pickled_by_value(self.plan.user_callables()))
            for merge in (self.plan.events_merge, self.plan.episodes_merge):
                by_value = getattr(merge, "pickled_by_value", None)
                if callable(by_value):
                    stack.enter_context(by_value())
            yield


# --------------------------------------------------------------------------
# Driver side: building the plan, the pipe, and the collapse
# --------------------------------------------------------------------------


def _config(key: str, default: Any = None) -> Any:
    from kindling.spark_config import ConfigService

    try:
        return GlobalInjector.get(ConfigService).get(key, default)
    except Exception:  # noqa: BLE001 - no config service bound (bare tests)
        return default


def _provider_for(entity):
    from kindling.entity_provider_registry import EntityProviderRegistry

    return GlobalInjector.get(EntityProviderRegistry).get_provider_for_entity(entity)


def _registered_entity(chainid: str, entity) -> Any:
    """The registry's definition of a temporal output entity.

    The resolver's entity is only a default that ``ensure_entity`` registers
    when the app has not; the batch pipes and the streaming starter write
    through the registry's definition, so the stream's prepared handles must
    too (destination, provider, ``read_only``). A derived dataset is
    recomputed from its inputs, which a per-batch merge cannot do.
    """
    from kindling.data_entities import DataEntityRegistry, derived_config_from_tags

    registered = GlobalInjector.get(DataEntityRegistry).get_entity_definition(entity.entityid)
    resolved = registered if registered is not None else entity
    if derived_config_from_tags(resolved).enabled:
        raise TypeError(
            f"Temporal stream '{chainid}': entity '{resolved.entityid}' is a derived "
            "dataset (dataset.kind='derived') and cannot be a streaming sink"
        )
    return resolved


def _prepared_merge(chainid: str, entity) -> Any:
    from kindling.entity_provider import is_batch_merge_preparable

    provider = _provider_for(entity)
    if not is_batch_merge_preparable(provider):
        raise TypeError(
            f"Temporal stream '{chainid}': entity '{entity.entityid}' "
            f"(provider_type={(entity.tags or {}).get('provider_type')}) cannot be "
            "written from a streaming foreachBatch callback; the streaming driver "
            "supports Delta temporal entities only"
        )
    return provider.prepare_batch_merge(entity)


def _prepared_read(chainid: str, entity) -> Any:
    from kindling.entity_provider import is_batch_read_preparable

    provider = _provider_for(entity)
    if not is_batch_read_preparable(provider):
        raise TypeError(
            f"Temporal stream '{chainid}': entity '{entity.entityid}' "
            f"(provider_type={(entity.tags or {}).get('provider_type')}) cannot be "
            "read from a streaming foreachBatch callback; the streaming driver "
            "supports Delta temporal entities only"
        )
    return provider.prepare_batch_read(entity)


def _conditions_read_plan(chainid: str, conditions_current_id: str) -> ConditionsReadPlan:
    from kindling.data_entities import DataEntityRegistry, scd_config_from_tags

    entity_registry = GlobalInjector.get(DataEntityRegistry)
    current = entity_registry.get_entity_definition(conditions_current_id)
    base_id = (current.tags or {}).get("scd.companion_of") if current is not None else None
    base = entity_registry.get_entity_definition(base_id) if base_id else None
    if base is None:
        raise ValueError(
            f"Temporal stream '{chainid}': conditions view '{conditions_current_id}' "
            "does not resolve to an SCD2 base entity (scd.companion_of)"
        )
    return ConditionsReadPlan(
        base=_prepared_read(chainid, base),
        is_current_column=scd_config_from_tags(base).is_current_column,
    )


def build_trigger_plan(decl: ChainDeclarations, checkpoint_location: str) -> TemporalTriggerPlan:
    """Resolve the plan on the driver. Runs once, when the query starts."""
    chainid = decl.chainid
    evaluation_time = _config(TemporalPipeTranslator.EVALUATION_TIME_CONFIG_KEY)
    if evaluation_time not in (None, ""):
        raise ValueError(
            f"Temporal stream '{chainid}': "
            f"{TemporalPipeTranslator.EVALUATION_TIME_CONFIG_KEY} is set "
            f"({evaluation_time!r}). A fixed evaluation time would freeze synthetic "
            "expiry at one instant for the life of the query; unset it for the "
            "streaming driver."
        )

    registry_rules = (
        tuple(GlobalInjector.get(TemporalConditionRegistry).get_all_conditions())
        if decl.has_registry_engine
        else ()
    )
    max_generations = _config("kindling.temporal.max_generations", None)

    events_entity = _registered_entity(chainid, decl.events_entity)
    episodes_merge = episodes_read = None
    if decl.episode_defs:
        episodes_entity = _registered_entity(chainid, decl.episodes_entity)
        episodes_merge = _prepared_merge(chainid, episodes_entity)
        episodes_read = _prepared_read(chainid, episodes_entity)

    return TemporalTriggerPlan(
        chainid=chainid,
        driving_entity_ids=tuple(decl.driving_entity_ids),
        base_defs=tuple(decl.base_defs),
        episode_defs=tuple(decl.episode_defs),
        registry_rules=registry_rules,
        registry_rules_digest=registry_rules_digest(registry_rules),
        has_table_engine=decl.has_table_engine,
        has_registry_engine=decl.has_registry_engine,
        conditions=(
            _conditions_read_plan(chainid, decl.conditions_current_id)
            if decl.conditions_current_id is not None
            else None
        ),
        max_generations=(
            DEFAULT_MAX_GENERATIONS if max_generations is None else int(max_generations)
        ),
        events_merge=_prepared_merge(chainid, events_entity),
        episodes_merge=episodes_merge,
        episodes_read=episodes_read,
        revise_persisted=parse_bool_config(
            _config(TemporalPipeTranslator.PRIOR_STATE_CONFIG_KEY, True), default=True
        ),
        manifest=BatchManifest(f"{checkpoint_location}/{MANIFEST_DIR}"),
    )


def _stream_execute(decl: ChainDeclarations):
    """The stream pipe body: pack the driving streams into one."""

    def execute(**entity_dfs):
        frames = {}
        for entity_id in decl.driving_entity_ids:
            key = entity_id.replace(".", "_")
            if key not in entity_dfs:
                available = ", ".join(sorted(entity_dfs.keys()))
                raise ValueError(
                    f"Temporal stream '{decl.chainid}' expected input '{key}', got: {available}"
                )
            frames[entity_id] = entity_dfs[key]
        return pack_sources(list(decl.driving_entity_ids), frames)

    return execute


def _stream_sink_builder(decl: ChainDeclarations):
    def build(*, pipe, output_entity, checkpoint_location, options):
        return TemporalStreamBatch(build_trigger_plan(decl, checkpoint_location))

    return build


def declare_temporal_stream(chainid: str = "default") -> str:
    """Register ``temporal.stream.<chainid>`` and return its pipe id.

    Leaves every other pipe registered; ``collapse_temporal_stream`` is the
    one apps should call.
    """
    pipe_registry = GlobalInjector.get(DataPipesRegistry)
    decl = resolve_chain_declarations(chainid)
    events_entity = decl.events_entity

    input_entity_ids = list(decl.driving_entity_ids)
    if decl.conditions_current_id is not None:
        input_entity_ids.append(decl.conditions_current_id)
    tags = {
        "pipe_type": "temporal.chain_stream",
        "temporal.kind": "chain_stream",
        "temporal.lowering": "stream",
        "temporal.chain_id": chainid,
        "temporal.reads_prior_state": "true",
    }
    if decl.episodes_entity is not None:
        # The core PipeMetadata has one output; record the second for lineage.
        tags["temporal.writes"] = decl.episodes_entity.entityid

    pipe_id = chain_stream_pipe_id(chainid)
    pipe_registry.register_pipe(
        pipe_id,
        name=f"Temporal stream: {chainid}",
        execute=_stream_execute(decl),
        tags=tags,
        input_entity_ids=input_entity_ids,
        driving_entity_ids=list(decl.driving_entity_ids),
        output_entity_id=events_entity.entityid,
        output_type=(events_entity.tags or {}).get("provider_type", "delta"),
        use_watermark=False,
        stream_sink_builder=_stream_sink_builder(decl),
    )
    return pipe_id


def collapse_temporal_stream(chainid: str = "default") -> List[str]:
    """Lower the temporal declarations into the streaming pipe.

    Unregisters every per-declaration pipe (``temporal.lowering=declared``)
    and this chain's batch chain pipes (``temporal.lowering=chain``), so the
    stream pipe is the only writer of the temporal tables in this process,
    registers ``temporal.stream.<chainid>``, and returns every pipe id left
    in the registry. Pass the stream pipe id to ``run_streaming_app``.

    The batch chain must not run against the same tables while the stream
    runs, in this process or any other.
    """
    from .chain import _pipe_ids_tagged, _pipe_tags

    pipe_registry = GlobalInjector.get(DataPipesRegistry)
    superseded = _pipe_ids_tagged(pipe_registry, "declared") + [
        pipeid
        for pipeid in _pipe_ids_tagged(pipe_registry, "chain")
        if _pipe_tags(pipe_registry, pipeid).get("temporal.chain_id") == chainid
    ]

    declare_temporal_stream(chainid)

    for pipeid in superseded:
        pipe_registry.unregister_pipe(pipeid)

    return list(pipe_registry.get_pipe_ids())
