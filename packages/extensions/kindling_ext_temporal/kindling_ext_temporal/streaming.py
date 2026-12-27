"""Streaming driver for the temporal chain.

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

1. Split the batch into per-source frames (several driving entities, and
   the tick source when ticks are on, are packed into one stream; see
   ``pack_sources``).
2. Pin the batch: the conditions base table version, and on a tick-only
   trigger the evaluation instant, are looked up in, or recorded to, the
   batch manifest under the query's checkpoint, so every attempt at a batch
   uses the same rule set and the same clock.
3. Read table rules at the pinned version and combine them with the
   registry rules captured in the plan.
4. Read prior episode state at the episodes table's current version.
5. Compute events, merge them into the events table, then compute and merge
   episodes from the same events and priors. Events are written first, so a
   replayed batch is idempotent. A data trigger evaluates against the
   slice's own horizon (the engine falls back to the slice's max
   ``event_ts``) and ignores any tick row. A tick-only trigger evaluates at
   its pinned wall-clock instant over an empty base stratum, which expires
   open episodes past their horizon, and writes only the episodes whose
   state changed.

Idle ticks (``kindling.temporal.streaming.tick.enabled``) add a
``rate-micro-batch`` source, so a trigger fires at the trigger interval
even when no data arrives. They are meant for processing-time triggers: an
``availableNow`` run gets one tick row per run.

Cursor handoff. A stream started with no checkpoint offsets starts each
driving source just after the batch chain's cursor on it, so switching from
batch to stream does not reprocess from the start; it refuses to start while
the batch episodes pipe lags the events table. After a stream stops,
``handoff_temporal_stream_to_batch`` writes the batch chain's cursors from
the checkpoint's last committed offsets.

Design: ``docs/proposals/temporal_streaming_driver.md``.
"""

import functools
import hashlib
import logging
import sys
import time
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import reduce
from typing import Any, Dict, Iterable, List, Optional, Tuple

from kindling.data_pipes import DataPipesRegistry
from kindling.injection import GlobalInjector

from .chain import (
    DEFAULT_MAX_GENERATIONS,
    ChainDeclarations,
    _checkpoint,
    chain_episodes_pipe_id,
    chain_events_pipe_id,
    compute_chain_episodes,
    compute_chain_events,
    resolve_chain_declarations,
    validate_table_rules,
)
from .registry import TemporalConditionRegistry
from .translation import TemporalPipeTranslator, parse_bool_config

STREAM_PIPE_PREFIX = "temporal.stream."
SOURCE_COLUMN = "__source"
TICK_SOURCE = "__tick"
MANIFEST_DIR = "temporal_batches"
TICK_ENABLED_CONFIG_KEY = "kindling.temporal.streaming.tick.enabled"
TICK_LATENESS_CONFIG_KEY = "kindling.temporal.streaming.tick.lateness_seconds"

_LOG = logging.getLogger(__name__)


def chain_stream_pipe_id(chainid: str) -> str:
    return f"{STREAM_PIPE_PREFIX}{chainid}"


# --------------------------------------------------------------------------
# Source packing: several driving streams into one, and back
# --------------------------------------------------------------------------


def _packed_column(index: int, column: str) -> str:
    return f"__{index}__{column}"


def pack_sources(driving_entity_ids: List[str], frames: Dict[str, Any], tick=None):
    """Combine the driving streams into the one stream ``foreachBatch`` needs.

    One driving entity with no tick source is returned as is. Otherwise each
    driving entity is projected to ``__source = '<entity id>'`` plus its
    columns renamed ``__<n>__<column>`` (``n`` = the entity's position in
    ``driving_entity_ids``), the tick stream (if any) to ``__source =
    '__tick'`` alone, and the projections are unioned with
    ``allowMissingColumns``. Prefixing keeps same-named columns with
    different types apart, and no JSON round trip is involved, so nested
    and decimal types survive.
    """
    if len(driving_entity_ids) == 1 and tick is None:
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
    if tick is not None:
        projections.append(tick.select(F.lit(TICK_SOURCE).alias(SOURCE_COLUMN)))
    return reduce(
        lambda left, right: left.unionByName(right, allowMissingColumns=True), projections
    )


def split_sources(
    driving_entity_ids: Tuple[str, ...], batch_df, packed: Optional[bool] = None
) -> Dict[str, Any]:
    """Undo ``pack_sources`` for one bounded batch.

    Returns entity id -> frame with the source's original column names and
    types, holding only the sources that have rows in this batch; tick rows
    are dropped. ``packed`` says whether ``pack_sources`` packed the stream
    (it does for several sources, or with a tick source); it defaults to
    "several sources". The column layout is read from the batch itself, so
    no schema has to travel in the plan.
    """
    if packed is None:
        packed = len(driving_entity_ids) > 1
    if not packed:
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


def has_tick_row(batch_df) -> bool:
    """Whether a packed batch carries a row from the tick source."""
    from pyspark.sql import functions as F

    if SOURCE_COLUMN not in batch_df.columns:
        return False
    return not batch_df.filter(F.col(SOURCE_COLUMN) == F.lit(TICK_SOURCE)).isEmpty()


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

    ``evaluation_epoch_seconds`` is the tick-only trigger's evaluation
    instant in whole seconds since the epoch (null on data triggers). An
    integer, not a timestamp, so it reads back as the same instant whatever
    the session or Python time zone.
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
                StructField("evaluation_epoch_seconds", LongType(), True),
            ]
        )

    def lookup(self, spark, batch_id: int) -> Optional[Any]:
        """The recorded row for ``batch_id``, or None on its first attempt."""
        from pyspark.errors import AnalysisException

        try:
            return spark.read.schema(self._schema()).json(self._batch_path(batch_id)).first()
        except AnalysisException:
            return None

    def record(
        self,
        spark,
        batch_id: int,
        conditions_version: Optional[int],
        digest: str,
        evaluation_epoch_seconds: Optional[int] = None,
    ) -> None:
        row = (int(batch_id), conditions_version, digest, evaluation_epoch_seconds)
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
    tick_enabled: bool = False
    tick_lateness_seconds: int = 0
    shortest_expiry_seconds: Optional[int] = None

    @property
    def packed(self) -> bool:
        """Whether the stream pipe packs its sources (see ``pack_sources``)."""
        return len(self.driving_entity_ids) > 1 or self.tick_enabled

    def user_callables(self) -> List[Any]:
        transforms = [metadata.transform for metadata in self.base_defs if metadata.transform]
        return transforms + _rule_callables(self.registry_rules)


def _wall_clock_now() -> datetime:
    return datetime.now(timezone.utc)


def _tick_evaluation_epoch_seconds(plan: TemporalTriggerPlan) -> int:
    """The tick-only trigger's evaluation instant: now minus lateness, in
    whole seconds, so the value pinned in the manifest is exactly the one
    the first attempt computes with."""
    instant = _wall_clock_now() - timedelta(seconds=plan.tick_lateness_seconds)
    return int(instant.timestamp())


def _pin_batch(
    plan: TemporalTriggerPlan, spark, batch_id: int, *, tick_only: bool
) -> Tuple[Optional[int], Optional[datetime]]:
    """The conditions version and evaluation instant every attempt at
    ``batch_id`` uses. The instant is None on a data trigger."""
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
        version = recorded["conditions_version"]
        epoch_seconds = recorded["evaluation_epoch_seconds"]
    else:
        version = plan.conditions.base.current_version(spark) if plan.conditions else None
        epoch_seconds = _tick_evaluation_epoch_seconds(plan) if tick_only else None
        plan.manifest.record(spark, batch_id, version, plan.registry_rules_digest, epoch_seconds)
    instant = (
        datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
        if epoch_seconds is not None
        else None
    )
    return version, instant


def _changed_episodes(episodes, prior):
    """The episode rows whose state differs from the persisted prior.

    On a tick-only trigger the engine re-emits every revisable episode, and
    one that is still open comes back unchanged apart from ``updated_at``.
    Merging those would rewrite every open episode on every tick.
    """
    from pyspark.sql import functions as F

    compared = ("status", "end_event_id", "end_time")
    prior_state = prior.select(
        "episode_id", *[F.col(column).alias(f"__prior_{column}") for column in compared]
    )
    unchanged = reduce(
        lambda left, right: left & right,
        [F.col(column).eqNullSafe(F.col(f"__prior_{column}")) for column in compared],
    )
    return (
        episodes.join(prior_state, on="episode_id", how="left")
        .filter(~unchanged)
        .drop(*[f"__prior_{column}" for column in compared])
    )


def run_trigger(plan: TemporalTriggerPlan, batch_df, batch_id: int) -> None:
    """Run the chain over one micro-batch and write events, then episodes."""
    from pyspark.sql import functions as F

    from .entities import events_schema
    from .validation import combine_condition_rules

    started = time.monotonic()
    spark = batch_df.sparkSession
    source_frames = split_sources(plan.driving_entity_ids, batch_df, packed=plan.packed)
    tick_only = not source_frames and plan.tick_enabled and has_tick_row(batch_df)
    if not source_frames and not tick_only:
        return
    if tick_only and not (
        plan.episode_defs and plan.episodes_read is not None and plan.revise_persisted
    ):
        # An expiry sweep runs over persisted open episodes; without them
        # there is nothing a tick can change.
        return

    version = evaluation_time = None
    if plan.conditions is not None or tick_only:
        version, evaluation_time = _pin_batch(plan, spark, batch_id, tick_only=tick_only)

    table_rules: List[Any] = []
    if plan.conditions is not None:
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
            evaluation_time=evaluation_time,
            max_generations=plan.max_generations,
            empty_stratum=spark.createDataFrame([], events_schema()) if tick_only else None,
        )
    )
    if tick_only and events.isEmpty():
        # Nothing expired: no determination event means no episode changed,
        # so skip both merges rather than commit two empty versions per tick.
        return
    plan.events_merge(events)

    if plan.episode_defs:
        episodes = compute_chain_episodes(
            events, list(plan.episode_defs), priors=priors, evaluation_time=evaluation_time
        )
        if tick_only:
            episodes = _changed_episodes(episodes, prior)
        plan.episodes_merge(episodes)

    _warn_if_slower_than_expiry(plan, batch_id, time.monotonic() - started)


def _warn_if_slower_than_expiry(plan: TemporalTriggerPlan, batch_id: int, seconds: float) -> None:
    """A real end that is in flight waits at least one batch before the
    driver sees it, so an expiry window shorter than a batch expires
    episodes whose end is already on its way."""
    if plan.shortest_expiry_seconds is not None and seconds > plan.shortest_expiry_seconds:
        _LOG.warning(
            "Temporal stream '%s': batch %s took %.0f s, longer than the shortest "
            "expires_after_seconds (%s s) among the chain's episodes. In-flight real "
            "ends can arrive after their episode expired, costing an .expired and a "
            "corrective .closed event each; lengthen the expiry or speed up batches.",
            plan.chainid,
            batch_id,
            seconds,
            plan.shortest_expiry_seconds,
        )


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


def _tick_enabled() -> bool:
    return parse_bool_config(_config(TICK_ENABLED_CONFIG_KEY, False), default=False)


def _tick_lateness_seconds(chainid: str) -> int:
    value = _config(TICK_LATENESS_CONFIG_KEY, 0)
    try:
        seconds = int(value)
    except (TypeError, ValueError):
        seconds = -1
    if seconds < 0:
        raise ValueError(
            f"Temporal stream '{chainid}': {TICK_LATENESS_CONFIG_KEY} must be a "
            f"non-negative whole number of seconds, got {value!r}"
        )
    return seconds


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
    expiries = [
        episode.expires_after_seconds
        for episode in decl.episode_defs
        if episode.expires_after_seconds is not None
    ]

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
        tick_enabled=_tick_enabled(),
        tick_lateness_seconds=_tick_lateness_seconds(chainid),
        shortest_expiry_seconds=min(expiries) if expiries else None,
    )


def _tick_stream(spark):
    """One row per micro-batch, so a trigger fires with no data. Its
    timestamp is not used: it advances per batch, not per second."""
    return spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 1).load()


def _stream_execute(decl: ChainDeclarations):
    """The stream pipe body: pack the driving streams, and the tick source
    when ticks are on, into one."""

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
        tick = None
        if _tick_enabled():
            tick = _tick_stream(frames[decl.driving_entity_ids[0]].sparkSession)
        return pack_sources(list(decl.driving_entity_ids), frames, tick=tick)

    return execute


def _stream_sink_builder(decl: ChainDeclarations):
    def build(*, pipe, output_entity, checkpoint_location, options):
        return TemporalStreamBatch(build_trigger_plan(decl, checkpoint_location))

    return build


# --------------------------------------------------------------------------
# Batch <-> stream cursor handoff (driver only)
# --------------------------------------------------------------------------


class TemporalHandoffError(RuntimeError):
    """A batch/stream handoff would lose work; the message says what to run."""


def _spark():
    from kindling.spark_session import get_or_create_spark_session

    return get_or_create_spark_session()


def _watermarks():
    from kindling.watermarking import WatermarkService

    return GlobalInjector.get(WatermarkService)


def _driving_entity(entity_id: str) -> Any:
    from kindling.data_entities import DataEntityRegistry

    return GlobalInjector.get(DataEntityRegistry).get_entity_definition(entity_id)


def _stream_cursor_provider(chainid: str, entity) -> Any:
    """The entity's provider when it translates cursors and stream offsets,
    else None (the source starts or resumes from its default position)."""
    from kindling.entity_provider import supports_stream_cursors

    provider = _provider_for(entity)
    if supports_stream_cursors(provider):
        return provider
    _LOG.warning(
        "Temporal stream '%s': the provider of '%s' cannot translate between "
        "batch cursors and stream offsets; it is not handed off.",
        chainid,
        entity.entityid,
    )
    return None


def _batch_episodes_lag(decl: ChainDeclarations, watermarks) -> bool:
    """True when the batch episodes pipe has not read every events row."""
    from kindling.entity_provider import IncrementalReadableEntityProvider

    if not decl.episode_defs:
        return False
    events_entity = _registered_entity(decl.chainid, decl.events_entity)
    provider = _provider_for(events_entity)
    if not isinstance(provider, IncrementalReadableEntityProvider):
        return False
    cursor = watermarks.get_cursor(events_entity.entityid, chain_episodes_pipe_id(decl.chainid))
    # Lazy: builds the unread slice without reading it.
    pending, _ = provider.read_entity_changes(events_entity, cursor)
    return pending is not None


def stream_start_options(
    decl: ChainDeclarations, checkpoint_location: str, driving_entity_ids: List[str]
) -> Dict[str, Dict[str, Any]]:
    """Batch -> stream: where each driving stream starts.

    Only for a fresh query (no checkpoint offsets): an existing checkpoint
    resumes from its own offsets. Each driving source with a batch chain
    cursor starts just after it; one without starts from its full snapshot.
    The stream folds only its own micro-batches' events into episodes, so
    it refuses to start while the batch episodes pipe has unread events.
    """
    from kindling.pipe_streaming import read_checkpoint_offsets

    if not read_checkpoint_offsets(_spark(), checkpoint_location).is_new_query:
        return {}
    watermarks = _watermarks()
    events_reader = chain_events_pipe_id(decl.chainid)
    options: Dict[str, Dict[str, Any]] = {}
    handed_off = False
    for entity_id in driving_entity_ids:
        cursor = watermarks.get_cursor(entity_id, events_reader)
        if cursor is None:
            continue
        handed_off = True
        entity = _driving_entity(entity_id)
        provider = _stream_cursor_provider(decl.chainid, entity)
        if provider is None:
            continue
        start = provider.stream_options_after_cursor(entity, cursor)
        if start:
            options[entity_id] = dict(start)
        else:
            _LOG.warning(
                "Temporal stream '%s': cannot start '%s' after batch cursor %s; "
                "it starts from its full snapshot.",
                decl.chainid,
                entity_id,
                cursor,
            )
    if handed_off and _batch_episodes_lag(decl, watermarks):
        raise TemporalHandoffError(
            f"Temporal stream '{decl.chainid}': the batch episodes pipe "
            f"'{chain_episodes_pipe_id(decl.chainid)}' has not read every row of "
            f"'{decl.events_entity.entityid}'. Run the batch chain to completion "
            "before starting the stream; the stream folds only its own events "
            "into episodes."
        )
    return options


def _stream_read_options_builder(decl: ChainDeclarations):
    def build(*, pipe, checkpoint_location, driving_entity_ids):
        return stream_start_options(decl, checkpoint_location, driving_entity_ids)

    return build


def handoff_temporal_stream_to_batch(
    chainid: str = "default", *, base_checkpoint_path: Optional[str] = None
) -> Dict[str, Dict[str, str]]:
    """Stream -> batch: write the batch chain's cursors from a stopped stream.

    Call on the driver after the ``temporal.stream.<chainid>`` query has
    stopped, and before the batch chain runs. Reads the checkpoint at
    ``<base>/temporal.stream.<chainid>``, where ``<base>`` is
    ``base_checkpoint_path`` or ``kindling.storage.checkpoint_root`` (the
    starter's rule). Writes:

    - each driving source's cursor for the batch events pipe: the last
      version the stream fully consumed. A version the stream stopped
      partway through is re-read; a source still in its initial snapshot
      gets no cursor (any older cursor stays, which only re-reads);
    - the batch episodes pipe's cursor on the events table: its current
      version, because every committed micro-batch folded its own events.

    Refuses when the checkpoint has a micro-batch that started but did not
    commit: it may have merged events without episodes. Restart the stream
    (an ``availableNow`` run drains it), stop it, and hand off again.

    Returns ``{reader pipe id: {source entity id: cursor}}`` for every
    cursor written; empty when the stream never ran.

    To go back to streaming from the batch position later, start the stream
    with a new checkpoint: an existing one resumes from its own offsets.
    """
    from kindling.pipe_streaming import read_checkpoint_offsets

    base = base_checkpoint_path or _config("kindling.storage.checkpoint_root")
    if not base:
        raise ValueError(
            "Missing streaming checkpoint root. Set kindling.storage.checkpoint_root "
            "or pass base_checkpoint_path."
        )
    checkpoint_location = f"{base}/{chain_stream_pipe_id(chainid)}"
    decl = resolve_chain_declarations(chainid)
    offsets = read_checkpoint_offsets(_spark(), checkpoint_location)
    if offsets.is_new_query:
        _LOG.info(
            "Temporal stream '%s': no offsets at %s; nothing to hand off.",
            chainid,
            checkpoint_location,
        )
        return {}
    if offsets.has_uncommitted_batch:
        raise TemporalHandoffError(
            f"Temporal stream '{chainid}': micro-batch {offsets.planned_batch_id} "
            f"started but did not commit (last committed: {offsets.committed_batch_id}), "
            "so it may have merged events without episodes. Restart the stream "
            "(an availableNow run finishes it), stop it, and hand off again."
        )

    watermarks = _watermarks()
    execution_id = str(uuid.uuid4())
    written: Dict[str, Dict[str, str]] = {}

    events_reader = chain_events_pipe_id(chainid)
    for entity_id in decl.driving_entity_ids:
        entity = _driving_entity(entity_id)
        provider = _stream_cursor_provider(chainid, entity)
        if provider is None:
            continue
        cursor = provider.cursor_from_stream_offsets(entity, offsets.source_offsets)
        if cursor is None:
            _LOG.warning(
                "Temporal stream '%s': no fully consumed version of '%s' in batch %s "
                "(initial snapshot unfinished, or its offset is missing); the batch "
                "events pipe keeps its current cursor.",
                chainid,
                entity_id,
                offsets.committed_batch_id,
            )
            continue
        watermarks.save_cursor(entity_id, events_reader, cursor, execution_id)
        written.setdefault(events_reader, {})[entity_id] = cursor

    if decl.episode_defs:
        events_entity = _registered_entity(chainid, decl.events_entity)
        # A full-table read's cursor: the events table's current version.
        _, events_cursor = _provider_for(events_entity).read_entity_changes(events_entity, None)
        if events_cursor is not None:
            episodes_reader = chain_episodes_pipe_id(chainid)
            watermarks.save_cursor(
                events_entity.entityid, episodes_reader, events_cursor, execution_id
            )
            written.setdefault(episodes_reader, {})[events_entity.entityid] = events_cursor

    _LOG.info("Temporal stream '%s': handed off to batch: %s", chainid, written)
    return written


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
        stream_read_options_builder=_stream_read_options_builder(decl),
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
