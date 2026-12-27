"""Chained lowering: the temporal graph as two ordinary Kindling pipes.

The per-declaration lowering (translation.py) registers N pipes that
communicate by round-tripping through the shared events table — the
condition engine and determination pipes read AND write ``silver.events``
(self-reads), and every base-event pipe writes it too (multi-writer). That
shape forces one scheduled run per generation hop, couples pipes through
persisted state mid-run, and cannot be declared on engines that require an
acyclic single-writer dataset graph (Lakeflow/SDP).

``declare_temporal_chain`` lowers the SAME registered declarations into two
composite pipes that any Kindling execution engine can run as-is:

``temporal.chain.events.<chainid>``
    inputs: the base events' driving entities (each watermarked
    independently) and the conditions current view. Sole writer of the events
    entity. Its body
    computes base envelopes, then loops: condition boundary passes over the
    newest stratum, episode-determination events over the accumulated
    union (prior episode state via the existing engine-owned read) — until
    quiescence or ``kindling.temporal.max_generations``. Higher-order
    conditions (consuming determination events) therefore converge in ONE
    run instead of one run per generation.

``temporal.chain.episodes.<chainid>``
    input: the events entity (watermarked — its slice is exactly the strata
    the events pipe just persisted). Sole writer of the episodes entity.
    Pairs boundaries per episode declaration against prior state and merges
    by ``episode_id``.

Determination events and episode rows both derive from the same persisted
events slice and the same pre-revision prior state, so the
revision-ordering compensation (``reconstruct_batch_closed``) is
structurally unnecessary here, and the chain turns it off. A re-run of a
slice whose episodes write already landed (a failure before the cursor
save, or a streaming micro-batch retried after its episodes merge) sees the
revision in its priors: an episode closed by a real end in that slice is
terminal, so the re-run emits nothing for it, and its determination event
is already persisted because events are written first.

Declaration-only apps call this AFTER all ``DataEvents``/``DataEpisodes``
declarations; the per-declaration pipes stay registered and independently
executable — the chain is an alternative lowering over the same metadata,
not a replacement.

``collapse_temporal_chain`` (below) is the one apps should reach for in
practice: it does everything ``declare_temporal_chain`` does, then also
unregisters the per-declaration pipes the chain supersedes, so a run over
"every registered pipe" doesn't execute both lowerings at once. It runs
automatically before every ``run_datapipes`` call that touches a
per-declaration temporal pipe — see ``kindling.temporal.autocollapse`` —
so most apps never need to call either function directly; keep
``declare_temporal_chain`` around when you deliberately want both
lowerings registered side by side (e.g. inspecting one hop in isolation).

Base events may read from any number of input entities. Each source is
watermarked independently, and the chain body projects each base event's
envelope from its own source frame before unioning the base stratum.
"""

import threading
from dataclasses import dataclass
from functools import reduce
from typing import Any, Dict, List, Optional

from kindling.data_entities import DataEntityRegistry
from kindling.data_pipes import DataPipesRegistry
from kindling.injection import GlobalInjector

from .entities import TemporalEntityResolver
from .registry import (
    TemporalConditionRegistry,
    TemporalEpisodeRegistry,
    TemporalEventRegistry,
)
from .translation import TemporalPipeTranslator, parse_bool_config

CHAIN_EVENTS_PIPE_PREFIX = "temporal.chain.events."
CHAIN_EPISODES_PIPE_PREFIX = "temporal.chain.episodes."
DEFAULT_MAX_GENERATIONS = 10
DEFAULT_AUTOCOLLAPSE = True


def chain_events_pipe_id(chainid: str) -> str:
    return f"{CHAIN_EVENTS_PIPE_PREFIX}{chainid}"


def chain_episodes_pipe_id(chainid: str) -> str:
    return f"{CHAIN_EPISODES_PIPE_PREFIX}{chainid}"


_CONSTRAINT_PROPAGATION = "spark.sql.constraintPropagation.enabled"
_CHECKPOINT_CONF_LOCK = threading.Lock()


def _checkpoint(df):
    """Materialize a stratum so multi-consumer reuse doesn't recompute it.

    ``localCheckpoint`` also truncates lineage, keeping plans bounded as
    generations stack; executor-local storage is job-scoped so nothing
    needs explicit cleanup.

    Constraint propagation is off for the checkpoint call only (#411). A
    checkpoint's ``LogicalRDD`` carries its origin plan's constraints, and
    Spark (3.5 and 4.0) can rewrite them onto the new output with attribute
    references the checkpoint does not output. The next ``Union`` over such
    a stratum then fails in ``rewriteConstraints`` with ``key not found``.
    With propagation off while the checkpoint is taken it carries none; it
    is back on for everything downstream, merges included. The lock keeps
    concurrent checkpoints from restoring each other's value.
    """
    if not hasattr(df, "localCheckpoint"):  # pragma: no cover - exotic runtimes
        return df.persist()
    conf = df.sparkSession.conf
    with _CHECKPOINT_CONF_LOCK:
        previous = conf.get(_CONSTRAINT_PROPAGATION, "true")
        conf.set(_CONSTRAINT_PROPAGATION, "false")
        try:
            return df.localCheckpoint(eager=True)
        finally:
            conf.set(_CONSTRAINT_PROPAGATION, previous)


def _union(frames):
    return reduce(lambda left, right: left.unionByName(right), frames)


def _resolve_max_generations(entity_dfs: Dict[str, Any]) -> int:
    if "temporal_max_generations" in entity_dfs:
        return int(entity_dfs["temporal_max_generations"])
    try:
        from kindling.spark_config import ConfigService

        value = GlobalInjector.get(ConfigService).get("kindling.temporal.max_generations", None)
    except Exception:  # noqa: BLE001 - config service unavailable in bare tests
        return DEFAULT_MAX_GENERATIONS
    if value is None:
        return DEFAULT_MAX_GENERATIONS
    # A malformed value must be loud, not silently reverted to the default.
    return int(value)


def _resolve_source_frames(chainid, driving_entity_ids, entity_dfs):
    """Map each driving entity id to its non-empty frame for this run."""
    source_frames = {}
    for entity_id in driving_entity_ids:
        driving_key = entity_id.replace(".", "_")
        try:
            frame = entity_dfs[driving_key]
        except KeyError as exc:
            available = ", ".join(sorted(entity_dfs.keys()))
            raise ValueError(
                f"Temporal events chain expected input '{driving_key}', got: {available}"
            ) from exc
        # Phase-1 convention: an empty watermarked read arrives as None and
        # contributes no envelopes. Scheduled runs skip before executing
        # when every driving read is empty.
        if frame is not None:
            source_frames[entity_id] = frame

    if not source_frames:
        raise ValueError(
            f"Temporal chain '{chainid}': every driving input "
            f"({', '.join(driving_entity_ids)}) read empty; the chain has "
            "no base events to compute. A scheduled run skips this pipe "
            "instead of executing it."
        )
    return source_frames


def validate_table_rules(conditions_df, spark) -> List[Any]:
    """Validate a conditions table's current rows; return the valid rules.

    Pure: the rows are collected from ``conditions_df`` and expressions are
    parsed through ``spark``. Invalid rows raise, as in every lowering.
    """
    from .validation import ActiveSparkSqlExpressionParser, TemporalConditionValidator

    validator = TemporalConditionValidator(expression_parser=ActiveSparkSqlExpressionParser(spark))
    return validator.validate_or_raise(conditions_df.collect()).valid_rules


def compute_chain_events(
    source_frames: Dict[str, Any],
    *,
    driving_entity_ids: List[str],
    base_defs: List[Any],
    episode_defs: List[Any],
    combined_rules: List[Any],
    priors: Dict[str, Any],
    evaluation_time: Any,
    max_generations: int,
    empty_stratum: Any = None,
):
    """The events chain computation over one bounded slice, with no DI.

    Shared by the batch events chain pipe and the streaming driver's
    ``foreachBatch`` callback, so "one engine, two drivers" holds in code.
    Everything that needs the DI container, config or an entity read is
    resolved by the caller and passed in:

    ``source_frames``
        driving entity id → non-empty bounded frame for this slice (empty
        sources are absent).
    ``combined_rules``
        table and registry condition rules after ``combine_condition_rules``.
    ``priors``
        episode id → persisted episode state before this slice (or ``None``).
        The episodes computation must get the same mapping, so determination
        events and episode rows derive from one pre-revision state.
    ``evaluation_time``
        explicit evaluation instant, or ``None`` for the slice's max
        ``event_ts``.
    ``empty_stratum``
        an empty frame with the events schema, used as the base stratum when
        ``source_frames`` is empty. The streaming driver passes it on an
        idle tick, where only the determination pass over the priors runs:
        that pass is the expiry sweep.

    Computes base envelopes, then loops condition boundary passes over the
    newest stratum and determination events over the accumulated union
    until quiescence or ``max_generations``. Returns the new events,
    deduplicated by ``event_id``.
    """
    from .engine import ConditionEngineRunner, EpisodeRunner

    ordered_defs = sorted(
        (metadata for metadata in base_defs if metadata.input_entity_id in source_frames),
        key=lambda metadata: driving_entity_ids.index(metadata.input_entity_id),
    )

    envelopes = [
        TemporalPipeTranslator.select_event_envelope(
            (
                metadata.transform(source_frames[metadata.input_entity_id])
                if metadata.transform
                else source_frames[metadata.input_entity_id]
            ),
            metadata,
        )
        for metadata in ordered_defs
    ]
    if envelopes:
        stratum = _checkpoint(_union(envelopes))
    elif empty_stratum is not None:
        stratum = empty_stratum
    else:
        raise ValueError(
            "compute_chain_events needs at least one source frame, or an "
            "empty_stratum for a trigger with no source rows"
        )

    engine = ConditionEngineRunner()
    episode_runner = EpisodeRunner()
    accumulated = stratum
    for _ in range(max_generations):
        fresh: List[Any] = []

        if combined_rules:
            boundaries = _checkpoint(engine.execute_rules(stratum, combined_rules))
            if not boundaries.isEmpty():
                accumulated = accumulated.unionByName(boundaries)
                fresh.append(boundaries)

        if episode_defs:
            determinations = _union(
                [
                    episode_runner.execute_determination_events(
                        accumulated,
                        episode,
                        evaluation_time=evaluation_time,
                        existing_episodes_df=priors[episode.episodeid],
                        # Priors are pre-revision here (see the module
                        # docstring), so there is no batch-closed episode
                        # to reconstruct.
                        reconstruct_batch_closed=False,
                    )
                    for episode in episode_defs
                ]
            )
            new_determinations = _checkpoint(
                determinations.join(accumulated.select("event_id"), on="event_id", how="left_anti")
            )
            if not new_determinations.isEmpty():
                accumulated = accumulated.unionByName(new_determinations)
                fresh.append(new_determinations)

        if not fresh:
            break
        stratum = _union(fresh)

    return accumulated.dropDuplicates(["event_id"])


def compute_chain_episodes(
    events_df,
    episode_defs: List[Any],
    *,
    priors: Dict[str, Any],
    evaluation_time: Any,
):
    """The episodes chain computation over one events slice, with no DI.

    Pairs every episode declaration against ``events_df`` and its prior
    state from ``priors`` (episode id → persisted state or ``None``), and
    returns one frame to merge by ``episode_id``. Shared by the batch
    episodes chain pipe and the streaming driver.
    """
    from .engine import EpisodeRunner

    runner = EpisodeRunner()
    return _union(
        [
            runner.execute(
                events_df,
                episode,
                evaluation_time=evaluation_time,
                existing_episodes_df=priors[episode.episodeid],
            )
            for episode in episode_defs
        ]
    )


def _chain_events_execute(
    chainid,
    driving_entity_ids,
    conditions_current_id,
    base_defs,
    episode_defs,
    *,
    has_table_engine,
    has_registry_engine,
):
    """Build the events-chain body: resolve inputs, then compute.

    The body resolves everything DI-dependent (evaluation time, table and
    registry rules, prior episode state, ``max_generations``) and hands it
    to ``compute_chain_events``.

    ``chainid`` identifies the chain in generated pipe ids and diagnostics.
    ``driving_entity_ids`` is the ordered base-event source list; each source
    is watermarked independently and may be skipped when its read is empty.

    ``conditions_current_id`` is ``None`` for a purely-registry chain (at
    least one condition engine declared, none of them table-sourced) — the
    conditions entity is never read at all in that case. A chain with zero
    declared condition engines still receives a real
    ``conditions_current_id`` (pre-existing behavior, left untouched — that
    edge case isn't part of this feature), so gating the table read on
    ``conditions_current_id is not None`` (rather than on
    ``has_table_engine``) is what keeps it unchanged.

    ``has_table_engine``/``has_registry_engine`` reflect which kinds of
    condition engine are actually declared for this chain; they gate
    whether registry rules are pulled in and whether the cross-source cycle
    check below runs.
    """

    def execute(**entity_dfs):
        source_frames = _resolve_source_frames(chainid, driving_entity_ids, entity_dfs)

        from .validation import combine_condition_rules

        evaluation_time = TemporalPipeTranslator.resolve_evaluation_time(entity_dfs)

        table_rules: List[Any] = []
        if conditions_current_id is not None:
            conditions_key = conditions_current_id.replace(".", "_")
            try:
                conditions_df = entity_dfs[conditions_key]
            except KeyError as exc:
                available = ", ".join(sorted(entity_dfs.keys()))
                raise ValueError(
                    f"Temporal events chain expected input '{conditions_key}', got: {available}"
                ) from exc
            # Driving frames are read through one Spark session for a pipe run.
            table_rules = validate_table_rules(
                conditions_df, next(iter(source_frames.values())).sparkSession
            )

        registry_rules = (
            GlobalInjector.get(TemporalConditionRegistry).get_all_conditions()
            if has_registry_engine
            else []
        )
        # Shared with the Lakeflow stratified lowering: cross-source
        # condition_id collisions and cross-source cycles are checked in one
        # place so the two lowerings cannot diverge on which rules run.
        combined_rules = combine_condition_rules(
            table_rules,
            registry_rules,
            has_table_engine=has_table_engine,
            has_registry_engine=has_registry_engine,
        )

        # Prior episode state is resolved ONCE, before anything persists —
        # both this pipe's determination events and (later) the episodes
        # pipe see the same pre-revision state.
        priors = {
            episode.episodeid: TemporalPipeTranslator.resolve_prior_episodes(entity_dfs, episode)
            for episode in episode_defs
        }

        return compute_chain_events(
            source_frames,
            driving_entity_ids=driving_entity_ids,
            base_defs=base_defs,
            episode_defs=episode_defs,
            combined_rules=combined_rules,
            priors=priors,
            evaluation_time=evaluation_time,
            max_generations=_resolve_max_generations(entity_dfs),
        )

    return execute


def _chain_episodes_execute(events_entity_id, episode_defs):
    """Build the episodes body: resolve inputs, then pair every declaration."""

    def execute(**entity_dfs):
        events_key = events_entity_id.replace(".", "_")
        try:
            events_df = entity_dfs[events_key]
        except KeyError as exc:
            available = ", ".join(sorted(entity_dfs.keys()))
            raise ValueError(
                f"Temporal episodes chain expected input '{events_key}', got: {available}"
            ) from exc

        evaluation_time = TemporalPipeTranslator.resolve_evaluation_time(entity_dfs)
        priors = {
            episode.episodeid: TemporalPipeTranslator.resolve_prior_episodes(entity_dfs, episode)
            for episode in episode_defs
        }
        return compute_chain_episodes(
            events_df, episode_defs, priors=priors, evaluation_time=evaluation_time
        )

    return execute


@dataclass(frozen=True)
class ChainDeclarations:
    """A chain's registered declarations, resolved once for any lowering."""

    chainid: str
    base_defs: List[Any]
    episode_defs: List[Any]
    driving_entity_ids: List[str]
    has_table_engine: bool
    has_registry_engine: bool
    events_entity: Any
    episodes_entity: Any
    conditions_current_id: Optional[str]


def resolve_chain_declarations(chainid: str = "default") -> ChainDeclarations:
    """Collect the registered declarations for a chain and register its entities.

    Shared by the batch chain (``declare_temporal_chain``) and the streaming
    driver (``collapse_temporal_stream``), so both lower the same graph.
    """
    event_registry = GlobalInjector.get(TemporalEventRegistry)
    episode_registry = GlobalInjector.get(TemporalEpisodeRegistry)
    entity_registry = GlobalInjector.get(DataEntityRegistry)
    resolver = GlobalInjector.get(TemporalEntityResolver)

    base_defs = [
        event_registry.get_base_event_definition(eventid)
        for eventid in event_registry.get_base_event_ids()
    ]
    episode_defs = [
        episode_registry.get_episode_definition(episodeid)
        for episodeid in episode_registry.get_episode_ids()
    ]
    if not base_defs:
        raise ValueError(
            f"Temporal chain '{chainid}': no base events are registered; declare "
            "DataEvents.base_event(...) before declaring the chain."
        )

    driving_entities = list(dict.fromkeys(metadata.input_entity_id for metadata in base_defs))

    # A chain with zero declared condition engines still wires the
    # conditions entity unconditionally -- pre-existing behavior, left
    # untouched (that edge case isn't part of this feature). A chain with at
    # least one declared engine omits it only when EVERY declared engine is
    # registry-sourced: a purely-registry chain reads events only, per the
    # proposal's compatibility section.
    engine_defs = [
        event_registry.get_condition_engine_definition(engineid)
        for engineid in event_registry.get_condition_engine_ids()
    ]
    has_table_engine = any(metadata.condition_source == "table" for metadata in engine_defs)
    has_registry_engine = any(metadata.condition_source == "registry" for metadata in engine_defs)
    include_conditions_current = not engine_defs or has_table_engine

    events_entity = resolver.get_events_entity()
    TemporalPipeTranslator.ensure_entity(entity_registry, events_entity)

    conditions_current_id = None
    if include_conditions_current:
        conditions_entity = resolver.get_conditions_entity()
        conditions_current_id = resolver.get_conditions_current_entity_id()
        TemporalPipeTranslator.ensure_entity(entity_registry, conditions_entity)

    episodes_entity = None
    if episode_defs:
        episodes_entity = resolver.get_episodes_entity()
        TemporalPipeTranslator.ensure_entity(entity_registry, episodes_entity)

    return ChainDeclarations(
        chainid=chainid,
        base_defs=base_defs,
        episode_defs=episode_defs,
        driving_entity_ids=driving_entities,
        has_table_engine=has_table_engine,
        has_registry_engine=has_registry_engine,
        events_entity=events_entity,
        episodes_entity=episodes_entity,
        conditions_current_id=conditions_current_id,
    )


def declare_temporal_chain(chainid: str = "default") -> List[str]:
    """Lower all registered temporal declarations into the two chain pipes.

    Call after every ``DataEvents.base_event`` / ``DataEvents
    .condition_engine`` / ``DataEpisodes.episode`` declaration. Returns the
    registered pipe ids in execution order — pass them straight to
    ``run_datapipes``.
    """
    pipe_registry = GlobalInjector.get(DataPipesRegistry)
    decl = resolve_chain_declarations(chainid)
    events_entity = decl.events_entity

    events_input_entity_ids = list(decl.driving_entity_ids)
    if decl.conditions_current_id is not None:
        events_input_entity_ids.append(decl.conditions_current_id)

    events_pipe = chain_events_pipe_id(chainid)
    pipe_registry.register_pipe(
        events_pipe,
        name=f"Temporal events chain: {chainid}",
        execute=_chain_events_execute(
            chainid,
            decl.driving_entity_ids,
            decl.conditions_current_id,
            decl.base_defs,
            decl.episode_defs,
            has_table_engine=decl.has_table_engine,
            has_registry_engine=decl.has_registry_engine,
        ),
        tags={
            "pipe_type": "temporal.chain_events",
            "temporal.kind": "chain_events",
            "temporal.lowering": "chain",
            "temporal.chain_id": chainid,
            "temporal.reads_prior_state": "true",
        },
        input_entity_ids=events_input_entity_ids,
        driving_entity_ids=list(decl.driving_entity_ids),
        output_entity_id=events_entity.entityid,
        output_type=(events_entity.tags or {}).get("provider_type", "delta"),
        use_watermark=True,
    )

    pipe_ids = [events_pipe]
    if decl.episode_defs:
        episodes_entity = decl.episodes_entity
        episodes_pipe = chain_episodes_pipe_id(chainid)
        pipe_registry.register_pipe(
            episodes_pipe,
            name=f"Temporal episodes chain: {chainid}",
            execute=_chain_episodes_execute(events_entity.entityid, decl.episode_defs),
            tags={
                "pipe_type": "temporal.chain_episodes",
                "temporal.kind": "chain_episodes",
                "temporal.lowering": "chain",
                "temporal.chain_id": chainid,
                "temporal.reads_prior_state": "true",
            },
            input_entity_ids=[events_entity.entityid],
            output_entity_id=episodes_entity.entityid,
            output_type=(episodes_entity.tags or {}).get("provider_type", "delta"),
            use_watermark=True,
        )
        pipe_ids.append(episodes_pipe)

    return pipe_ids


def _pipe_tags(pipe_registry: DataPipesRegistry, pipeid: str) -> Dict[str, str]:
    definition = pipe_registry.get_pipe_definition(pipeid)
    return (definition.tags or {}) if definition is not None else {}


def _pipe_ids_tagged(pipe_registry: DataPipesRegistry, lowering: str) -> List[str]:
    """Every currently-registered pipe tagged ``temporal.lowering=<lowering>``.

    Never by pipeid prefix: a declaration's ``pipeid`` is user-overridable
    (``BaseEventMetadata.pipeid`` etc.), so the tag set in translation.py/
    chain.py is the only reliable signal. Registry order preserved (Python
    dicts are insertion-ordered) so callers that care about relative order
    -- e.g. the events chain pipe must run before the episodes chain pipe
    -- can rely on it; never route this through a ``set``.
    """
    return [
        pipeid
        for pipeid in pipe_registry.get_pipe_ids()
        if _pipe_tags(pipe_registry, pipeid).get("temporal.lowering") == lowering
    ]


def collapse_temporal_chain(chainid: str = "default") -> List[str]:
    """Lower the registered temporal declarations into the chain pipes AND
    retire the per-declaration pipes they supersede.

    ``declare_temporal_chain`` only ever adds the two composite chain pipes,
    leaving every base-event/condition-engine/episode/episode-event pipe
    ``DataEvents``/``DataEpisodes`` registered eagerly still sitting in the
    registry -- so a naive "run everything registered" ends up executing
    both lowerings over the same declarations. That combination is never
    wanted: the per-declaration pipes are the broken, cyclic, multi-writer
    lowering the chain exists to replace (see the module docstring).

    This collapses: every pipe tagged ``temporal.lowering=declared`` is
    unregistered, and the two chain pipes take their place. Returns every
    pipe id left in the registry afterward (untouched pipes + the chain
    pipes), in registry order -- pass it straight to ``run_datapipes``.

    Idempotent: a second call finds nothing left tagged ``declared`` and
    just re-confirms the chain pipes.
    """
    pipe_registry = GlobalInjector.get(DataPipesRegistry)
    superseded = _pipe_ids_tagged(pipe_registry, "declared")

    declare_temporal_chain(chainid)

    for pipeid in superseded:
        pipe_registry.unregister_pipe(pipeid)

    return list(pipe_registry.get_pipe_ids())


def _autocollapse_enabled() -> bool:
    try:
        from kindling.spark_config import ConfigService

        value = GlobalInjector.get(ConfigService).get("kindling.temporal.autocollapse", None)
    except Exception:  # noqa: BLE001 - config service unavailable in bare tests
        return DEFAULT_AUTOCOLLAPSE
    return parse_bool_config(value, default=DEFAULT_AUTOCOLLAPSE)


def _autocollapse_before_run(sender, *, pipe_ids=None, **kwargs) -> None:
    """``datapipes.before_run`` handler: auto-collapse a run that touches
    per-declaration temporal pipes, in place, before execution starts.

    Scoped to the run at hand: only fires when THIS run's requested
    ``pipe_ids`` actually reference a ``declared`` pipe -- an unrelated run
    (some other pipe entirely) is left untouched even if temporal
    declarations exist elsewhere in the process. ``pipe_ids`` is the exact
    list object the emitting call site is about to iterate; mutating it in
    place (rather than returning a new list, which a signal receiver's
    return value can't feed back in) is what makes the swap land before
    that iteration starts -- see ``run_datapipes``/``run_datapipes_dag`` in
    ``kindling.data_pipes``, both of which now emit this signal before
    handing ``pipes`` to their respective execution path.

    ``collapse_temporal_chain`` can raise (e.g. episodes/condition-engines
    declared with zero base events) -- caught here so a declaration gap
    elsewhere never crashes an otherwise-unrelated run; the requested pipes
    just execute uncollapsed, same as if autocollapse were off.

    Survivors are computed by removing exactly the pipe ids tagged
    ``declared`` *in this request* (captured before collapsing) -- never by
    intersecting the request with "what's still in the registry after
    collapse". The latter would also silently drop any unrelated/typo'd
    pipe id the caller passed (never registered to begin with, so absent
    from the post-collapse registry too), swallowing a bug that would
    otherwise fail loudly when ``run_datapipes`` tries to resolve it.

    Disable with ``kindling.temporal.autocollapse: false`` (e.g. to run one
    granular per-declaration pipe standalone for debugging).
    """
    if pipe_ids is None or not _autocollapse_enabled():
        return

    pipe_registry = GlobalInjector.get(DataPipesRegistry)
    requested = list(pipe_ids)
    declared_requested = {
        pipeid
        for pipeid in requested
        if _pipe_tags(pipe_registry, pipeid).get("temporal.lowering") == "declared"
    }
    if not declared_requested:
        return

    try:
        remaining_ordered = collapse_temporal_chain()
    except Exception:  # noqa: BLE001 - a declaration gap must not crash an unrelated run
        return

    survivors = [pipeid for pipeid in requested if pipeid not in declared_requested]
    # Iterate remaining_ordered (registry/insertion order), not a set, so the
    # events-chain pipe always lands before the episodes-chain pipe -- a set
    # would scramble that via hash randomization.
    chain_additions = [
        pipeid
        for pipeid in remaining_ordered
        if pipeid not in requested
        and _pipe_tags(pipe_registry, pipeid).get("temporal.lowering") == "chain"
    ]
    pipe_ids[:] = survivors + chain_additions


_autocollapse_connected_provider = None


def ensure_autocollapse_connected() -> None:
    """Wire the autocollapse handler onto ``datapipes.before_run``. Idempotent.

    Called from every ``DataEvents``/``DataEpisodes`` declaration (see
    registry.py) rather than at module import time: by the time any
    temporal primitive has been successfully declared, the DI container and
    signal provider are guaranteed configured, so there's no bootstrap-
    ordering risk to reason about.

    Tracks the specific ``SignalProvider`` instance connected, not just
    whether a connection has ever happened -- a test or app that rebuilds
    the DI container (``GlobalInjector`` reset) gets a new provider, and
    this reconnects to it rather than silently staying attached to the old
    (now-orphaned) one.
    """
    global _autocollapse_connected_provider
    from kindling.signaling import SignalProvider

    try:
        signal_provider = GlobalInjector.get(SignalProvider)
    except Exception:  # noqa: BLE001 - no signal provider bound (bare tests)
        return
    if signal_provider is _autocollapse_connected_provider:
        return
    signal = signal_provider.get_signal("datapipes.before_run") or signal_provider.create_signal(
        "datapipes.before_run"
    )
    signal.connect(_autocollapse_before_run, weak=False)
    _autocollapse_connected_provider = signal_provider
