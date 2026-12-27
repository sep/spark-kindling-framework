# Streaming Driver for the Temporal Chain

**Status:** Phases 1 and 2 implemented: data-triggered micro-batches, idle
ticks, the batch/stream cursor handoff, and the reconstruction skip.
**Created:** 2026-12-19
**Reviewed against:** `main` at `e5669e6` (post-0.14.3)
**Tracking:** [issue #397](https://github.com/sep/spark-kindling-framework/issues/397),
split out of the "stateful streaming execution" item of
[issue #206](https://github.com/sep/spark-kindling-framework/issues/206)
**Related:** `temporal_event_segmentation.md` ("Streaming" section: the
design rationale this proposal implements), `temporal_lakeflow_execution_mode.md`
(a different axis — how Lakeflow lowers the strata),
`docs/guide/temporal_streaming_contract.md` (the execution contract this
driver must honor), `collector_driving_inputs.md` (multi-source driving
inputs), `declarable_streaming_sources.md`.

## Problem

The temporal extension's bounded engine runs only under a scheduler. An app
that wants condition boundaries, episodes and determination events to follow
its sources continuously — seconds behind arrival rather than one schedule
interval behind — has no supported way to get there on the runner engine
(Fabric, Synapse, standalone, and Databricks jobs outside Lakeflow).

`temporal_event_segmentation.md` already settled the *shape* of the answer:
streaming is a `foreachBatch` driver around the same bounded engine, not a
second implementation. Each trigger's micro-batch is a bounded slice; the
slice plus persisted episode state is exactly what the engine already
consumes. What that section does not settle is how to build it against the
code as it exists today. Four facts about the current code decide most of
the design:

1. **A temporal chain writes two tables, and the streaming starter writes
   one.** `SimplePipeStreamStarter.start_pipe_stream`
   (`packages/kindling/pipe_streaming.py:51`) reads the driving inputs as
   streams, calls the pipe body, and sinks the result into the pipe's single
   `output_entity_id` via `merge_as_stream` or `append_as_stream`. The chain
   lowers to two pipes (`temporal.chain.events.<id>` → `silver.events`,
   `temporal.chain.episodes.<id>` → `silver.episodes`,
   `chain.py:325`), the second reading the first's output through a
   watermark cursor. Run under the streaming orchestrator, that would be a
   stream reading another stream's sink — the self-feeding topology the
   original design rejected.
2. **The chain body cannot run on a streaming DataFrame.** It calls
   `localCheckpoint`, `isEmpty()`, `collect()` and a generation loop that
   branches on data (`chain.py:176-286`). It needs a bounded frame, which is
   what `foreachBatch` provides.
3. **Under Spark Connect, the `foreachBatch` callback has no DI container.**
   The callback is cloudpickled and run in an isolated worker process that
   never ran `initialize_framework()`; every `GlobalInjector.get(...)` fails
   there with a `KeyError`. This is documented and handled for the Delta
   streaming merge (`entity_provider_delta.py:2116`, comment block around
   `:2178`). The chain body resolves four things through DI today: registry
   condition rules (`chain.py:227`), `kindling.temporal.max_generations`
   (`chain.py:102`), the evaluation time (`translation.py:305`), and prior
   episode state via the entity provider (`translation.py:263`). The writes
   to `silver.events` and `silver.episodes` also go through DI-resolved
   providers.
4. **Spark skips empty micro-batches.** A Delta, Event Hub or Kafka source
   with no new data produces no trigger, so a `foreachBatch` body never runs
   and an open episode never expires. The batch driver has the same gap and
   answers it with a scheduler tick plus an explicit evaluation time
   (`temporal_streaming_contract.md`, "Residuals").

Two clarifications narrow the scope:

- **The shipped condition engine needs no cross-slice lookback.**
  `ConditionEngineRunner` emits a boundary for every event whose
  `enter_when`/`exit_when` predicate holds (`engine.py:24`); it never
  compares an event to its predecessor. Episode pairing crosses slice
  boundaries through the reconstructed revisable set (`engine.py:445`), not
  through a lookback window. The "small lookback range at slice boundaries"
  in the parent proposal applies only to user base-event transforms that use
  ordered windows, and those have the same slice-boundary behavior under the
  batch driver's watermarked reads. Streaming makes slices smaller, not
  semantically different.
- **Databricks already has a continuous option.** A Lakeflow pipeline in
  continuous mode with `kindling.lakeflow.temporal_mode: streaming` runs the
  stratified lowering (`kindling_ext_databricks/temporal_lowering.py`)
  continuously. This proposal targets the runner engine; it does not change
  the Lakeflow lowering.

## Recommendation

Add one streaming pipe per chain, `temporal.stream.<chainid>`, that owns
both temporal tables. Its stream reads only the base sources; its sink is a
`foreachBatch` callback that runs the existing chain computation over the
micro-batch and writes `silver.events` then `silver.episodes`. Everything
the callback needs is resolved on the driver at query start into a plain,
picklable plan, so the same code path works under classic Spark and Spark
Connect.

Five decisions carry the design:

1. **One query, one writer per table.** The stream pipe is the sole writer
   of both temporal tables while it runs. The batch chain pipes for the same
   chain must not run concurrently (see "Coexistence with the batch
   driver").
2. **Base transforms run in the trigger body, not on the stream.** Driving
   sources are streamed raw and handed to the chain body as bounded frames,
   exactly as the batch runner hands it watermarked slices. A base-event
   transform therefore has the same contract under both drivers — ordered
   windows allowed, scoped to the slice — and the restriction
   `temporal_lakeflow_execution_mode.md` was written to escape never
   applies here.
3. **Extract the chain computation into a DI-free function.** Split today's
   `_chain_events_execute`/`_chain_episodes_execute` closures into a thin
   resolver (DI, config, entity reads — runs on the driver or in the batch
   pipe) and a pure computation that takes resolved inputs. The batch pipes
   and the stream callback both call the pure function. This is what makes
   "one engine, two drivers" literally true in code.
4. **Event-time horizon on data triggers; processing time only for idle
   ticks.** A trigger with data evaluates synthetic boundaries against the
   slice's max `event_ts`, the batch driver's existing default. An opt-in
   tick source forces a trigger when nothing arrives; a tick-only trigger
   evaluates against `current_timestamp()` minus a configured lateness.
5. **Write order is events, then episodes.** Combined with deterministic ids
   and key-based merges, that order makes micro-batch replay idempotent and
   lets the callback skip the most expensive reconstruction step (see
   "Replay and exactly-once").

## Design

### Declaration and launch

```python
from kindling.apps import run_streaming_app
from kindling_ext_temporal import collapse_temporal_stream

# after every DataEvents / DataEpisodes / DataConditions declaration
pipe_ids = collapse_temporal_stream("default")
run_streaming_app(pipe_ids, streaming_options={
    "temporal.stream.default": {
        "trigger": {"processingTime": "30 seconds"},
        "query_name": "temporal-default",
    },
})
```

`collapse_temporal_stream(chainid)` mirrors `collapse_temporal_chain`
(`chain.py:457`): it unregisters every pipe tagged
`temporal.lowering=declared` or `temporal.lowering=chain` for that chain,
registers `temporal.stream.<chainid>`, and returns the remaining pipe ids.
The stream pipe is tagged:

| Tag | Value |
|---|---|
| `pipe_type` | `temporal.chain_stream` |
| `temporal.kind` | `chain_stream` |
| `temporal.lowering` | `stream` |
| `temporal.chain_id` | `<chainid>` |
| `temporal.reads_prior_state` | `true` |
| `temporal.writes` | `<episodes entity id>` |

Its `input_entity_ids` are the chain's driving entities plus the conditions
current view (when a table-sourced engine exists), its `driving_entity_ids`
are the driving entities, and its `output_entity_id` is the events entity.
`temporal.writes` records the second output so lineage tooling can see it;
the core `PipeMetadata` keeps one `output_entity_id`.

Autocollapse (`kindling.temporal.autocollapse`) hooks
`datapipes.before_run`, which the streaming path does not emit. Phase 1
keeps the streaming collapse explicit; whether `execute_streaming` should
emit an equivalent signal is an open question.

### Core hook: pipes with their own streaming sink

`SimplePipeStreamStarter` gains one optional capability: a pipe may supply
a **stream sink builder**, a callable the starter invokes on the driver
after it has built the transformed stream and resolved the checkpoint path:

```python
# packages/kindling/data_pipes.py
@dataclass
class PipeMetadata:
    ...
    stream_sink_builder: Optional[Callable[..., Callable[[DataFrame, int], None]]] = None
```

When present, the starter skips the provider sink selection
(`pipe_streaming.py:154-283`) and starts
`stream.writeStream.option("checkpointLocation", ...).foreachBatch(fn)`,
forwarding the recognized `trigger` and `query_name` options exactly as the
merge path does (`pipe_streaming.py:246`). The builder receives the pipe,
the output entity and the resolved options, and returns the per-batch
function. Everything else the starter does stays in force: driving-input
streaming reads, reference-input batch reads, provenance drop on inputs,
the derived-dataset sink guard, and query registration with
`StreamingQueryManager`, so the health monitor, recovery manager and
listener supervise the temporal query like any other.

This is a general mechanism, not a temporal special case: any pipe whose
sink is not one provider's merge or append (fan-out writes, sinks that
need a per-batch transaction) can use it. It adds one field to a dataclass
that already carries a callable (`execute`).

### Core refactor: a reusable per-batch merge

`DeltaEntityProvider.merge_as_stream` already contains the hard part: a
Connect-safe `_merge_batch` closure built from driver-resolved, picklable
values (table name and path, access mode, merge strategy name, merge
condition, surrogate-key plan, drift policy). Extract that preparation into

```python
def prepare_batch_merge(self, entity) -> Callable[[DataFrame], None]: ...
```

and have `merge_as_stream` call it. Behavior is unchanged; the temporal
callback gains a way to merge into two entities from one micro-batch
without touching DI. A provider capability check
(`is_batch_merge_preparable(provider)`, alongside `is_stream_mergeable`)
gates it, and the temporal stream pipe fails fast at query start when
either temporal entity's provider lacks it. Phase 1 supports Delta only,
which is the default provider for all three temporal entities.

The callback also has to read two tables without DI: the conditions base
table at a pinned version, and the episodes table for prior state. The
read-side counterpart, `prepare_batch_read(entity)` (gated by
`is_batch_read_preparable`), returns a handle with
`current_version(spark)` and `read(spark, version=None)` that reads through
the session the caller passes in.

Both prepared objects are plain frozen dataclasses (`DeltaBatchMerge`,
`DeltaBatchRead`). A prepared merge with a custom surrogate-key generator
exposes `pickled_by_value()`. When the callback a `stream_sink_builder`
returns has a `pickled_by_value()` method, the starter calls
`foreachBatch()` inside it, so the temporal callback can register its user
modules there too.

### Packing several driving sources into one stream

A pipe can declare several driving entities
(`collector_driving_inputs.md`); `foreachBatch` needs one streaming
DataFrame. The stream pipe's `execute` packs them without losing types:

- **One driving entity:** no packing. The micro-batch is the source frame.
- **Several:** each source stream is projected to
  `__source = '<entity id>'` plus its columns renamed
  `__<n>__<column>`, then the projections are combined with
  `unionByName(allowMissingColumns=True)`. The callback splits the batch by
  `__source` and restores each source's original column names. Prefixing
  avoids type conflicts between same-named columns; no JSON round trip is
  involved, so nested and decimal types survive.

A source with no rows in a micro-batch arrives in the chain body as
`None`, the convention the batch chain already uses for an empty
watermarked read (`chain.py:129`). The operational notes in
`pipe_streaming.py:70-80` carry over unchanged: one query advances at the
pace of its slowest source, and adding a driving entity later needs a new
checkpoint.

### The trigger plan (resolved on the driver)

At query start, the sink builder resolves a frozen, picklable
`TemporalTriggerPlan`:

| Field | Source today | Why on the driver |
|---|---|---|
| base event definitions (envelope mapping, transform callables) | `TemporalEventRegistry` | registry is DI |
| registry condition rules (predicate builders) | `TemporalConditionRegistry` (`chain.py:227`) | registry is DI |
| conditions read plan: the base SCD2 table's name or path, access mode, and current-row column | `TemporalEntityResolver` → `CurrentViewEntityProvider` | resolver and providers are DI; the *rows* are read per trigger |
| episode definitions | `TemporalEpisodeRegistry` | registry is DI |
| `max_generations` | config (`chain.py:102`) | config is DI |
| events and episodes merge functions | `prepare_batch_merge` | providers are DI |
| episodes table reference for prior state | `resolve_prior_episodes` (`translation.py:263`) | provider read is DI |
| tick settings | `kindling.temporal.streaming.*` | config is DI |

User callables — base-event transforms and registry `enter_when`/`exit_when`
builders — must survive cloudpickle into the Connect worker even when their
module is not importable there. Generalize `generator_pickled_by_value`
(`surrogate_keys.py:569`) into a helper that registers every non-Kindling,
non-`__main__` module those callables come from for by-value pickling while
the callback is serialized. The Spark Connect client serializes it inside
`DataStreamWriter.foreachBatch()`, not at `start()`, so the registration
wraps the `foreachBatch()` call, as `merge_as_stream` already does
(`entity_provider_delta.py:2305`). The Phase 0 spike failed with
`ModuleNotFoundError` when the registration wrapped `start()` instead.

**Table-sourced rules are read per trigger.** The conditions current view
is virtual: `CurrentViewEntityProvider.read_entity` reads the base SCD2
entity and filters its current-row column
(`entity_provider_current_view.py:52`). There is no companion table to
read in the worker. The plan therefore carries the base table's
location and the filter, and the callback reproduces that read through
the micro-batch's own session (`batch_df.sparkSession`) at the Delta
version pinned for the batch (see "Pinning per batch"). It validates the
rows and combines them with the plan's registry rules through
`combine_condition_rules`, the shared check for cross-source id
collisions and cycles. A rule ingested through `ingest_conditions`
therefore takes effect at the next new batch without a restart. An
invalid combination (a new table rule that closes a cycle with a registry
rule) fails the trigger and the query, the same loud failure the batch
driver gives, and the recovery manager's restart policy applies.

**A fixed evaluation time is rejected.** `kindling.temporal.evaluation_time`
pins the evaluation clock for a batch run. In a long-running query it would
freeze synthetic expiry at one instant, so the sink builder fails at query
start if the key is set. Per-run `temporal_evaluation_time` parameters do
not exist on this path.

### The trigger body

For micro-batch `batch_df`, `batch_id`:

1. Split `batch_df` into per-source frames (or none for a tick-only batch)
   and note whether a tick row is present.
2. Pin the batch: look up `batch_id` in the batch manifest, or record a new
   entry (see "Pinning per batch"). The entry fixes the conditions base
   table version and the evaluation instant for every attempt at this
   batch.
3. Read table rules at the pinned version, validate them, and combine them
   with the plan's registry rules.
4. Read prior episode state from the plan's episodes table reference
   through the batch session. The table is created at query start if absent,
   so this read never needs the existence probe `resolve_prior_episodes`
   performs.
5. Use the pinned evaluation instant: none on a data trigger (the engine
   falls back to the slice's max `event_ts`, `engine.py:316`, which is
   deterministic for a replayed batch); on a tick-only trigger, the scalar
   instant recorded in step 2, never a live `current_timestamp()`.
6. Call the extracted pure events computation (today's
   `_chain_events_execute` body: base envelopes, condition passes and
   determination events to quiescence or `max_generations`) with the source
   frames, combined rules, priors and evaluation time. A tick-only trigger
   passes an empty base stratum, so only the determination pass over
   reconstructed priors runs. That pass is the expiration sweep.
7. Merge the result into `silver.events` by `event_id`.
8. Call the extracted pure episodes computation over the same in-memory
   events frame and the same pre-revision priors, and merge into
   `silver.episodes` by `episode_id`.

Step 8 reads the frame from step 6 rather than re-reading `silver.events`.
That keeps the batch chain's guarantee that determination events and
episode rows derive from one slice and one pre-revision prior state
(`chain.py:31-35`), with no watermark cursor in between. Under this
driver, the stream checkpoint owns the source → events hop and nothing
owns an events → episodes hop, because that hop never crosses a persisted
boundary.

### Replay and exactly-once

`foreachBatch` is at-least-once: a micro-batch can re-run with the same
`batch_id` after a failure. Spark replays the same source offsets for that
`batch_id`, so the slice is identical. Deterministic ids alone do not make
the retry idempotent, though: the computation also depends on the rule set
and, on tick triggers, the clock. If a table rule is disabled between an
attempt that merged its boundary events and the retry, the retry's episodes
no longer match the persisted events. If the tick clock advances, the retry
can expire episodes the first attempt left open. So each batch pins both
inputs before its first merge.

#### Pinning per batch

The stream pipe keeps a small **batch manifest** under its checkpoint
directory (`<checkpoint>/temporal_batches`), keyed by `batch_id`. It is one
JSON directory per batch (`batch_id=<n>/`), not a Delta table: on Unity
Catalog the checkpoint root is often a volume, and volumes do not support
Delta tables. Each batch writes its own directory once, so no two writers
ever touch the same file:

| Column | Meaning |
|---|---|
| `batch_id` | the micro-batch id |
| `conditions_version` | Delta version of the conditions base table read for this batch; null for a registry-only chain |
| `evaluation_epoch_seconds` | the scalar tick instant (wall-clock `now() - tick.lateness_seconds`, computed once in the callback, never the tick row's timestamp), in whole seconds since the epoch so it reads back as the same instant in any time zone; null on data triggers |
| `registry_rules_digest` | digest of the plan's registry rules, for diagnostics |

The callback reads its `batch_id` row first. If the row is absent, it
resolves the current conditions version and the instant, writes the row,
and only then computes. Every attempt at the batch, before or after a
restart, uses the recorded values, and both computations in an attempt use
the same rule set and instant. A retry whose `registry_rules_digest` differs
(the app was redeployed between attempts) logs a warning and proceeds with
the new code, because registry rules are code, not data, and cannot be
pinned to an old version. Old manifest rows past the checkpoint's retained
batches can be pruned.

With inputs pinned, the replay cases are:

- Every id is deterministic: boundary events (`engine.py:112`),
  determination events (`engine.py:197`), episodes (`engine.py:425`) and
  synthetic end ids. Both writes are merges by those ids.
- **Failure before step 7 or between 7 and 8:** `silver.episodes` is
  unchanged, so the re-run sees the same priors and recomputes the same
  rows. Events re-merge onto themselves.
- **Failure after step 8, before the checkpoint commit:** priors now include
  this batch's revisions. An episode closed by a real end in this batch is
  terminal and is not reconstructed, so the re-run's episodes pass emits
  nothing for it and the persisted row keeps its state. The corrective
  determination event for that closure was already written in step 7 of
  the first attempt, because events are written first.

The last point permits one optimization. The batch per-declaration
lowering needs `reconstruct_batch_closed=True` (`engine.py:187`) because
its episode pipe revises state before its determination pipe runs. The
chain already makes that reconstruction "structurally unnecessary"
(`chain.py:31-35`), and the events-first write order keeps it unnecessary
across a replay. Skipping it removes a semi-join of every real-closed
episode against the batch's end events, which is the one per-trigger cost
that grows with total episode history rather than with open episodes.
Phase 1 keeps the reconstruction on, and the optimization lands only with
the replay tests below in place.

**As implemented (Phase 2).** `execute_determination_events` takes
`reconstruct_batch_closed` (default on, which the per-declaration lowering
keeps), and `compute_chain_events` passes `False`, so the skip applies to
both chain drivers, batch and stream. The replay tests retry a failed
micro-batch twice, once with pre-revision priors and once after the
episodes merge landed, after a rule was disabled in between and after the
clock passed a second episode's expiry in between; each ends with the
tables of a clean run. A late real end retried after its episodes merge
leaves its `.closed` determination event exactly once, and a spy asserts
the chain never requests the reconstruction.

`ingested_at` and `updated_at` are `current_timestamp()` and change on a
replayed merge. That is accepted: they record the last write, not the
first.

### Idle ticks (Phase 2)

When `kindling.temporal.streaming.tick.enabled` is true, the stream pipe
adds a `rate-micro-batch` source (`rowsPerBatch=1`) to the packed union
under `__source = '__tick'`. Every trigger then has at least one row, so
the callback runs at the trigger interval whether or not real data
arrived. A trigger that carries real data ignores the tick row and uses the
event-time horizon; a tick-only trigger runs the sweep in step 6.

The tick row only signals that a trigger fired; its `timestamp` is not a
clock. `rate-micro-batch` stamps a row with `startTimestamp + batch_index ×
advanceMillisPerBatch`, so it advances per batch, not per second. Whenever
batches take longer than the trigger interval, it falls further behind wall-clock time. In the Phase 0
spike, local batches took 5–19 s against a 3 s trigger and the tick
timestamp fell 8–83 s behind. On the platforms, with a 5 s trigger, it fell
up to 77 s behind on Databricks, 72 s on Fabric and 468 s on Synapse. The evaluation instant is therefore the wall
clock at the batch's first attempt, pinned in the batch manifest.

**A tick writes only episodes whose state changes.** With an evaluation
time set, `EpisodeRunner` re-emits every revisable episode, and one that is
still open comes back as `open`, unchanged except for `updated_at`. Merged as is,
every tick would rewrite every open episode, so write volume would grow with open episodes ×
ticks. The spike showed it: each tick-only trigger rewrote the one open
episode. On tick-only triggers the callback merges only rows whose
`status`, `end_event_id` or `end_time` differ from the priors (in practice,
new synthetic closures). Data triggers merge everything they emit, as the
batch chain does.

Why an in-query tick rather than a scheduled batch sweep beside the stream:
a separate job would be a second writer to `silver.episodes` racing the
stream's merges, which breaks the one-writer rule that the replay argument
depends on.

Processing-time expiry can expire an episode whose real end is in flight.
The contract already handles that case: a late real end supersedes a
synthetic end with the same `episode_id`, and the corrective determination
event is appended. `tick.lateness_seconds` trades that churn against
expiry latency; set it to the sources' typical end-to-end lag.

**Expiry windows must be longer than a micro-batch.** A real end that is
in flight waits at least one batch before the driver sees it, so the
expiry window must cover the sources' lag plus a batch duration. On
Synapse's Small pool, spike batches took 122–158 s against a 90 s
`expires_after_seconds`. The first tick-only trigger expired both open episodes,
including one whose real end arrived in the next batch. The late end
superseded the expiry as designed, but every such episode costs a
`.expired` event and a corrective `.closed` event. With a 420 s window the
same scenario ran clean. The driver should log a warning when a batch takes
longer than the shortest `expires_after_seconds` among the chain's declarations.

**Ticks depend on the engine not reopening synthetic closures (#399).**
After a tick expires an episode, the next data trigger evaluates against
its slice's max `event_ts`, which is often earlier than the tick instant.
The engine used to recompute reconstructed expired episodes against
whatever horizon it was given, so that trigger wrote the episode back as
`open` while its `.expired` event stayed in `silver.events`. The batch
driver has the same bug; ticks make the sequence routine. The fix belongs in
the engine, not the driver: a persisted synthetic closure changes only when
a real end pairs with it. PR #400 makes that change, and Phase 2 requires
it. The Phase 0 spike, which runs on that branch, expired an episode on a
tick-only trigger. A later data trigger with an earlier horizon left the
episode expired, and the episode's late real end then closed it. A persisted monotonic horizon was considered instead and rejected:
it would need its own state per chain, and it would still let a batch run with an
explicit earlier evaluation time regress the episode.

| Key | Default | Meaning |
|---|---|---|
| `kindling.temporal.streaming.tick.enabled` | `false` | Add the tick source |
| `kindling.temporal.streaming.tick.lateness_seconds` | `0` | Subtracted from the wall-clock instant pinned for a tick-only trigger |

Ticks fire at the trigger interval. A tick interval longer than the
trigger interval is an open question. The `availableNow` trigger exists to
drain and stop, so it has no idle period to tick through; a bounded run
that must also expire stale episodes ends with one batch sweep of the
chain at an explicit evaluation time, as scheduled runs do today.

As implemented: under `availableNow` the `rate-micro-batch` source
contributes one tick row per run (verified on local Spark 3.5), so a run
with no new data sweeps once and a run with data does not. A tick-only
trigger that expires nothing skips both merges, so idle ticks commit no
table versions. Turning ticks on or off changes the query's source list,
which needs a new checkpoint.

### Coexistence with the batch driver (Phase 2)

The stream pipe and the batch chain pipes write the same two tables, so
they must not run at the same time. Phase 1 documents the rule and enforces
it only within one process: `collapse_temporal_stream` unregisters the
batch chain pipes. A cross-process lease is out of scope.

Switching drivers needs a cursor handoff, or the new driver reprocesses
from a stale position. Reprocessing is correct (deterministic ids,
key-based merges, terminal real closures) but wasteful at scale.

- **Batch → stream:** when the stream pipe starts with no checkpoint, it
  reads each driving entity's batch cursor
  (`WatermarkService.get_cursor(source_entity_id, <chain events pipe id>)`)
  and starts that source's stream from the next version.
- **Stream → batch:** on a clean stop, convert each source's last committed
  stream offset into a batch cursor, and advance the batch episodes pipe's
  cursor on `silver.events` to the table's current version. The two cursor
  forms don't line up directly. A Delta batch cursor is a stringified table
  version, and the next batch read starts at that version + 1
  (`entity_provider_delta.py:2413`). A committed stream offset
  (`reservoirVersion`, `index`, `isStartingVersion`) can stop partway
  through a version, because a large commit splits across micro-batches.
  It can also stop partway through the initial snapshot. Writing the raw
  offset fails the `int()` conversion, and writing only its version can
  skip that version's unread files. The handoff therefore writes the **last
  fully consumed version**. When the offset sits at the start of a version
  (`index = -1`), that is `reservoirVersion - 1`. When it sits partway
  through a version, it is also `reservoirVersion - 1`, so the batch run
  re-reads the partial version from the beginning and the key-based merges
  absorb the rows already processed. When `isStartingVersion` is still true
  (the stream never finished its initial snapshot), no cursor is written:
  the batch run does a full initial load, which is correct but costly. The
  recommended stop for a planned handoff is to run the query once with
  `availableNow`, which drains to a version boundary and keeps the costly
  cases rare.

Both directions read or write cursors on the driver, never in the worker.
Delta is the only source whose offsets map cleanly to watermark versions;
other streaming sources (Event Hub, Kafka) start from the configured
starting position and rely on idempotent reprocessing.

As implemented: the translation lives in the provider
(`StreamCursorEntityProvider`, implemented by `DeltaEntityProvider`), and
core gained a `stream_read_options_builder` pipe hook that the stream
starter calls before opening the driving streams. Three findings changed
the details above. Delta refuses a `startingVersion` that does not exist
yet, and after a batch run the cursor is usually the latest version, so a
cursor at the latest version starts the stream at that version and
re-reads it; `startingVersion="latest"` and a `startingTimestamp` past
the last commit were rejected (the first resolves at query start and can
skip a commit landing in between; the second fails like a missing
version). The batch → stream start refuses while the batch episodes pipe
lags the events table, since the stream never folds events it did not
emit. The stream → batch handoff (`handoff_temporal_stream_to_batch`)
refuses a checkpoint whose last planned micro-batch never committed, since
that batch may have merged events without episodes; with a committed last
batch it sets the episodes pipe's cursor to the events table's current
version.

### What stays out of scope

- **Sub-second latency.** `foreachBatch` gives seconds. The opt-in
  stateful tier (`applyInPandasWithState` for specific latency-critical
  conditions) stays as the parent proposal tiers it: not the default model,
  and not part of this driver.
- **Late real-end re-pairing.** An earlier real end arriving after a later
  one was accepted does not re-pair a closed episode. That is a documented
  limitation of the engine, not of the driver, but smaller slices make it
  more likely to occur: arrival order inside a 30-second slice matters more
  than inside a nightly one. The grace-window item in #206 becomes higher
  priority once this driver ships.
- **Per-declaration lowering under streaming.** It needs self-reading
  streams over `silver.events`. Only the chain is streamed.
- **Lakeflow.** Unchanged. On Databricks, a continuous Lakeflow pipeline
  stays the declarative-engine route to continuous temporal output.

## Semantics compared

| Aspect | Batch chain (today) | Stream driver | Lakeflow stratified |
|---|---|---|---|
| Slice | watermarked read per scheduled run | one micro-batch | per update; strata incremental, episodes from a full snapshot |
| Evaluation time | parameter → config → slice max `event_ts` | slice max `event_ts`; tick-only: `current_timestamp() - lateness` | `current_timestamp()` (`temporal_lowering.py:579`) |
| Expiry with zero arrivals | scheduler tick + explicit time | tick source (Phase 2) | each pipeline update |
| Base transform contract | batch, slice-scoped | batch, slice-scoped (same) | streaming mode: Structured Streaming rules; batch mode: batch |
| Rule changes | next run | next new batch (retries keep their pinned version) | next update |
| Incrementality owner | watermark cursors on both hops | stream checkpoint; no events → episodes hop | platform |

The evaluation-clock column is a real divergence: Lakeflow already
evaluates against processing time on every update, while the runner drivers
use event time except on idle ticks. Whether to align them is an open
question, not a decision this proposal makes.

## Implementation plan

**Phase 0 — spike (no merge).** Verify on Databricks (classic and
Connect-based compute), Fabric Runtime 2.0 and Synapse. The local half
passes on classic Spark 3.5 and local Spark 4 Connect: branch
`spike/temporal-streaming-phase0`, with results on #397. That run produced
the by-value, tick-clock and tick write-amplification rules above. The
platform half passes all 11 checks on Databricks with Unity Catalog
(standard access mode, Spark 4.0 over Connect), Fabric Runtime 2.0 (Spark
4.1) and Synapse (Spark 3.5). Databricks classic compute was not run.
Results are on #397. On Databricks the callback ran in a separate Python
worker and could not import the app module without by-value registration.
On Fabric and Synapse it ran in the driver process. `localCheckpoint`
worked everywhere, so the `persist()` fallback was never used. Synapse
added the expiry-sizing rule above.

- a `rate-micro-batch` source unioned with one or more Delta streaming
  sources in one query;
- the chain computation's `localCheckpoint` inside a Connect `foreachBatch`
  worker, with the existing `persist()` fallback (`chain.py:86`) where it
  is unsupported;
- cloudpickle by-value transport of a base transform and a registry
  predicate defined in an app module that is not importable in the worker.

**Phase 1 — driver, data triggers only. Implemented.** Steps 1–4 below
shipped as #410 (core), #409 (pure chain computations) and the driver PR.
Differences from the plan as written:

- The core also gained `prepare_batch_read` (see "Core refactor"), which the
  callback uses for the pinned conditions read and the prior-state read.
- Prior episode state is read at the episodes table's version current when
  each attempt starts, so both computations in an attempt see one snapshot.
- The batch manifest is JSON (see "Pinning per batch"); with no ticks in
  Phase 1, it records only `batch_id`, `conditions_version` and
  `registry_rules_digest`. Pruning old rows is not implemented.
- The by-value pickling helper (`callables_pickled_by_value`) lives in the
  temporal extension rather than replacing `generator_pickled_by_value`.
- `declare_temporal_stream` registers the stream pipe without unregistering
  anything, mirroring `declare_temporal_chain`.
- Tests cover parity with the batch chain over matching slices, replay (a
  repeated batch, and a failure between the two merges), rules as data with
  a pinned retry, a no-DI run after a cloudpickle round trip, the start-time
  rejections, an end-to-end run through `SimplePipeStreamStarter`, and
  pack/split schema round trips, and two driving sources: parity over
  slices where each source is absent from one micro-batch, and an
  end-to-end run that packs two Delta streams into one query. The system
  test (`test_temporal_streaming_platform.py`, `temporal-stream-test-app`)
  runs the stream pipe through the streaming starter on Databricks (Spark
  Connect), Fabric and Synapse, three `availableNow` runs over the
  two-source fixture. The Spark 4 lane found that
  the trigger's events checkpoint hit #411 too (Spark carried stale
  constraints onto checkpointed strata); the chain's `_checkpoint` now
  takes checkpoints with constraint propagation off for that call only,
  which fixes both drivers.


1. Core: `PipeMetadata.stream_sink_builder` and the starter branch;
   `DeltaEntityProvider.prepare_batch_merge` extracted from
   `merge_as_stream` with no behavior change; the capability check.
2. Temporal: extract the pure events and episodes computations from
   `chain.py`; the batch chain pipes call them through the existing
   resolvers, with no behavior change.
3. Temporal: `TemporalTriggerPlan` (including the conditions base-table
   read plan), the sink builder, source packing, the batch manifest, the
   trigger body, `collapse_temporal_stream`, the generalized by-value
   pickling helper, and the start-time rejection of a fixed evaluation
   time.
4. Docs: `temporal_streaming_contract.md` ("planned streaming driver" →
   the shipped behavior), the extension README's "Not yet implemented"
   list, and a streaming section in `temporal_end_to_end.md`.

**Phase 2 — ticks and handoff.** Requires the engine fix for #399 first.
The tick source and its config keys, with the change-only merge on
tick-only triggers; the batch ↔ stream cursor handoff;
then the reconstruction-skip optimization, gated on the replay tests.

**Phase 3 — demand-driven.** Late real-end grace windows (#206), the
sub-second stateful tier, and per-trigger temporal metrics.

## Tests

**Unit**

- The trigger plan round-trips through cloudpickle, and its per-batch
  function runs after `GlobalInjector` is reset to an empty container. This
  proves the callback needs no DI.
- Source packing and splitting restore each source's schema exactly,
  including nested, decimal and map columns, and same-named columns with
  different types across sources.
- The sink builder rejects `kindling.temporal.evaluation_time`, non-Delta
  temporal entities, and a chain with no base events.

**Integration (local Spark)**

- **Driver parity over matching slices.** Output depends on where slices
  break: a late real end in a separate slice leaves an `.expired` event
  beside the later `.closed` one, while a single batch that sees the end
  immediately emits only `.closed`. Parity is therefore asserted between
  the stream pipe over N micro-batches and the batch chain run N times over
  the same N bounded slices. Both must produce identical `silver.events`
  and `silver.episodes`, excluding `ingested_at`, `created_at` and
  `updated_at`. Force the boundaries: write the source as N single-file
  commits, read with `maxFilesPerTrigger=1`, and assert from query progress
  that the stream ran exactly N micro-batches with the expected rows in
  each. Commit count alone doesn't fix the number of `availableNow`
  callbacks. Cover: an episode spanning micro-batches, a late real end
  superseding an expiry, a higher-order condition over a determination
  event, and two driving sources.
- **Slice independence.** For fixtures whose output does not depend on
  slicing (every episode's start and end land in the same slice, and nothing
  expires), the N-slice stream also matches one full batch run.
- **Replay.** Invoke the per-batch function twice with the same `batch_id`;
  then inject a failure between the events and episodes merges and re-run;
  then inject one after the episodes merge. Each sequence ends with the
  same tables as a single clean run. Repeat the failure cases with a table
  rule disabled, and (Phase 2) with the clock advanced past an expiry,
  between the failed attempt and the retry: the retry still reproduces the
  first attempt's pinned result.
- **Rules as data.** Ingest a new table rule between two micro-batches; the
  second batch emits its boundaries without a query restart. Read through
  the default `current_view` conditions entity, so the base-table read plan
  is what's exercised.
- **Handoff (Phase 2).** Stop a stream partway through a split version
  (a commit larger than `maxFilesPerTrigger`) and partway through its
  initial snapshot. Hand off to batch in each case, and assert the batch
  run reads every unprocessed row and ends with the same tables as an
  uninterrupted stream.
- **Ticks (Phase 2).** With no new data, a tick-only trigger expires an
  open episode once the pinned wall-clock instant minus lateness passes its
  expiry horizon, and emits the `.expired` determination event. Tick-only
  triggers before that leave the open episode's row untouched
  (`updated_at` unchanged).
- **Tick, then late data (Phase 2).** After a tick expires an episode, a
  data trigger whose horizon is earlier than the tick instant (an unrelated
  subject's late event) leaves the episode `expired`; a later real end for
  the episode still closes it and appends the `.closed` event.

**System**

One streaming temporal test per platform (Databricks, Fabric, Synapse),
bounded with `availableNow` so it fits the existing system-test runtime
budget, asserting the parity fixture's expected episodes.

## Open questions

- Should `ExecutionOrchestrator.execute_streaming` emit a
  `datapipes.before_run`-style signal so streaming collapse can be
  automatic, as batch collapse is?
- Tick interval decoupled from trigger interval: sweep every Nth tick by
  the rate row's `value`, or a separate config key backed by state on the
  driver?
- Align evaluation clocks across Lakeflow (processing time) and the runner
  drivers (event time), or document the difference as intended?
- Per-trigger observability: the worker cannot emit Kindling signals.
  Query progress covers rows in and out; are per-trigger counts (boundaries,
  episodes opened, closed and expired) needed, and if so, through
  `DataFrame.observe` or a metrics table?
- Episode-table layout for the prior-state read: the per-trigger
  reconstruction filters on `episode_type` and `status`. Should the
  default episodes entity cluster on those columns?

## References

- `packages/extensions/kindling_ext_temporal/kindling_ext_temporal/chain.py`
  — chain lowering and the computation to extract
- `packages/extensions/kindling_ext_temporal/kindling_ext_temporal/engine.py`
  — `ConditionEngineRunner`, `EpisodeRunner`, revisable-set reconstruction
- `packages/extensions/kindling_ext_temporal/kindling_ext_temporal/translation.py`
  — evaluation-time and prior-state resolution
- `packages/kindling/pipe_streaming.py` — `SimplePipeStreamStarter`
- `packages/kindling/entity_provider_delta.py` — `merge_as_stream`, the
  Connect-safe callback pattern
- `packages/kindling/surrogate_keys.py` — `generator_pickled_by_value`
- `packages/kindling/apps.py` — `run_streaming_app`
- `packages/extensions/kindling_ext_databricks/kindling_ext_databricks/temporal_lowering.py`
  — the Lakeflow stratified lowering
