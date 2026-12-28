# spark-kindling-ext-temporal

Temporal event, condition, and episode primitives for Kindling.

This package implements the first executable slice of the extension described
in `docs/proposals/temporal_event_segmentation.md`. It supports the core
Event -> Condition boundary Events -> closed Episode path, but it is not yet the
complete temporal-processing system described in the white paper and proposal.

Operator docs: the execution/streaming contract is specified in
`docs/guide/temporal_streaming_contract.md`; a worked telemetry-to-gold
walkthrough is in `docs/guide/temporal_end_to_end.md`.

## Installation

```bash
pip install spark-kindling-ext-temporal
```

In a uv project, `kindling env add spark-kindling-ext-temporal` pins the version that matches the
project's Kindling release.

## Implemented

- canonical `silver.events`, `silver.conditions`, and `silver.episodes` entity
  metadata through a DI-overridable `TemporalEntityResolver`;
- `DataEvents` registration for base event normalizers and the generic
  condition engine;
- `DataEpisodes` registration for event-pair episode definitions;
- base-event lowering into the canonical event envelope;
- `TemporalConditionValidator` for per-row `enter_when`/`exit_when` validation
  and event-type graph generation/cycle checks;
- `ConditionEngineRunner` execution that emits `{condition_id}.entered` and
  `{condition_id}.exited` events with incremented generation numbers;
- `EpisodeRunner` execution that pairs start/end events into closed episodes and
  materializes open episodes when no end event has arrived;
- batch expiration of open episodes using `expires_after_seconds` and an
  explicit evaluation time (execution parameter or
  `kindling.temporal.evaluation_time` config) or bounded input horizon;
- bounded batch correction where a visible real end event wins over synthetic
  expiration while preserving the same `episode_id`;
- episode invalidation for configured `min_duration_seconds` and
  `max_duration_seconds` bounds, including synthetic invalidation of open
  episodes that pass their maximum duration without a real end event; when
  both expiration and max duration are configured, the earliest synthetic
  boundary is terminal;
- episode-determination events emitted back into the canonical event envelope
  with `correlation_id = episode_id` and incremented generation numbers,
  including expiration events for expired episodes and invalidation events for
  invalidated episodes;
- stateful late real-end revision of persisted episodes: the episode engine
  resolves its own prior state at execution time (on by default, disabled via
  `kindling.temporal.revise_persisted`), reconstructs start boundaries for
  persisted open, expired, and synthetically-invalidated episodes, and
  re-emits them with the same `episode_id` when a late real end event
  arrives — the entity's `merge_columns=["episode_id"]` upsert turns the
  re-emit into an in-place revision; a batch with no new events and no
  evaluation time emits nothing for reconstructed episodes so persisted state
  never regresses;
- opt-in re-pairing of episodes already closed by a real end
  (`late_event_grace_seconds` on `DataEpisodes.episode`): a late end
  earlier than the accepted one, at or after the start, re-pairs the
  episode under the same `episode_id` while the accepted end is within the
  grace period of the evaluation instant, and its determination event is
  revised in place;
- validated conditions ingestion: `ingest_conditions` validates rule rows per
  row (Spark SQL expression parsing, event-type graph cycle rejection,
  duplicate `condition_id`s within a batch), quarantines rejects (returned,
  and appended to
  `kindling.temporal.conditions.quarantine_entity_id` when configured), and
  upserts the well-formed rows — including disabled ones — through the
  conditions entity's SCD2 merge (the app's registered definition of the
  conditions entity when it registered one, the same one the chain reads);
  `validated_conditions_transform` gates a `FileIngestion` file-drop entry
  with the same validation, rejecting a file whole on any invalid row;
- unit, integration, and system coverage for the first executable slice,
  including a Databricks system test (`tests/system/extensions/temporal/`,
  `tests/data-apps/temporal-test-app`) that validates the end-to-end flow,
  validated conditions ingestion with per-row quarantine, and cross-run
  late-end revision (two separate job executions over shared catalog
  storage) on a real workspace, and a streaming driver system test
  (`tests/data-apps/temporal-stream-test-app`) that runs the stream pipe
  over two Delta sources on Databricks, Fabric and Synapse.

## Chained execution

`declare_temporal_chain()` (call it after all `DataEvents`/`DataEpisodes`
declarations) lowers the registered graph into two composite pipes that any
Kindling engine executes as ordinary pipes:

- `temporal.chain.events.<chainid>` — reads the base events' driving entities
  (each watermarked independently) and the conditions current view; computes base
  envelopes, condition boundary passes, and episode-determination events as
  in-memory generation strata, feeding determination events back into
  further condition passes until quiescence (capped by
  `kindling.temporal.max_generations`); sole writer of the events entity.
- `temporal.chain.episodes.<chainid>` — reads the events entity
  (watermarked); pairs boundaries per episode declaration against prior
  state; sole writer of the episodes entity.

Compared with running the per-declaration pipes: higher-order conditions
converge in one run instead of one scheduled run per generation, the events
table has a single writer and no in-graph self-reads (the shape SDP/Lakeflow
engines require), only true boundary inputs carry watermark cursors, and
determination events derive from the same pre-revision prior state as the
episode rows. The per-declaration pipes remain registered and independently
executable; the chain is an alternative lowering over the same metadata.
Multi-source chains need no staging entity and no engine opt-in.

## Streaming execution

`collapse_temporal_stream()` (call it after all declarations) lowers the
graph into one streaming pipe, `temporal.stream.<chainid>`, that owns both
temporal tables. Run it with the streaming orchestrator:

```python
from kindling.apps import run_streaming_app
from kindling_ext_temporal import collapse_temporal_stream

collapse_temporal_stream("default")
run_streaming_app(["temporal.stream.default"], streaming_options={
    "temporal.stream.default": {"trigger": {"processingTime": "30 seconds"}},
})
```

The stream reads only the base events' driving entities. Each micro-batch
runs the same computation as the chain pipes (base envelopes, condition
passes and determination events to quiescence) and merges events, then
episodes. Synthetic boundaries are evaluated against the micro-batch's
max `event_ts`, the batch chain's default. Table-sourced rules are read per
micro-batch, so a rule ingested with `ingest_conditions` applies from the
next new micro-batch without a restart; a retried micro-batch keeps the
rule version its first attempt used (pinned under the query checkpoint in
`temporal_batches/`). The callback needs no DI container, so it runs under
Spark Connect too; base-event transforms and registry predicates defined in
app modules (including ones wrapped in `functools.partial`) travel to the
worker by value.

Rules for the streaming pipe:

- Run either the stream or the batch chain for a set of temporal tables,
  never both at once. `collapse_temporal_stream` unregisters the
  per-declaration and batch chain pipes in this process; nothing guards
  other processes.
- `kindling.temporal.evaluation_time` must be unset: a fixed instant would
  freeze expiry for the life of the query, so the query refuses to start.
- The temporal entities must be Delta and must not be derived datasets
  (`dataset.kind='derived'`); the query refuses to start otherwise. It
  writes through the registered definitions of the events and episodes
  entities, so an app's own registration (destination, provider,
  `read_only`) applies, as it does for the batch chain.
- Idle ticks are opt-in (`kindling.temporal.streaming.tick.enabled`). With
  them on, the stream also reads a `rate-micro-batch` source, so a trigger
  fires at the trigger interval even when no data arrives. A trigger with
  only the tick row evaluates expiry at the wall clock minus
  `kindling.temporal.streaming.tick.lateness_seconds`, pinned per
  micro-batch so a retry uses the same instant, and writes only episodes
  whose state changed (in practice, new expiries and their `.expired`
  events). A trigger with data ignores the tick row. With ticks off, an open
  episode expires only when a later micro-batch arrives. Ticks are for
  processing-time triggers: an `availableNow` run gets a single tick row.
  Turning ticks on or off changes the query's sources, so it needs a new
  checkpoint.
- Expiry windows must be longer than a micro-batch: a real end in flight
  waits at least one batch, so a shorter window expires episodes whose end
  is on its way (each costs an `.expired` and a corrective `.closed` event).
  The stream logs a warning when a batch takes longer than the shortest
  `expires_after_seconds` among the chain's episodes.
- Switching drivers hands the cursors over, so neither side reprocesses
  from the start (the batch side means the chained lowering,
  `collapse_temporal_chain`):
  - **Batch to stream.** A stream with no checkpoint offsets starts each
    Delta driving source just after the batch events pipe's cursor on it. A
    cursor at the source's latest version re-reads that one version: Delta
    cannot start a stream at a version that does not exist yet. A source
    with no cursor starts from its full snapshot. The query refuses to start
    (`TemporalHandoffError`) while the batch episodes pipe has unread events,
    because the stream folds only its own events into episodes; finish the
    batch chain first. An existing checkpoint always resumes from its own
    offsets, so to go back to streaming from the batch position, start with
    a new checkpoint.
  - **Stream to batch.** Stop the query, then call
    `handoff_temporal_stream_to_batch(chainid)` on the driver before the
    batch chain runs. It writes each driving source's cursor (the last
    version the stream fully consumed; a version it stopped partway through
    is re-read) and the batch episodes pipe's cursor on the events table. A
    source still in its initial snapshot gets no cursor, so the batch run
    does a full initial load. It refuses when the checkpoint has a
    micro-batch that started but did not commit; restart the stream (an
    `availableNow` run drains it), stop it, and hand off again. Stopping with
    an `availableNow` run keeps the re-read small.
  - The re-reads are absorbed by the key-based merges. Other streaming
    sources (Event Hubs, Kafka) have no cursor mapping: they start from
    their configured position and rely on the same idempotent merges.

## Configuration

- `kindling.temporal.evaluation_time` — optional explicit evaluation time for
  synthetic episode boundaries (expiration and max-duration invalidation) in
  batch views. A per-execution `temporal_evaluation_time` keyword argument to
  a temporal pipe's `execute` overrides it. When neither is set, the bounded
  input horizon (the batch's maximum `event_ts`) is used.
- `kindling.temporal.revise_persisted` — set to `false` to disable the prior
  episode-state read entirely; episode pipes then compute a pure batch view.
  Defaults to enabled.
- `kindling.temporal.conditions.quarantine_entity_id` — optional entity id for
  rejected condition rows; when set, `ingest_conditions` appends quarantined
  rows (condition id, errors, raw row, timestamp) there. Unset: rejects are
  only returned in the ingestion result.
- `kindling.temporal.max_generations` — cap on the chained lowering's
  feedback iterations (default 10); the chain stops earlier on quiescence. A
  per-execution `temporal_max_generations` keyword argument overrides it.
- `kindling.temporal.streaming.tick.enabled` — add idle ticks to the stream
  pipe, so expiry is evaluated even when no data arrives (default `false`).
- `kindling.temporal.streaming.tick.lateness_seconds` — seconds subtracted
  from the wall clock on a tick-only trigger (default `0`). Set it to the
  sources' typical end-to-end lag, so an episode whose real end is in flight
  is not expired first.

## Revision semantics

Episodes ended by a real end event are terminal by default: revision
reconsiders only persisted episodes whose end is synthetic (expired,
invalidated past max duration) or absent (open). A late-arriving end event
that is earlier than an already-accepted real end does not reopen or re-pair
a closed episode.

Declare `late_event_grace_seconds` on an episode to re-pair them instead.
A batch whose end event for a subject falls at or after an episode's start
and before its accepted real end re-pairs the episode to the earliest such
end, keeping its `episode_id`, while the accepted end is within the grace
period of the evaluation instant (the per-execution or configured
evaluation time, else the batch's max `event_ts`). Past the grace period a
real end is final, so only recently closed episodes are rescanned. The
episode's `.closed` determination event keeps its `event_id`, so the merge
revises its `event_ts` and payload in place, and boundaries that
higher-order conditions derived from it follow. A re-pair can also change
the duration-bound verdict (a closed episode can become `invalidated` for
`min_duration_seconds`, or the reverse); the determination event of the
earlier verdict then stays as history beside the new one. The Databricks SDP lowering
recomputes episodes from every event, so there an earlier end re-pairs at
any lateness, with or without the setting.

Prior
determination events (for example an expiration event later superseded by a
real close) remain in `silver.events` as history; the corrective event is
emitted alongside them with its own deterministic `event_id`.

Prior state is an execution-strategy concern this extension owns, not a
declared dataflow dependency: episode pipes declare only the events entity as
input, and the engine resolves persisted episode state itself at execution
time — a keyword argument named after the episodes entity (tests, manual
runs) wins, the `kindling.temporal.revise_persisted` config key can disable
the read, and otherwise the episodes entity is read through its provider when
it exists. A first run therefore proceeds with no prior state instead of
failing on a read of the table it is about to create. The pipes carry a
`temporal.reads_prior_state` tag so lineage tooling can see the feedback
loop the pipe graph deliberately does not schedule around. (A pipe that does
declare its own output as an input — the determination pipe writes and reads
`silver.events` — is prior-state feedback too; `PipeGraphBuilder` skips such
self-edges instead of reporting a cycle.)

Known limitations:

- episode rows persisted before the schema carried `start_generation` are
  reconstructed at generation 1; determination events for that legacy cohort
  can understate generation, and revision writes the fallback back to the
  row;
- revision re-emits refresh `created_at` (the upsert updates all columns), so
  a revised episode does not retain its original creation timestamp.

## Lifecycle identity

`episode_id` is deterministic from the episode definition and start boundary,
not from the eventual end boundary. That lets a materialized open episode keep
the same identity when a bounded batch view later marks it expired or closes it
with a real end event. End-boundary changes update lifecycle fields such as
`end_event_id`, `end_time`, `status`, `close_reason`, and `duration_ms`; they
do not create a different episode identity.

## Not yet implemented

- re-pairing a closed episode past its `late_event_grace_seconds` (or at
  all, when the episode declares none);
- late-event grace windows, watermarks, and replay/backfill semantics;
- a sub-second stateful streaming tier;
- multi-generation orchestration beyond one condition-engine pass;
- interval hierarchy and temporal-relation reasoning;
- aggregation, correlation, and inference-derived event paths;
- a `kindling conditions set/remove` CLI on top of `ingest_conditions`;
