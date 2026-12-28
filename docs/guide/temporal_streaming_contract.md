# Temporal Execution Contract

The contract for how the temporal extension (`kindling_ext_temporal`)
processes events into conditions and episodes: ordering, incrementality,
open-episode state, late events, synthetic boundaries, and closure. This
documents the behavior of the implemented bounded engine and states, where
relevant, what the streaming driver changes. The streaming driver is a
`foreachBatch` driver around this same engine, not a second implementation.
Its design is
[temporal_streaming_driver.md](../proposals/temporal_streaming_driver.md);
data-triggered micro-batches, opt-in idle ticks and the batch/stream
cursor handoff are implemented.

## One engine, two drivers

All episode determination is computed by one bounded engine
(`ConditionEngineRunner`, `EpisodeRunner`): a bounded slice of events plus
persisted episode state in, revised episode rows and determination events
out. A scheduler drives it in batch mode (the chained or per-declaration
pipes). The streaming driver (`collapse_temporal_stream()`, pipe
`temporal.stream.<chainid>`) drives the identical engine, through the same
extracted chain computation, from a Structured Streaming `foreachBatch`
callback; nothing in this contract changes between the two drivers except
who supplies the slice.

`kindling.lakeflow.temporal_mode` is a different axis and does not belong to
this contract: it selects how the Databricks Lakeflow adapter lowers the
event strata (streaming tables and append flows, or materialized views with
batch reads) and changes no runner watermark or incremental behavior. See the
[Databricks extension documentation](../../packages/extensions/kindling_ext_databricks/README.md#temporal-chain-execution-mode).

## Two lowerings, one contract

The declarations lower two ways; both are executed by the ordinary Kindling
engines and both honor this contract:

- **Per-declaration pipes** (one pipe per primitive): generations advance
  one scheduled run per hop, with the events table as the conveyor belt
  between them.
- **Chained pipes** (`declare_temporal_chain()`): one events pipe computes
  all generation strata in memory (feeding determination events back into
  further condition passes until quiescence, capped by
  `kindling.temporal.max_generations`) and persists once; one episodes pipe
  pairs from the persisted events. Higher-order conditions converge in a
  single run; the events and episodes tables each have exactly one writer
  and the graph has no self-reads — the shape declarative engines
  (Lakeflow/SDP) require. Determination events and episode rows derive from
  the same pre-revision prior state, so revision ordering cannot skew them.

## Incrementality ownership — one owner per hop

- The **events driving input** of every temporal pipe is watermarked with
  Kindling's per-reader cursor (pipe input 0, per the runner's
  driving-source convention). Routine runs see only new events. Under the
  chained lowering, only the true boundary inputs carry cursors: the
  chain's driving entity (events pipe) and the events entity (episodes
  pipe); intermediate generations are in-memory strata, never
  persisted-and-re-read.
- **Prior episode state is not a pipe input.** The episode engine resolves
  its own persisted state at execution time (JIT `silver_episodes` keyword →
  `kindling.temporal.revise_persisted` config → provider read guarded by an
  existence check). A first run proceeds with no prior state. The pipes
  carry a `temporal.reads_prior_state` tag so lineage tooling can see the
  feedback loop the pipe graph deliberately does not schedule around.
- Under the streaming driver, the stream's checkpoint owns the
  source→events hop, and there is no events→episodes hop: each micro-batch
  computes events and episodes from one in-memory slice and one prior
  state, and writes events first, then episodes. Prior state is read from
  the episodes table at the start of each attempt. Table-sourced rules are
  read per micro-batch at a version pinned for that batch id, so a retried
  micro-batch reproduces its first attempt's rule set. The stream and the
  batch chain must not run against the same tables at the same time.

## Ordering

- Condition boundary events (`{condition_id}.entered` / `.exited`) are
  emitted at `generation = source generation + 1`. Generations are computed,
  never hand-specified; the event-type graph is validated (cycles rejected)
  before execution.
- Episode pairing is per subject: a start event pairs with the **earliest**
  end event whose `event_ts` is not before the start (ties broken by
  `event_id`).
- `episode_id` is deterministic from the episode definition and the start
  boundary only. End-boundary changes revise lifecycle fields; they never
  change identity.

## Open episode state

A start with no visible end materializes an **open** episode row
(`status = open`, null end fields). Open, expired, and
synthetically-invalidated episodes form the *revisable set*: the engine
reconstructs their start boundaries from the episodes table on later runs so
an incremental batch containing only a late end event can still pair it.

## Synthetic boundaries

With no real end visible, two configured boundaries can close an episode
synthetically, evaluated against the **evaluation time** (resolution order:
per-execution `temporal_evaluation_time` argument →
`kindling.temporal.evaluation_time` config → the bounded input horizon, the
batch's max `event_ts`):

- `expires_after_seconds` → `status = expired`, `close_reason = expiration`.
- `max_duration_seconds` (open past it) → `status = invalidated`,
  `close_reason = max_duration`.

When both are configured, the **earliest synthetic boundary is terminal**:
an episode that expired before its max-duration horizon stays expired in
every later batch view, and vice versa. Closed episodes are also validated
against `min_duration_seconds`/`max_duration_seconds` (real-end
invalidation, `end_event_synthetic = false`).

## Late events

- A late **real end** supersedes a synthetic end: the episode is re-emitted
  with the same `episode_id` as `closed` (or invalidated by duration
  bounds), and the entity's `merge_columns=["episode_id"]` upsert makes the
  re-emit an in-place revision.
- Episodes ended by a **real** end event are terminal unless the episode
  declares `late_event_grace_seconds`. With it, a later-arriving end earlier
  than the accepted one (and not before the start) re-pairs the episode
  under the same `episode_id` while the accepted end is within the grace
  period of the evaluation instant; the `.closed` determination event keeps
  its `event_id` and is revised in place. Past the grace period, or without
  the setting, a real end is final.
- A batch with no new events and no evaluation time emits **nothing** for
  reconstructed episodes: persisted lifecycle state never regresses.
- Duplicate replays of a start event deduplicate against the reconstructed
  state by `event_id`.

## Closure and determination events

Every determination (`closed`, `expired`, `invalidated`) emits an event back
into the canonical events entity: deterministic `event_id`
(type + episode id), `event_class = episode`,
`correlation_id = episode_id`, `event_ts` = the end boundary,
`generation = max(start, end) + 1`. Corrective events (a `.closed` after an
earlier `.expired`) are **appended alongside** the historical ones — the
event log records what was determined and when; the episodes table holds
current lifecycle state.

## Residuals the batch driver does not solve

- **Expiration with zero arrivals**: synthetic boundaries only fire when
  something evaluates the engine. With no new events, run the episode pipes
  on a scheduler tick with an explicit evaluation time (config or
  parameter). The streaming driver solves it with opt-in idle ticks
  (`kindling.temporal.streaming.tick.enabled`): a tick-only micro-batch
  evaluates expiry at the wall clock minus
  `kindling.temporal.streaming.tick.lateness_seconds`, pinned per batch, and
  writes only the episodes it changes. Processing-time expiry can expire an
  episode whose real end is in flight; the late real end then supersedes the
  synthetic one, as above. Without ticks, Spark runs no micro-batch without
  new data, so expiry waits for the next arrival or a batch run with an
  explicit evaluation time while the stream is stopped.
- **Sub-second latency**: out of contract; the proposal tiers it as an
  opt-in stateful-streaming optimization for specific conditions, not the
  default model.
- **Replay/backfill** (business-time condition filtering, cursor resets) is
  specified in the proposal and not yet implemented.
