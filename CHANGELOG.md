# Changelog

All notable changes to spark-kindling are documented here.

## Unreleased

## [0.14.9] - 2026-12-31

### Fixed

- **SDP/Lakeflow: `cluster_columns=["auto"]` requests automatic liquid
  clustering** (#258). The declarative path passed the sentinel through as
  `cluster_by=["auto"]`, clustering on a column named `auto`. On Databricks
  (`engine="databricks_sdp"`) it now declares the table with
  `cluster_by_auto=True`. Declaration fails early with a clear issue when the
  OSS `sdp` engine is asked for it (`auto_clustering_not_supported`), when
  `auto` is combined with `partition_columns`
  (`conflicting_partition_and_cluster_columns`), or when it is mixed with named
  columns (`invalid_auto_cluster_columns`). Named cluster columns are
  unchanged. SDP extension 0.14.4.

## [0.14.8] - 2026-12-30

### Changed

- **A watermarked batch read of an Event Hub entity now says how to read
  incrementally.** A batch pipe with `use_watermark` still reads every event
  the Event Hub retains, on every run, because a Kafka batch read cannot be
  bounded by a saved cursor: it needs a starting offset for every partition.
  Its warning used to say only that watermarking had no effect; it now names
  the fix, a streaming pipe run with `start_pipe_stream(pipeid,
  options={"trigger": {"availableNow": True}})`, whose checkpoint records the
  position in every partition. The data entities guide has a new "Incremental
  Event Hub Reads" section.

### Fixed

- **`StreamingOrchestrator.run()` no longer hangs at shutdown on Spark
  Connect.** When a query was stopped from another thread as a run ended,
  removing the streaming listener could deadlock in PySpark's Spark Connect
  listener bus (PySpark 4.0 to 4.1), and `run()` never returned. This was seen
  on a Databricks Standard access mode cluster. Shutdown now waits at most 10
  seconds for the listener removal, logs a warning if it is still blocked, and
  finishes. Classic Spark sessions are unaffected.

## [0.14.7] - 2026-12-29

### Changed

- **Event Hub: `auto` selects the Kafka transport on every platform**
  (#198, PR 2). On Synapse and Fabric, an Event Hub entity without
  `provider.transport` used the legacy Azure Event Hubs Spark connector; it
  now reads through the Event Hub's Kafka endpoint, as on Databricks. The
  Event Hub system test passed Kafka batch, streaming and pipe reads on
  Databricks, Fabric Runtime 2.0 and Synapse. The provider's transport-neutral
  columns are unchanged, so pipes that read `body` and `enqueuedTime`, or use
  `provider.preprocess`, see the same data. For entities that move:
  - The namespace must be Standard tier or above, and the cluster needs
    outbound access to port 9093.
  - The transport-specific columns change: Kafka's `key`, `topic`,
    `partition` (int), `offset` (long) and `timestampType` (int);
    `sequenceNumber`, `publisher`, `partitionKey`, `properties` and
    `systemProperties` are null.
  - A batch read (`read_entity`) at the default `startingPosition: latest`
    now fails (see the Kafka defaults below); set `earliest`.
  - Spark does not support changing a streaming query's source across
    restarts, and the checkpoint holds Event Hubs connector offsets: start
    the query with a new checkpoint location, choosing `startingPosition`
    for where it resumes.
  - `provider.receiverTimeout` no longer applies.
  - A Lakeflow declaration with `auto` no longer needs
    `kindling.platform.name: databricks` to pass validation.

  Set `provider.transport: eventhubs` to keep the legacy connector for now.
- **Event Hub Kafka transport: safer defaults** (#198, PR 1). These apply
  wherever the Kafka transport runs, which is now every entity that does not
  set `provider.transport: eventhubs`.
  - Reads fail on data loss. `failOnDataLoss` was forced to `false`, which
    silently skipped offsets past the Event Hub's retention; it now
    defaults to `true`. Set `provider.kafka.failOnDataLoss: false` to keep
    the old behavior.
  - A Kafka batch read (`read_entity`) starting at `latest`, the default
    `provider.startingPosition`, now fails with a clear error before
    loading; Spark rejected that range anyway. Set
    `provider.startingPosition: earliest` or
    `provider.kafka.startingOffsets` for batch reads.
  - `$Default` is no longer sent as `kafka.group.id`. Spark generates a
    unique group per query and the checkpoint records progress, so queries
    no longer share a group by accident. A named
    `provider.eventhub.consumerGroup` still becomes `kafka.group.id`, with a
    warning that concurrent queries must not share it.
  - The SASL login module follows the runtime: the Databricks-shaded class
    on Databricks, the Apache Kafka class on Synapse, Fabric and other
    runtimes, where the shaded class does not exist.
    `provider.kafka.loginModule` overrides it.
  - The connection string is used as supplied. `EntityPath` is no longer
    appended for Kafka; an Event Hub-scoped connection string keeps its own.
    When `provider.eventhub.name` is unset, `EntityPath` names the Event
    Hub, and the two must match when both are set.
  - `check_entity_exists` validates the streaming configuration, so a
    stream-only entity starting at `latest` is valid.

### Deprecated

- **Event Hub `provider.transport: eventhubs`.** The legacy Azure Event Hubs
  Spark connector still reads when selected explicitly, but reading or
  checking the entity logs a warning naming the Event Hub and
  `provider.transport: kafka` as the replacement. Synapse and Fabric deprecate the connector and Databricks
  runtimes do not include it; Lakeflow declarations already reject it.

## [0.14.6] - 2026-12-28

### Added

- **Temporal: late, earlier real ends re-pair closed episodes** (#206).
  `DataEpisodes.episode(late_event_grace_seconds=...)` now takes effect: a
  batch with an end event earlier than an episode's accepted real end, and
  not before its start, re-pairs the episode under the same `episode_id`
  while the accepted end is within the grace period of the evaluation
  instant (the evaluation time, else the batch's max `event_ts`). The
  `.closed` determination event keeps its `event_id` and is revised in
  place, and higher-order boundaries derived from it follow. Only episodes
  closed within the grace period are rescanned. Without the setting, a real
  end stays final, as before. The decorator rejects a negative or non-int
  value.

### Changed

- **Temporal: the chain skips the batch-closed reconstruction** (#397,
  Phase 2). The chain computes determination events before it writes
  episodes, against pre-revision priors, so it no longer reconstructs
  episodes already closed by a real end in the batch. That removes a
  semi-join of every real-closed episode against each batch's end events,
  the one per-trigger cost that grew with total episode history. It applies
  to the batch chain and the streaming driver; the per-declaration lowering
  keeps the reconstruction. Output is unchanged, including on a retried
  micro-batch. Temporal 0.14.4.

### Fixed

- **Generated projects build pax sdists.** `kindling repo init` and
  `kindling package init` scaffolds, and projects converted by
  `scripts/migrate_domain_project_to_uv.py`, pinned
  `uv_build>=0.12.5,<0.13.0`, which writes GNU tar headers into sdists. They
  now pin `uv_build>=0.14,<0.15`, like Kindling's own packages, so their
  sdists use the pax format PyPI will require.
  CLI 0.14.6.

## [0.14.5] - 2026-12-27

### Added

- **Temporal: idle ticks for the streaming driver** (#397, Phase 2). Set
  `kindling.temporal.streaming.tick.enabled: true` and the
  `temporal.stream.<chainid>` pipe also reads a `rate-micro-batch` source, so
  a trigger fires at the trigger interval even when no data arrives. A
  trigger with only the tick row expires open episodes past their horizon
  at the wall clock minus `kindling.temporal.streaming.tick.lateness_seconds`
  (default 0), pinned per micro-batch so a retry uses the same instant, and
  writes only the episodes whose state changed; one that expires nothing
  writes nothing. Triggers with data ignore the tick row. The stream also
  logs a warning when a micro-batch takes longer than the shortest
  `expires_after_seconds` among the chain's episodes. Ticks are off by
  default; turning them on or off needs a new checkpoint.
- **Temporal: batch/stream cursor handoff** (#397, Phase 2). A
  `temporal.stream.<chainid>` query with no checkpoint offsets starts each
  Delta driving source just after the batch chain's cursor on it, instead of
  reprocessing the full snapshot, and refuses to start
  (`TemporalHandoffError`) while the batch episodes pipe has unread events.
  After stopping a stream, `handoff_temporal_stream_to_batch(chainid)` writes
  the batch chain's cursors from the checkpoint's last committed offsets; it
  refuses a checkpoint with an uncommitted micro-batch. A cursor at a
  source's latest version, or an offset partway through a version, re-reads
  that version, which the merges absorb.
- **Core: stream start positions from batch cursors.** Pipes can set
  `stream_read_options_builder`, which the streaming starter calls before
  opening the driving streams to choose each one's read options. Providers
  can implement `StreamCursorEntityProvider` to translate between their
  watermark cursor and a stream position; `DeltaEntityProvider` does.
  `kindling.pipe_streaming.read_checkpoint_offsets` reads a checkpoint's
  offset and commit logs.

### Changed

- **Source distributions are pax tar archives.** PyPI warned that it will
  require sdists in the pax tar format; `uv_build` before 0.14 wrote GNU tar
  headers, so every 0.14.4 sdist was GNU. All packages now build with
  `uv_build>=0.14,<0.15`, and `poe build` fails if an sdist is not pax.
  Because the rebuilt sdists differ from the ones on PyPI, the published
  extensions get patch versions: SDP and Databricks 0.14.3, Cosmos DB and
  OpenTelemetry Azure 0.14.2, Temporal 0.14.3. No code changed; wheels are
  unaffected apart from their recorded generator version.
- **Temporal requires runtime 0.14.5.** The Temporal extension's requirement
  moves from `spark-kindling>=0.14.4,<0.15` to `>=0.14.5,<0.15`: the cursor
  handoff registers `stream_read_options_builder` on the streaming pipe,
  which earlier runtimes do not have.

## [0.14.4] - 2026-12-23

### Added

- **Streaming pipes can own their sink.** A pipe that sets
  `stream_sink_builder` gets its transformed stream handed to the
  `foreachBatch` callback the builder returns, instead of merging or
  appending into `output_entity_id`. This is for sinks that are not one
  provider's merge or append, such as writing two entities from one
  micro-batch. The starter still does the streaming reads, the provenance
  drop and the derived-sink guard, and forwards `trigger` and `query_name`.
- **Prepared Delta merges and reads for `foreachBatch` callbacks.**
  `DeltaEntityProvider.prepare_batch_merge(entity)` returns the per-batch
  merge that `merge_as_stream` runs, and `prepare_batch_read(entity)` returns
  a reader that can pin a table version. Both are resolved on the driver and
  need no DI, so they work inside a Spark Connect `foreachBatch` worker.
  Check support with `is_batch_merge_preparable` and
  `is_batch_read_preparable`. `merge_as_stream` behaves as before.
- **Temporal: streaming driver** (#397, Phase 1). `collapse_temporal_stream()`
  lowers the temporal declarations into one streaming pipe,
  `temporal.stream.<chainid>`, that keeps events and episodes current as
  sources arrive. Run it with `run_streaming_app`. Each micro-batch runs the
  same chain computation as the batch chain and writes events, then episodes,
  so a replayed micro-batch changes nothing. Table rules apply from the next
  micro-batch without a restart. It works under Spark Connect. Not yet: idle
  ticks (expiry with no new data still needs a scheduled batch run) and
  cursor handoff between the batch chain and the stream. The stream and the
  batch chain must not run against the same tables at once.

### Changed

- **Temporal extension 0.14.2 requires `spark-kindling` 0.14.4 or later.**
  Its streaming driver uses the streaming sink and prepared Delta merges
  and reads added to the runtime in 0.14.4.

### Fixed

- **Temporal: a later run no longer reopens an expired episode** (#399). An
  episode closed synthetically (expired, or invalidated past
  `max_duration_seconds`) went back to `open` when a later run's horizon fell
  before its synthetic end, for example a run after an evaluation-time tick
  that carried only late events, while its `.expired` or `.invalidated`
  event stayed in the events table. Re-running the slice that holds the
  start did the same. Such an episode now changes only when a real end pairs
  with it; a late real end still closes it under the same `episode_id` and
  emits the corrective determination event. A run whose evaluation time
  lies past the synthetic end no longer re-emits the unchanged episode row.
- **Temporal: the chain's events output can be persisted again** (#411).
  Writing or checkpointing the `temporal.chain.events.<id>` output failed
  on Spark 3.5 and 4.0 with `NoSuchElementException: key not found:
  subject_type#..` in `Union.rewriteConstraints`, because Spark carried
  constraints onto the checkpointed strata that referenced attributes they
  do not output. The chain now takes its internal checkpoints with
  constraint propagation off for that call only, so they carry no
  constraints; the session setting is restored right after.
- **Temporal: `ingest_conditions` writes where the chain reads** (#415). An
  app that registered the conditions entity itself, with its own provider
  tags, table name or path, had its rules merged into the resolver's default
  definition instead, so the chain and the condition engine read an empty
  table and nothing reported an error. The merge now goes to the registered
  definition when there is one, as the quarantine write already did.

## [0.14.3] - 2026-11-13

### Fixed

- **0.14.2 reaches PyPI.** 0.14.2 was released on GitHub but not published
  to PyPI: the Cosmos DB and OpenTelemetry Azure extensions kept version
  0.14.0 although their packaging changed (the `uv_build` build requirement
  allows `<0.14`, was `<0.13`), so their rebuilt 0.14.0 files differed from
  the ones on PyPI and the publish was refused. They are now 0.14.1, and
  0.14.3 carries everything in 0.14.2 to PyPI. No code changed.

## [0.14.2] - 2026-11-12

### Added

- **Provenance `input_versions` (phase 2).** A stamped batch write records
  the version of each input its pipe read, in the stamp's `input_versions`
  map. A watermarked input records the cursor its read covers. A Delta input
  is read pinned at the table version it records (time travel), so the
  stamp names exactly the snapshot the pipe read, even when a commit lands
  before the write; if the version lookup fails, the input is read normally
  and left out. Inputs of other providers are left out, and streaming and
  SDP stamps keep the map null. Reads only pin when the pipe's output is
  stamped. Providers can offer versioned reads with the new
  `VersionedReadableEntityProvider` interface; `ResolvedRead` gains an
  optional `version`.
- **Untested-runtime warning (runtime manifest phase 2).** The runtimes
  Kindling is system-tested on (Databricks Runtime 17.3 LTS, Fabric Runtime
  2.0, Azure Synapse Spark 3.5) and the key packages each ships now live in
  the wheel as `kindling.supported_runtimes`; the CI extension check reads the
  same list. At startup the runtime manifest records how the running runtime
  compares (`runtime_match`: `tested`, `partial`, `untested` or `unchecked`),
  shown on the manifest's INFO line and span. Bootstrap warns on an untested
  runtime (another DBR version, serverless, another platform) and when a key
  package or Python differs from the closest tested runtime at major.minor,
  naming the packages. Vendor builds compare by their base release, conda
  date-versioned builds are skipped, and standalone is never warned about.
- **`system.runs` (runtime manifest phase 3).** With `kindling.runs.enabled:
  true`, each initialization gets a row in the `system.runs` Delta table
  (stored like `system.watermarks`): inserted as `running` when
  initialization completes and updated to `succeeded` or `failed` (end time,
  error, executor run ids) when an auto-run app ends. It holds the app,
  platform, runtime and version fields, `runtime_match`, both fingerprints
  and the full runtime manifest as JSON, and joins to provenance stamps on
  `run_id`. Off by default; a failed write is only a warning.

### Changed

- **Fabric Runtime 2.0 replaces Runtime 1.3.** Kindling is
  system-tested on Fabric Runtime 2.0 (Spark 4.1, Python 3.13) and no longer
  supports Runtime 1.3. The `fabric` extra no longer caps `azure-core` below
  1.31 (Runtime 1.3 shipped 1.30.2; Runtime 2.0 ships 1.39.0, which the cap
  would have tried to downgrade), and neither does `spark-kindling-sdk`. The
  extra is kept, empty, so `spark-kindling[fabric]` installs keep working.
- **Spark 4 in the `standalone` and `all` extras.** `pyspark` and
  `delta-spark` are allowed up to `<5.0.0` (was `<4.0.0`), so a local
  install can use Spark 3.4-3.5 or 4.x, matching the runtimes Kindling
  runs on (Synapse on Spark 3.5; Fabric and Databricks on Spark 4). Their
  `pandas` and `pyarrow` floors rise to `>=2.2.0` and `>=15.0.0`, what
  `pyspark` 4.1 needs. New `kindling new` packages get the same
  requirements in their `dev` group.
- **Supported-runtime manifest updated.** `fabric2.0` (Fabric Runtime 2.0:
  Spark 4.1, Python 3.13, azure-core 1.39.0, OpenTelemetry 1.16.0) replaces
  `fabric1.3`. The `synapse3.5` entry now lists what the runtime actually
  ships (azure-core 1.35.0, OpenTelemetry 1.36.0, protobuf 4.25.3, pyarrow
  19.0.0, ...); it listed newer versions than the pools run, so every Synapse
  run warned that its runtime differed.
- **The OpenTelemetry Azure extension installs on Fabric Runtime 2.0.** The
  runtime ships OpenTelemetry 1.16, older than the extension supports
  (>=1.20), and the bootstrap pinned it, so the install failed and was
  retried without pins. A tested runtime can now list shipped packages an
  install may upgrade (`SupportedRuntime.replaceable`); on Fabric the bootstrap
  leaves OpenTelemetry unpinned (only `mlflow-skinny` depends on it there,
  `>=1.9.0,<3`), and the CI extension check does the same. The runtime
  manifest records such an upgrade without calling the runtime untested.
- **Watermarks record the executor run id.** The watermark aspect saves the
  executor's run id (the provenance stamps' `execution_id`) as
  `last_execution_id`, instead of a fresh uuid that linked to nothing. A
  save outside an executor still gets a fresh id.

### Fixed

- **The Fabric SDK's log stream waits for an app's last output.** When a job
  reached a terminal state, `stream_stdout_logs` read stdout once and
  stopped, but on Fabric Runtime 2.0 the last seconds of output can arrive
  tens of seconds later, so a passing app's final markers were missed. It
  now keeps reading until the bootstrap reports the app's end, for up to 180
  seconds. A job with no Livy session to read from skips the wait.
- **Databricks apps no longer stall about 80 seconds per missing optional
  file.** When `dbutils` couldn't read an `abfss://` file, the Databricks
  platform fell back to the ADLS SDK, even when the file simply didn't exist.
  On a cluster with no Azure credential, that fallback's
  `DefaultAzureCredential` waits out its managed identity retries (about 80
  seconds) before failing, so every optional file an app doesn't ship (app
  manifest, settings overlays, `requirements.txt`, `lake-reqs.txt`) added
  that wait to each app run: about 5.5 minutes for a typical app. A missing
  file or directory is now reported at once, and after one ADLS SDK
  authentication failure the fallback is skipped for the rest of the process
  (unless a storage key is set). `list()` cross-checks an `abfss://` listing
  with the ADLS SDK only when a storage key or an Azure client credential is
  configured, so listings (file ingestion, app dependencies) no longer pay
  that wait either.
- **Streaming a Synapse job's logs no longer waits 10 minutes after the job
  ends.** Once a batch finished, the SDK's `stream_stdout_logs` waited up to
  600 seconds for the app's own output to appear, stopping early only on a
  `TEST_ID=` or `BOOTSTRAP SCRIPT` line. An app that logs neither waited the
  full 600 seconds, even with the bootstrap's completion line already read.
  The bootstrap's "App '...' completed successfully" line and its failure
  lines now end the wait too.
- **Fabric jobs no longer drop settings whose values contain spaces.** Fabric
  splits a Spark job definition's command line on whitespace and passes quote
  characters through literally, so a `config_overrides` value with a space
  (a list or JSON value, `@secret my-secret`) arrived at the bootstrap in
  pieces and was silently ignored. The SDK now sends such a value as JSON with
  its spaces escaped, which the bootstrap already decodes; values without
  whitespace are sent as before.
- **`spark_configs` passed in a Fabric job's `config_overrides` now reach
  Spark.** The SDK flattened nested overrides into dotted keys, so
  `{"spark_configs": {"spark.sql.x": "1"}}` arrived as
  `spark_configs.spark.sql.x` and nested back as `spark -> sql -> x`: the
  bootstrap then set one bogus `spark` conf instead of `spark.sql.x`.
  `spark_configs` is now sent whole.
- **`kindling migrate` no longer plans removing framework-owned columns.**
  It compared tables with the declared schema only, so on an existing table
  it planned a destructive removal of the SCD2 temporal columns
  (`__effective_from`, `__effective_to`, `__is_current`), surrogate key columns
  and the provenance column; `migrate apply --destructive` would have dropped
  them. It now compares with the schema the framework creates. A missing
  provenance column is planned as a safe addition, so `schema.drift: fail`
  entities can turn provenance on. A missing SCD2 temporal or surrogate key
  column is a plan error that asks for a rebuild, since adding it would leave
  existing rows null. Plan errors are reported as "have plan errors" (was
  "could not be inspected").

### Removed

- **`kindling.lakeflow.allowed_apps` and `LakeflowAppNotAuthorizedError`.**
  The allowlist was set in the same pipeline-configuration block as
  `kindling.data_app`, so it could never authorize anything the selecting
  party did not already control. The selector no longer reads the key; a
  pipeline that still sets it is unaffected. Remove the key from bundle and
  Terraform pipeline configuration when convenient.
- Config-key and tag-name constants are no longer part of the extension
  package APIs. Core kindling spells these keys as literals or module-local
  names and never exports them; the extensions now do the same. Removed from
  package roots: `kindling_ext_databricks` (`ALLOWED_APPS_CONFIG_KEY`,
  `APP_ENTRY_POINT_GROUP`, `DATA_APP_CONFIG_KEY`), `kindling_ext_sdp`
  (`ADAPTER_TIER_CONFIG_KEYS`, `DATASET_TYPE_CONFIG_KEY`, `DATASET_TYPE_TAG`),
  `kindling_ext_temporal` (`AUTOCOLLAPSE_CONFIG_KEY`,
  `MAX_GENERATIONS_CONFIG_KEY`, `QUARANTINE_ENTITY_CONFIG_KEY`,
  `TEMPORAL_LOWERING_TAG`, `TEMPORAL_LOWERING_DECLARED`,
  `TEMPORAL_LOWERING_CHAIN`). Constants that were imported across modules
  (`MAX_GENERATIONS_CONFIG_KEY`, `AUTOCOLLAPSE_CONFIG_KEY`,
  `TEMPORAL_LOWERING_*`, `ADAPTER_TIER_CONFIG_KEYS`) are deleted outright and
  spelled inline where used. Nothing in-tree imported any of these from a
  package root. The Databricks extension 0.14.1 and earlier did import
  `MAX_GENERATIONS_CONFIG_KEY` from `kindling_ext_temporal.chain`, so it
  can't declare a temporal chain on Lakeflow with Temporal extension 0.14.1:
  upgrade the Databricks extension to 0.14.2 along with it.

## [0.14.1] - 2026-10-27

### Added

- **Runtime manifest (phase 1).** Each `initialize_framework` builds a
  `RuntimeManifest` (`kindling.runtime_manifest.get_runtime_manifest()`):
  a per-initialization `run_id` and the executor run ids made under it, the
  platform and runtime version, Spark/PySpark/Delta/Python versions, the
  Kindling version requested (e.g. `latest`) and resolved, the loaded
  extensions, the app, the key runtime packages, every package an install
  added or replaced (with what caused it), and a runtime and a package
  fingerprint. Bootstrap logs it on one INFO line and emits a scalar-only
  `runtime_manifest` span right after initialization, before an auto-run
  app. Batch and streaming provenance stamps now carry its `run_id`. App
  dependency installs report what they changed; pinning the key packages
  there is opt-in with `kindling.apps.pin_runtime_packages: true`.

- **Provenance stamping (phase 1).** An output entity can carry a nullable
  `__provenance` struct column naming the pipe, run and inputs that wrote each
  row: `pipe_id`, `pipe_name`, `run_id` (the runtime manifest's; null for
  SDP), `execution_id` (the executor's run id), `persist_id`,
  `processed_at`, `mode` (`batch`/`streaming`/`sdp`), app, environment,
  platform and Kindling version, `input_entity_ids`, `input_versions`
  (reserved, null), an allow-listed `tags` map and `schema_version`. Turn it
  on project-wide with the `kindling.provenance.*` settings block (the
  lowest-precedence default for Delta and memory entities; read-only, SQL,
  SCD2 companion and `system.*` entities are skipped) or per entity with
  `provenance.enabled` / `provenance.column` / `provenance.pipe_tags` tags; an
  entity opts out with `provenance.enabled: "false"`. The batch persist step
  (after the surrogate key step), the streaming start and the SDP dataset
  builder (declaration-time literals) stamp the output. The column is written
  with every row write and never counts as a change: a provenance-only
  difference opens no SCD2 version, triggers no SCD2 in-place update and no
  SCD1 update under `scd.untracked`, so enabling it on an existing SCD2 table
  re-versions nothing; an SCD2 close keeps the closed version's stamp. AUTO
  CDC lists it in `track_history_except_column_list` when the entity has no
  `scd.tracked` allow-list. Downstream reads drop an input's stamp unless the
  pipe lists the input in `provenance.keep_inputs`. Custom surrogate key
  generators never see it in `ctx.columns`. Pipe tags that held a resolved
  secret are never copied into the stamp. `StreamingOrchestrator` emits new
  `streaming.pipe_starting` and `streaming.pipe_start_failed` signals around
  each pipe's start.

### Changed

- **Pre-1.0 versioning is shifted one place right**: a `0.MINOR` release may
  break things, and a `0.x.PATCH` release brings features and fixes. This
  release adds features as 0.14.1 for that reason. `poe version --bump_type
  patch_rc` cuts a patch release candidate (0.14.0 -> 0.14.1rc1; rcN ->
  rc(N+1)).
- **The single-process test run no longer runs out of memory.** Tests now
  release JVM state that outlived them: Delta's static `DeltaLog` cache, stopped
  sessions held by AQE and broadcast pool threads, and each test's temp views.

### Fixed

- `streaming.orchestrator_stopped` carried `run_id=None` and
  `stopped_query_count=0`: the payload was read after `stop()` had reset the
  run state. It now names the run it stopped.

## [0.14.0] - 2026-10-21

### Added

- **Surrogate keys.** An entity declares key columns with tags and the
  framework computes them: `surrogate.column` (on an SCD2 entity, the version
  key) and `surrogate.durable_column` (SCD2 only; the same for every version),
  with `surrogate.strategy` `hash` (default: lowercase sha256 hex), `uuid5`
  (RFC 4122, identical to Python's `uuid.uuid5`, needs
  `surrogate.uuid.namespace`) or `custom`. Inputs are `surrogate.from`
  (default `merge_columns`, in declared order), plus effective_from for an SCD2
  version key, with an optional `surrogate.namespace`. Every strategy hashes
  one canonical string, the `v1` encoding: column names are not part of it,
  NULL and empty string differ, separators can't collide, decimals are plain
  at their declared scale, and timestamps are UTC microseconds, so keys don't
  depend on the session timezone. The encoding is recorded in the
  `surrogate.encoding` tag and the Delta table property
  `kindling.surrogate.encoding`. Key columns are added to the table schema
  when not declared (`nullable=False`, field metadata `kindling.surrogate`).
  Keys are insert-only: SCD2 keys are minted inside the Delta and memory
  merges on inserted rows, from the stored effective_from, and are never
  tracked, never updated in place (also under `scd.tracked`) and never touched
  by a close; a keyed (SCD1) merge's update leaves them alone. Other entities
  get keys in the persist step, after every `persist.before_persist` handler
  (so a handler that normalizes an input changes the key too), and when a
  streaming pipe starts. An SCD2 version key without `scd.sequence_by` logs a warning
  (keys are not reproducible on a rebuild);
  `surrogate.require_reproducible: "true"` makes it an error. Registration
  validates the tags, input types and key placement; `uuid4`, `identity`,
  `md5`, `xxhash64`, the binary format and normalization are rejected as not
  yet supported. `DataEntities.entity(surrogate_key=..., durable_key=...)` is
  sugar for the column tags.
- **Custom surrogate key generators.** `@SurrogateKeyGenerators.register(name,
  deterministic=True, output_type=...)` registers a function that builds the
  key Column from a `KeyContext` (bound columns, `effective_from`, `kind`,
  `options` from `surrogate.generator.<option>` tags, and the `v1`
  `canonical()` / `hash()` helpers). Names resolve at `ensure_destination`
  (an unknown name lists the registered ones); a streaming merge carries the
  resolved function into its micro-batch callback (pickled by value), so it
  also works under Spark Connect, where the callback's process never ran
  bootstrap. Only deterministic generators are accepted for now.
  `assert_generator_deterministic(generator, sample_df)` checks one in tests.
  Surrogate keys are not lowered to SDP/Lakeflow yet: declaring a pipe whose
  output carries `surrogate.*` tags fails validation
  (`surrogate_keys_not_lowered`).
- **Kindling is published to PyPI.** `pip install 'spark-kindling[standalone]'
  spark-kindling-cli` now works without release URLs. Published:
  `spark-kindling`, `spark-kindling-cli`, `spark-kindling-sdk` and the
  Databricks, SDP, Cosmos DB, Temporal and OpenTelemetry Azure extensions;
  the ADX, Databricks Auto Loader and visualization extensions remain on
  GitHub Releases only. Releases upload from CI after every gate passes,
  through PyPI trusted publishing; release candidates go to TestPyPI.
  GitHub Releases keep carrying the same wheels; sdists are published to
  PyPI only.
  The upload refuses a package whose files changed under an already
  published version (bump the extension's version when its code changes).
- `kindling env update` / `env add` / `env bootstrap` take `--source
  auto|pypi|github`.
- **`scd.untracked` entity tag: columns that never count as a change.** A
  comma-separated list of column names, the exclude-list counterpart of
  `scd.tracked` (an entity may declare one or the other, not both). On an
  SCD2 entity (`scd.type: "2"`) a change only to untracked columns, or only
  to the `scd.sequence_by` column, updates the current version in place
  (`__effective_from` and `__is_current` stay as they are); a tracked change
  still closes the current version, which keeps the untracked values it
  had, and opens a new one. On an entity without `scd.type`, the keyed merge
  rewrites a matched row only when a non-key, non-untracked column differs
  (compared null-safely); without the tag every matched row is rewritten, as
  before. Delta and memory providers, batch and streaming merges.
  Registration rejects a business key, an SCD2 temporal or reserved column,
  a column missing from the declared schema, or a list that leaves no
  tracked column.

### Changed

- **SCD2 merges take one row per business key per batch.** With
  `scd.sequence_by`, a batch carrying several rows for one key is collapsed
  to the latest row by sequence (the convention streaming merges already
  apply per micro-batch), on both providers; the Delta merge used to fail
  with `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` when two of
  them were newer than the current version, and the memory merge copied the
  current version once per row (so two stale events left two identical
  current versions). Without `scd.sequence_by`, exact duplicate rows collapse
  to one, and a key whose rows differ is rejected with an error naming it
  (nothing orders them).
- **SCD2 effective_from is staged once per merge.** Without
  `scd.sequence_by`, the Delta SCD2 merge now captures one processing-time
  instant on the driver (as the memory provider already did) and stages it as
  a column that the insert, the close and surrogate version keys all read,
  instead of evaluating `current_timestamp()` in the MERGE clauses. Stored
  values don't change meaning; missing-key closes on snapshot sources still
  use the MERGE's own time.
- **SCD2 updates untracked columns in place.** Columns outside an
  `scd.tracked` list used to be ignored when they were the only change, so
  the current version kept the values it opened with; they are now updated
  on the current version in place, as with `scd.untracked`. The same applies
  to a newer `scd.sequence_by` value with no tracked change (it was
  ignored). The Temporal extension's conditions entity now keeps
  `generation` current this way. The out-of-order guard compares an incoming
  sequence value with the current version's `scd.sequence_by` value instead
  of its `__effective_from`, so an older event never overwrites a newer
  in-place update.
- **SCD2 merges add new columns to the table.** A batch carrying a column
  the SCD2 table does not have used to fail the MERGE (Delta) or the change
  comparison (memory). The table now gains the column, as with the default
  keyed merge: a new untracked column lands on each current version in
  place, and a new tracked column opens a new version for every key that now
  carries a value. `schema.drift: warn` / `fail` still apply first.
- **Column names starting with `__scd2_` are reserved on SCD2 entities**,
  like `__merge_key`: registration rejects them in the declared schema and
  both providers reject them in an incoming batch, because the merge uses
  such columns for staging and would overwrite them.
- **Kindling dependencies are pinned as PyPI versions.** `kindling package
  init` scaffolds `==` pins for `spark-kindling`, the SDK and the CLI in the
  package's `dev` group instead of release wheel URLs, unless the repo root
  still pins by URL. The runtime dependency stays plain, unpinned
  `spark-kindling`, so a lake wheel's `Requires-Dist` never makes pip replace
  the Kindling the cluster bootstrap installed. `kindling env update` / `env add` / `env bootstrap` write version
  pins for any package version on PyPI and fall back to the release wheel URL
  otherwise; running `kindling env update` on a URL-pinned project converts it.
  Only the packages this repository publishes are ever pinned from PyPI; the
  GitHub-only extensions always pin their release wheel URL.
- The devcontainer image's lazy `kindling` shim installs the latest GitHub
  release's exact CLI and SDK version from PyPI, falling back to that
  release's wheels while PyPI doesn't have it yet.
- **Extensions follow Kindling's major.minor.** An extension's major.minor
  states which Kindling major.minor it works with; its patch number counts
  its own fixes and additions. At the start of each minor line (X.Y.0 and its
  release candidates) `poe version` gives every extension Kindling's version
  and declares `spark-kindling>=X.Y.0,<X.(Y+1)` (and the same range for an
  extension it builds on). From 0.14.0 every extension is 0.14.x, so each
  version number is tied to one set of files across GitHub releases and PyPI.
- **The cluster bootstrap never reinstalls Kindling for an extension.** It
  installed extension wheels with their dependencies, so an extension
  declaring `spark-kindling` could make pip fetch Kindling from the package
  index over the runtime the bootstrap installed from the artifacts store
  (or fail where no index has it). Extensions are now installed with
  `--no-deps` after their other requirements, which install first (keeping
  the runtime's packages as in 0.13.5), so a failed dependency install
  leaves the extension uninstalled and the next bootstrap retries both.
- **An extension built for another Kindling minor fails the bootstrap.**
  Its Kindling requirement is checked against the installed runtime, and a
  mismatch raises `ExtensionCompatibilityError` naming both versions.
  Extensions already installed on a reused
  cluster are checked too; one that imports but has no package metadata is
  reinstalled from the artifacts store so it can be checked. The bootstrap
  shim's cleanup now removes metadata only for the Kindling distributions it
  uninstalls, so extensions keep theirs.
- `kindling package init --source auto|pypi|github`: with no Kindling pin at
  the repo root, `auto` writes PyPI version pins only when the release is on
  PyPI, and release wheel URLs otherwise.
- Package metadata on PyPI: project URLs, classifiers and keywords; README
  links are absolute so they work on pypi.org.
- **Databricks bootstrap warns when early staging falls back to the DBFS
  root.** With no `kindling.temp_path` in the job parameters, the bootstrap
  script stages the Kindling wheel, and the bootstrap stages the settings
  files, under `dbfs:/tmp`; both now warn, naming the job parameter and the
  `CONFIG__platform_databricks__kindling__temp_path` variable, because
  workspaces that restrict DBFS root access fail at that step. When a
  `kindling.temp_path` comes only from settings files, the bootstrap warns
  that it applies only to later staging such as extension wheels. Where
  staging goes is unchanged.

### Fixed

- **The first write of an SCD2 entity runs the SCD2 merge.** When the table
  did not exist yet, a batch run wrote the first batch with a plain write: on
  Delta its rows landed with NULL `__effective_from`, `__effective_to` and
  `__is_current` (invisible to the `.current` companion, and the next load
  inserted the key again instead of versioning it); on the memory provider
  the temporal columns were missing and the next merge failed. The first
  write now goes through the merge, which creates the table (from the
  declared schema, or from the batch's columns when none is declared) and
  sets the temporal columns and surrogate keys. Other entities keep the plain
  first write.
- **`persist.before_persist` and `read.after_read` receivers chain.** Each
  receiver used to get the original DataFrame, and the last non-None return
  won, so one receiver's transform could silently discard another's (a
  `DataSignals` handler's dispatcher returns its input even when it changes
  nothing). Each receiver now gets the DataFrame the previous receiver
  returned.
- **A Delta SCD2 snapshot no longer closes unchanged rows with null tracked
  columns.** With `scd.source_kind: snapshot` (or `scd.close_on_missing`), a
  key present in the batch whose tracked columns were unchanged but
  included a null was treated as missing and closed. Change detection now
  compares null-safely in both directions.
- **DAG mode orders readers of an SCD2 entity's current-row companion after
  the entity's writer.** The pipe graph only matched an input to a pipe
  writing that exact id, and nothing writes the auto-registered
  `<entity>.current` companion, so a pipe reading it got no dependency on the
  pipe writing the SCD2 entity: both landed in the same generation and the
  reader could see the previous run's rows, or none on a first run. The
  graph now resolves the companion to its base entity (its
  `scd.companion_of` tag); a pipe that writes the SCD2 entity and reads its
  own companion stays a prior-state self-read, not a cycle. The shared-input
  cache no longer reuses a frame across a write: an entity read both by its
  producer and by a downstream pipe (its own output, or its companion) is not
  cached, so the downstream pipe no longer gets the producer's pre-write
  frame. SDP declaration still rejects a companion read, now with a reason
  naming the base entity and the pipe producing it.
- **`kindling env add` / `env update` pin an extension's Kindling extension
  dependencies** from the same release (e.g. SDP for the Databricks
  extension), before the extension itself. `kindling env add
  spark-kindling-ext-databricks` failed with GitHub pins because uv looked
  SDP up on a package index. `env add` also moves a required extension the
  project already declares from another release to the selected one,
  keeping its group and extras, so the new extension's requirements resolve.
- **`kindling env update` resolves once, after every pin is rewritten.** A
  single-project update locked after each `uv add`, so moving Kindling and an
  extension to a new minor failed when the new core pin met the extension's
  old `<X.Y` requirement (or the Databricks extension met SDP's old pin).
  Every pin is now staged with `--frozen`, as for workspaces, and the final
  `uv sync` resolves the whole set.
- **`kindling env bootstrap` checks the root's pin form too.** A root pinning
  Kindling by version beside a member pinning it by release URL (or the
  reverse) failed at the final `uv sync` with conflicting sources; it now
  fails first with the error that points to `kindling env update`, whether or
  not the root already declares Kindling.
- **`kindling env update` reaches every nested project.** Project discovery
  stopped at the first nested `pyproject.toml`, so in a tree like
  `products/x/pyproject.toml` with packages under `products/x/packages/*`
  the packages kept their old Kindling pins and the workspace failed to
  resolve with two URLs for `spark-kindling`. Discovery now finds projects at
  any depth, and a direct-reference pin (`spark-kindling[standalone] @
  <release wheel URL>`) counts as a declared Kindling dependency and is
  rewritten like any other.
- **Span durations no longer go negative when the clock is corrected.**
  `totalTime` on trace span END events (the Spark event trace provider and
  the plain-python provider) was the difference of two wall-clock
  timestamps, so an NTP or WSL clock correction during a span gave a
  negative or inflated duration. It is now measured with a monotonic clock;
  `startTime`/`endTime` stay wall-clock timestamps.
- **The streaming listener's periodic metrics log uses a monotonic clock**, so a
  wall-clock correction no longer delays or hastens it.
- **Streaming recovery backoff no longer follows wall-clock corrections.**
  The recovery manager scheduled each restart attempt as a wall-clock
  time and compared it with `datetime.now()`, so a clock correction
  delayed or hastened a recovery by the size of the step. Attempts are now
  due on a monotonic clock; `next_attempt_time` is still reported as a
  timestamp, and setting it directly still takes effect.

## [0.13.5] - 2026-10-14

### Changed

- **Extension installs keep the runtime's packages.** The cluster bootstrap
  installed extension wheels with `pip install --ignore-installed --upgrade
  --upgrade-strategy eager`, which copied the newest version of every
  dependency over the runtime's own (on Databricks Runtime 17.3 the
  otel-azure extension replaced OpenTelemetry 1.32.1, azure-core,
  azure-identity, msal, typing-extensions, psutil and more; on Fabric it
  replaced azure-core 1.30.2). Extensions now install without those flags,
  so pip keeps every installed version that satisfies their requirements,
  and with the runtime's key packages (azure-core, azure-identity, msal,
  azure-monitor-opentelemetry, OpenTelemetry API/SDK/semantic conventions,
  typing-extensions, numpy, pandas, pyarrow, protobuf, pyspark, py4j) pinned
  at their installed versions, so pip picks the highest extension
  dependency versions that work with them. If pip can't replace an
  installed package (installed by conda or distutils), the install is
  retried with `--ignore-installed` (the key packages stay pinned); if the
  requirements can't be met with the key packages pinned, it is retried
  without the pins. When an install adds modules into a package the runtime
  installed elsewhere (azure-core-tracing-opentelemetry into
  `azure.core` on Databricks), that package is reinstalled, at the same
  version, next to them so they can be imported. Every installed package an
  extension or `kindling.required_packages` install changes the version of
  is logged as a warning. `required_packages` still install with
  `--ignore-installed`: they are an explicit request.
- **otel-azure extension accepts azure-monitor-opentelemetry 1.6 through
  1.8** (spark-kindling-ext-otel-azure 0.4.1; was `<1.7.0`). Synapse 3.5
  ships 1.8.2, which the extension had to replace; Databricks 17.3 now gets
  1.6.7 and Fabric 1.3 gets 1.6.10, the highest that work with their
  OpenTelemetry and azure-core.
- **The lock tests the highest versions the dependency ranges allow** for
  packages a supported runtime doesn't ship, since clusters install those:
  databricks-sdk 0.152.0, packaging 26.3, azure-storage-file-datalake
  12.23.0, azure-storage-blob 12.28.0, typing-extensions 4.16.0, msal
  1.39.0. (azure-core and azure-identity stay at 1.30.x / 1.17.x, the
  ceiling under Fabric's cap.) No range changes.

### Added

- `poe check-extension-runtimes` resolves each extension's requirements
  (against the package index) with the key package versions Databricks
  17.3, Fabric 1.3 and Synapse 3.5 ship pinned, and fails when a runtime
  would need one of them replaced.
- **Spark 4 test lane.** `poe test-spark4 [--mode classic|connect]` runs the
  unit and integration suites against Spark 4.0 (the Spark line of
  Databricks Runtime 17.x) in an isolated `.venv-spark4`, built by
  `poe spark4-runtime` from `uv.lock` with the Spark stack swapped for
  `pyspark[connect]` 4.0 + `delta-spark` 4.0 (Scala 2.13); the default
  environment and its Spark 3.5 pins are unchanged. `--mode connect` runs
  every test session over an in-process Spark Connect server. CI runs both
  modes as the **Spark 4 Tests** job for runtime changes. Known Spark 4
  failures are listed in `tests/spark4_known_failures.txt` and strict-xfailed
  only in this lane, so a fix shows up as `XPASS`.

### Fixed

- **YAML `add_columns` types parse on Spark 4.** `{name, type}` entries
  used the private `pyspark.sql.types._all_atomic_types`, which Spark 4.0
  removed, so every typed column raised `ImportError`. The atomic types are
  now looked up from the public type classes; the accepted names and
  aliases are unchanged (`char`/`varchar`, which need a length and always
  failed, are now rejected with the usual invalid-type error).
- **Event Hubs `preprocess: kafka` tolerates invalid UTF-8 on Spark 4.**
  Spark 4.0's `decode(bin, 'UTF-8')` fails the query with
  `[MALFORMED_CHARACTER_CODING]` where Spark 3.x substituted U+FFFD. On
  Spark 4 the body and plain header values now decode with
  `make_valid_utf8(cast(... AS STRING))`, which keeps the lenient result on
  classic and Spark Connect sessions alike.
- **Event Hubs `amqp_headers` works over Spark Connect.** The header
  decoding UDF was built at import time, so importing Kindling before a
  Spark Connect session existed (Databricks standard/shared access mode)
  produced a classic UDF that rejected Connect columns
  (`[NOT_COLUMN_OR_STR]`). It is now built when the transform is applied.
- **The memory provider no longer reports missing entities as existing over
  Spark Connect.** `check_entity_exists` probed with `spark.table(name)`,
  which is lazy on Connect and never raises, so SCD2 merges into a new
  memory entity skipped the temporal-column bootstrap. The probe now forces
  analysis.
- **Telemetry provider overrides take effect after the bootstrap resolved the
  defaults** (spark-kindling-ext-otel-azure 0.4.1). Rebinding an interface
  in the DI container left the singleton already resolved for it in place,
  so after the bootstrap had resolved `PythonLoggerProvider`,
  `get_kindling_service(PythonLoggerProvider)` kept returning the default
  provider even with the Azure Monitor extension loaded (and the plain-python
  swap on runtimes without a JVM bridge only reached the concrete
  `SparkLoggerProvider`). The new `GlobalInjector.rebind_singleton` also
  evicts the cached instance; the extension uses it when the runtime has it.
  Loggers and services that already hold the earlier provider keep it.
  Re-running `initialize_framework` on a runtime without a JVM bridge keeps
  an extension's providers instead of swapping the plain ones back in.

## [0.13.4] - 2026-10-13

### Fixed

- **Extensions import on Databricks after an install upgrades a package the
  runtime already loaded.** Databricks Runtime imports its own
  OpenTelemetry (1.32.1 on DBR 17.3) before Kindling starts; installing the
  otel-azure extension upgrades it, but the bootstrap evicted only top-level
  names from `sys.modules`, so the new SDK imported against the cached old
  `opentelemetry.util.types` (`cannot import name '_ExtendedAttributes'`).
  After an install, the bootstrap now evicts every module (including
  compiled ones, e.g. psutil's `_psutil_linux`) of each distribution the
  install added or changed (and, from a pre-install snapshot, any loaded
  module the upgrade removed or renamed), plus their namespace-package
  parents; unchanged packages stay cached, so no second copy is loaded. Any
  failure importing an extension (including from `find_spec`) is now a
  warning, as an `ImportError` already was, instead of aborting the
  bootstrap.
- **Temporal: invalid condition SQL is quarantined on Spark 4**
  (spark-kindling-ext-temporal 0.2.8). The validator relied on
  `functions.expr` raising a syntax error immediately, which only Spark 3.x
  does; Spark 4 (classic and Connect, e.g. Databricks Runtime 17.x) parses
  lazily, so every condition passed, nothing was quarantined, and the bad
  SQL failed the pipe run instead. It now forces analysis over an empty
  frame with the events schema: a parse error rejects the rule, an analysis
  error (unknown column or function) is accepted as before, and any other
  failure (no session, a Spark Connect RPC error) raises the new
  `ExpressionValidationUnavailable`, failing ingestion so it can be retried
  instead of quarantining a rule that was never checked.

### Changed

- **dynaconf `>=3.1.0,!=3.3.4,<3.3.6`** (was `<3.3.2`), locked at 3.3.5, the
  version clusters now install. The `@format` merge regression Kindling
  guards against exists only in 3.3.4: a bug in dynaconf#1435, reported as
  dynaconf#1437 and fixed in 3.3.5 by dynaconf#1438. 3.3.2 and 3.3.3 were
  never affected.
- **New Databricks job clusters default to DBR 17.3 LTS**
  (`17.3.x-scala2.13`, Spark 4.0) instead of 13.3, which Databricks no
  longer supports and on which installing Kindling replaced runtime packages
  (packaging, blinker, databricks-sdk, typing-extensions). Jobs that set
  `spark_version` (or `--spark-version`) are unaffected.

## [0.13.3] - 2026-10-08

### Fixed

- **A job parameter or `--param` list now replaces the settings files'
  list.** Parameters were applied through Dynaconf's merge, which appended a
  parameter's list to the one from `settings.yaml` (and changed the caller's
  dict in place). So `kindling.extensions` passed as a job parameter could
  not replace an app's list, and the extension dedup kept the file's pin.
  Parameter lists now join Kindling's own merge of the settings files as its
  top layer: they replace, and Dynaconf's `dynaconf_merge` marker appends
  once. This holds for `kindling.extensions`, the nested form and the legacy
  flat `extensions` / `required_packages` keys, and does not depend on the
  Dynaconf version (from 3.3, even Dynaconf's non-merging set appends lists).
- **The lock tests dynaconf 3.3.1,** the version clusters install (the
  runtimes don't ship Dynaconf, so pip takes the highest allowed). The
  `<3.3.2` cap still excludes the 3.3.4 `@format` regression.
- The agent skill's Databricks reference no longer says the devcontainer
  image lacks the Azure CLI. The image includes `az`, so `az login` auth
  works there.

## [0.13.2] - 2026-10-07

### Added

- **A Kindling skill for coding agents.** `kindling agent setup --agents
  claude,codex,copilot` installs a `kindling` skill (`SKILL.md` plus
  references for entities, pipes, apps and config) where each agent reads
  skills, and a short managed block in `CLAUDE.md`, `AGENTS.md` or
  `.github/copilot-instructions.md`. The skill ships inside
  `spark-kindling-cli`, so it matches the Kindling release a project pins,
  and its examples are executed by the integration tests. `kindling repo
  init --agents ...` installs it for new repos, and the scaffolded
  devcontainer refreshes it after `kindling env bootstrap`.
- **Databricks getting-started reference in the agent skill**
  (`references/databricks.md`): auth, artifacts storage and Unity Catalog,
  Kindling jobs vs Lakeflow bundles, extensions, `settings.databricks.yaml`
  and troubleshooting.
- **`kindling runtime deploy` uploads extension wheels.** Bootstrap installs
  the extensions in `kindling.extensions` from `<artifacts>/packages/`, but
  `runtime deploy` uploaded only the core `spark_kindling` wheel, so a domain
  project had no command to put extension wheels there. `--extension NAME`
  (repeatable; `spark-kindling-ext-sdp` or `spark_kindling_ext_sdp`) and
  `--all-extensions` now upload extension wheels from the `github:` release
  assets or the `local:` directory alongside the runtime; a name the source
  doesn't have is an error that lists the extensions it does have. Without
  either option only the core wheel is uploaded, as before. `runtime deploy`
  also gains `--json`, reporting the uploaded `wheels`, `extension_wheels` and
  `scripts`.
- **Databricks job compute from the CLI.** `kindling app run --platform
  databricks` and `kindling runner register` take `--cluster-id`,
  `--new-cluster`, `--spark-version`, `--node-type` and `--num-workers`.
  Before, these commands always used `DATABRICKS_CLUSTER_ID` or a new
  `Standard_DS3_v2` / 1-worker / 13.3 job cluster. The defaults are
  unchanged. The options error on other platforms and for standalone runs,
  and sizing options error instead of being ignored when
  `DATABRICKS_CLUSTER_ID` would pick an existing cluster (add
  `--new-cluster`). In the SDK, `submit_app_run` and `register_app_job` take
  an optional `compute` dict; Fabric and Synapse raise `ValueError` if it is
  non-empty. Serverless job compute is not supported yet.

### Changed

- `kindling agent setup` no longer needs the devcontainer image: it replaces
  the image-baked agent reference (and its copy in `~/.claude/CLAUDE.md`)
  with the skill, writes files only for the selected agents (saved in
  `.kindling-agent.json`), removes its own files for agents dropped from the
  selection, and edits only its marked block in instruction files the team
  also writes in. `--force` is gone; `--check` exits 1 when files are stale.
- **Scaffolded packages depend on plain `spark-kindling`.** `kindling package
  init` used to put `spark-kindling[standalone]` in a package's runtime
  `dependencies`, so its wheel declared pyspark, delta-spark, pandas and
  pyarrow, and pip pulled them onto Databricks, Fabric and Synapse clusters
  that already supply Spark and Delta. Generated packages now depend on plain
  `spark-kindling` and list the local Spark stack in their `dev` group; the
  root workspace keeps `spark-kindling[standalone]`, and `env bootstrap` adds
  that extra when it adopts a package's pin. **Existing packages**: change
  `"spark-kindling[standalone]"` to `"spark-kindling"` in `dependencies` and
  add `pyspark`, `delta-spark`, `pandas` and `pyarrow` to the `dev` group.

### Fixed

- **`kindling app run --platform` uses `KINDLING_ENV`.** `app deploy` defaults
  `--environment` to `KINDLING_ENV`, but a remote `app run` passed no
  environment unless `--env` was given, so with `KINDLING_ENV=prod` a run
  could miss the `prod` overlay it had just deployed. Remote runs now default
  `--env` to `KINDLING_ENV` too. The `runner register --help` example now uses
  `--config environment=prod` (the key the runner reads).
- **`kindling app run <name> --platform` submits the deployed name.** `app
  deploy my-app` deploys under the app folder's name (`my_app`), but `app run
  my-app --platform` submitted `my-app`, which doesn't exist remotely. A remote
  run now resolves its argument the way `deploy` does: the folder's name
  (falling back to snake_case when the folder isn't available locally).
  Docs and the agent skill use the folder name in every deploy/run example.
- **File ingestion honours its options and the destination's provider.**
  `FileIngestionEntries.entry(filetype=..., infer_schema=...)` were ignored on
  the batch path; every pattern was ignored but the first; and files were
  always appended through Delta whatever the destination entity's
  `provider_type`. Now the format is a `filetype` named group if the pattern
  has one, else `filetype=`, else csv; `infer_schema` is passed to the reader;
  patterns are tried in order (first match wins; an empty list or invalid
  regex is rejected); and data is appended through the destination entity's
  own provider. `kindling package add ingestion` no longer tags the
  destination entity `provider_type: csv`. **Default change**: `infer_schema`
  now defaults to `False` (it was documented as `True` but had no effect, so
  existing entries keep reading string columns); pass `infer_schema=True` to
  infer types.
- **File ingestion no longer reports success when a table write fails.** With
  `ingestion.max_parallel_tables > 1`, a failed table write was only logged
  and `process_path` completed normally, silently skipping that table's data.
  It now lets the other in-flight tables finish, then raises an error naming
  every table that failed (the sequential path already failed the run).
- **Deployed apps register their packages' entities and pipes.** On a
  cloud platform, an app's `lake-reqs.txt` packages were installed and only
  their top-level module imported. A package laid out as `kindling package
  init` scaffolds it -- declarations in `entities/` and `pipes/`, an empty
  `__init__.py` -- registered nothing remotely, so a batch app ran no pipes.
  Deployed apps now import each package's `entities`, `pipes` and
  `ingestion` subpackages, the same walk the local runner does.
- **`settings.local.yaml` no longer overrides other environments.** Dynaconf
  silently loaded a `settings.local.yaml` beside every settings file, after
  all of them, so a developer's local overrides won in `dev`, `prod` or any
  other environment run from their checkout (deployed runs never saw the file).
  It now applies only as the `local` environment's layer, and only once.
- **Lists from different settings layers replace instead of appending.** The
  runtime appended a list in a later layer to the one below
  (`[a, b]` + `[c]` → `[a, b, c]`, and `[a, b, c, c]` under `env=local`),
  unlike config overlays and `kindling bundle build`, which replace -- so the
  same YAML could resolve differently in a Lakeflow bundle than in a job.
  Kindling now merges the layers itself (mappings deep-merge, lists and
  scalars replace) before Dynaconf resolves `@format`, secrets and
  environment variables. Appending is opt-in with Dynaconf's markers
  (`dynaconf_merge` in the list, or `"@merge [...]"`). **Behaviour change**:
  a configuration that relied on lists accumulating across layers must add a
  marker.
- `--param kindling.telemetry.logging.level=...` (or any parameter setting a
  nested key that older code reads through a flat alias such as `log_level`)
  now takes effect.
- **`kindling app run .` works.** `app run` accepts a path to an app
  directory (`.`, `apps/my_app`, an absolute path; one containing `app.py`) as
  well as an app name, as the scaffolded `app.py`, `kindling app init`'s next
  steps and the quickstart already suggested. It used to fail with "Project
  name '.' cannot be converted to a valid Python identifier". With
  `--platform`, a path runs the app deployed under that directory's name (the
  name `kindling app deploy` gives it by default).
- **A freshly scaffolded entity no longer breaks local reads.** A
  `tests/entities/` fixture with no data rows (empty, header-only, or only `#`
  comment lines) is now ignored with a warning naming the file, and the
  entity's provider is read, instead of raising "has no data rows". `kindling
  package add entity` writes the scaffolded schema's header row (`id`) as the
  stub, `package add pipe --inputs` keeps a comment-line stub, `app validate`
  warns about such fixtures and `app inspect --entities` marks them ignored.
  Lines starting with `#` are comments in fixtures.
- **SQL entities can be pipe inputs.** Entities declared with
  `@DataEntities.sql_entity` are tagged `provider_type: "view"`, but no `view`
  provider was registered, so reading one in the core runner failed with
  `Unknown provider type: 'view'`. The built-in `view` provider now reads a
  SQL entity by evaluating its declared SQL, so the read does not depend on
  `kindling migrate apply` having created the catalog view (and works
  standalone). SQL entities stay read-only: a pipe that writes to one fails
  with an error naming the entity, and no view DDL is issued. That holds
  whatever the entity's tags say: a SQL entity always resolves to the `view`
  provider, and `sql_entity(tags={"provider_type": ...})` naming another
  provider is an error. The SQL must be a single read-only query; DDL, DML,
  session commands and multiple statements are rejected when the entity is
  declared and when it is read.
- **Databricks workspace overlay.** When `workspace_id` holds the workspace
  URL (it doubles as the REST API host), bootstrap looked for
  `workspace_https://....yaml`, which can't exist. The overlay is now keyed
  by the workspace's numeric ID, or its host with dots replaced by
  underscores when the ID isn't available.
- **SDK storage root.** The Databricks and Synapse SDK clients defaulted
  `AZURE_BASE_PATH` to `system-tests`, while the CLI defaults it to empty, so
  uploads and job reads could resolve different roots. Both now default to
  empty.
- `kindling entity show` / `validate` skip `#` comment lines and blank
  records in fixture CSVs, as the runtime does.

## [0.13.1] - 2026-10-06

### Fixed

- **A freshly scaffolded repo's devcontainer now comes up.** `kindling repo
  init` writes a root `pyproject.toml`: a non-package uv workspace over
  `packages/*`. The devcontainer's `kindling env bootstrap` previously failed
  at the repo root with "No pyproject.toml found"; it now pins Kindling there
  (adopting the release a package already pins, or the latest for an empty
  repo) and syncs one repo-wide `.venv/`, which the generated devcontainer
  uses as its interpreter. An existing root `pyproject.toml` is kept. Repos
  scaffolded earlier can add the same file (see the domain project
  quickstart).
- **Package workflows no longer prune the shared environment.** In the repo
  workspace, a bare `uv sync` inside a package directory is an exact sync of
  that one package and removed every other package from `.venv/`. `package
  init`'s next steps, the package quickstart, the generated CI and the docs
  now use `uv run poe ...` in packages (it syncs incrementally) and
  `uv sync --all-packages` at the root.
- **The published devcontainer image ships `kindling-abfss-local-auth.jar`**
  (checksum-verified, as this repo's own devcontainer does) and gives the
  `vscode` user ownership of `/opt/hadoop-jars`, so `kindling env ensure` can
  add or refresh JARs inside the container.
- **`kindling package add entity` / `pipe` / `ingestion` generate code the
  runtime imports.** On a `package init` package they wrote a flat
  `entities.py` (shadowed by the scaffolded `entities/` package) and pipes
  under `<namespace>/` directories without `__init__.py`, so the package walk
  never registered them and the documented flow ended in `entity not found`.
  They now write `entities/<ns>.py` and `pipes/<ns>_<name>.py` (creating
  `pipes/` when missing, since the runtime imports only a package's
  `entities`, `pipes` and `ingestion` namespaces), put test
  stubs and fixtures under the package's project root instead of inside the
  importable module, and accept either the project root or the module
  directory as `--package`. `package add pipe` also declares the pipe's
  output entity (`<ns>.<name>_output`) when it doesn't exist yet, and test
  stubs are namespaced (`test_<ns>_<name>.py`) so same-named pipes in two
  layers no longer overwrite each other's stubs.
- `kindling package init` refuses a package name equal to the repo root
  workspace project's name (uv rejects duplicate member names), and pins the
  Kindling release the root already pins rather than the running CLI's own
  version, so an older system CLI can't create a conflicting member.
- `poe deploy-extension` help pointed at building into the extension's own
  `dist/`, where the deploy never looks; it now says `poe build`.

### Changed

- Contributor and domain-project docs corrected against the current code: the
  build system doc describes the single runtime wheel with platform extras
  (not per-platform wheels), and devcontainer, troubleshooting and repo-layout
  guidance matches the scaffolding.

## [0.13.0] - 2026-10-05

### Changed

- **Docs: install instructions match how Kindling ships.** The setup guide
  installs from GitHub Release wheel URLs (the packages are not on PyPI
  yet), and the setup guide and domain quickstart describe the devcontainer
  image's actual contents (Java 21, uv, Databricks CLI; PySpark 3.5 and Delta
  from the project's dependencies). The GitHub Packages guide is removed:
  GitHub Packages has no Python registry, and the per-platform packages it
  described never existed.
- **`kindling repo init` / `kindling package init` scaffold uv projects.**
  Packages are PEP 621 projects built by `uv_build`, with the Kindling
  release wheels pinned in `[tool.uv.sources]` and dev tooling in
  `[dependency-groups]` — the schema `kindling env update`/`env add`/`env
  bootstrap` already required, so those commands now work on a freshly
  scaffolded project. The generated CI runs `uv sync && uv run poe test &&
  uv run poe build`; the published devcontainer image no longer ships
  Poetry. Package scaffolds no longer write `src/__init__.py` (uv_build
  rejects it). Existing Poetry projects convert with
  `scripts/migrate_domain_project_to_uv.py`.
- **The framework repo builds with uv instead of Poetry.** Every package
  (`spark-kindling`, `-cli`, `-sdk` and the extensions) is now a PEP 621
  project built by `uv_build`, the dev environment is a uv workspace
  (`uv sync`, `uv.lock`), and `poe build`, the CI image and the devcontainer
  drive `uv`. Wheel contents are unchanged; metadata differences are the
  standard ones: `Requires-Python` drops the implicit `<4.0` cap, the licence
  is a `License-Expression: MIT`, and the cosmos extension's extras are
  published under their normalized names `spark-3-x` / `spark-4-x` (pip
  still accepts `[spark_3_x]` / `[spark_4_x]`).

## [0.12.50] - 2026-09-29

### Added

- **`kindling bundle build` renders a template.** The bundle is ordinary
  Databricks bundle YAML with Jinja placeholders; the renderer from 0.12.49 is
  now the built-in default template and `kindling bundle template init` copies
  it into a project to own resource keys, display names, tags, per-pipeline
  permissions, clusters or any other DAB field directly. In a template,
  `kindling.configuration(<app>, pipes=[...], extra={...})` returns a
  pipeline's complete configuration map, including the inline settings and a
  `kindling.lakeflow.config_keys` naming every emitted key; rendered resources
  are parsed back and a pipeline whose configuration did not come from the
  helper, or whose `config_keys` is incomplete, fails the build. `--app` may
  be omitted to build every app under the app roots. The manifest records the
  template files' hashes, and per-app settings sources move under `apps`.
- **Declaration derivations: clone and extend for entities and pipes**
  (proposal `docs/proposals/declaration_derivations.md`).
  `DataEntities.clone(id, from_entity=..., ...)` / `DataPipes.clone(id,
  from_pipe=..., ...)` declare a new id from another declaration used as a
  template; `DataEntities.extend(id, ...)` / `DataPipes.extend(id, ...)`
  change a declaration in place. Changes are additive and stack last-in-wins
  like config overlays: `tags`, `add_columns` (same name + same type is a
  no-op, a different type is an error), `add_partition_columns`,
  `add_cluster_columns`, `add_inputs`, and pipe `transform(previous_output,
  **added_inputs)` wrapping the execute with the last registered outermost.
  Derivations resolve when their source is registered, in any import order;
  a target whose source never appears is reported by `pending_derivations()`
  and raises on lookup. The YAML form uses `clone_of`, `add_columns` and
  `add_inputs` on exact ids in `dataentities:`/`datapipes:`; config overlays
  apply on top of derived declarations by their own id. `kindling entity
  show` prints the derivation chain.

## [0.12.49] - 2026-09-29

### Added

- **Settings discovery by convention: `config_dir` / `app_dir`** (proposal
  `docs/proposals/settings_discovery_by_convention.md`). Callers name the
  directories that hold settings and bootstrap resolves the ordered file
  list itself from one hierarchy table shared with the artifacts-storage
  download (`settings.yaml`, `settings.<platform>.yaml`, `workspace_<id>.yaml`,
  `settings.<env>.yaml`, then the app's base/platform/env overlays; legacy
  `platform_<p>.yaml` / `env_<e>.yaml` names honoured when the canonical file
  is absent). Local directories layer on top of anything discovered in
  artifacts storage. `kindling app run`, the local runner (`--config-dir`),
  the CLI's own bootstrap, the scaffolded test templates and the local
  fixture project no longer build settings-file lists.

- **`kindling bundle build`: precompile a Kindling project into a Databricks
  bundle** (proposal `docs/proposals/databricks_bundle_deployment.md`). Reads
  the project's settings overlays (`config/settings.yaml`,
  `settings.databricks.yaml`, `workspace_<id>.yaml`, `settings.<env>.yaml`,
  then the app's `settings*.yaml`) and typed deployment inputs from options or
  `KINDLING_BUNDLE_*` variables, and writes a disposable bundle directory
  (default `dist/bundles/databricks`): `databricks.yml`, one
  `resources/<key>.pipeline.yml` per pipeline (serverless Lakeflow pipeline
  running the generic `declare_from_pipeline_config()` source), the source
  file, staged wheels, and a provenance `manifest.json` with input hashes.
  Per-app catalog/schema/continuous/pipe subsets and multiple pipelines per
  app come from `--app-options-json`. The Databricks CLI still owns
  validate/deploy/run; the command prints the next steps.
- **Lakeflow settings travel inline: `kindling.lakeflow.settings_json`**
  (`spark-kindling-ext-databricks` 0.2.0). The selector accepts a JSON object
  holding an already-merged settings tree and injects its top-level sections
  literally, so dotted entity ids and tag keys are never split into paths and
  a flat pipeline key naming the same leaf still wins. `kindling bundle build`
  finds the project's settings by convention and writes this value, so the
  deployed pipeline reads no settings files from the workspace or a volume.
- End-to-end coverage:
  `tests/system/extensions/databricks/test_bundle_build_platform.py` builds
  this checkout's wheels, generates a bundle, deploys and runs it through the
  Databricks CLI, verifies the outputs via SQL, and destroys it.

### Deprecated

- **Bootstrap `config_files`.** Explicit settings-file lists still load,
  after directory-resolved files, but bootstrap warns and names
  `config_dir` / `app_dir` as the replacement. Lakeflow pipelines already
  refuse file lists (0.2.0 of the Databricks extension).

### Removed

- **Settings-file lists are no longer a Lakeflow concept.** The selector
  stops reading `spark.kindling.bootstrap.config_files` (and the long-removed
  `kindling.lakeflow.config_files` alias): a pipeline still setting either
  gets a warning and the value is dropped, never read from the workspace.
  Settings are found by convention (`config/` overlays, then the app's
  `settings*.yaml`) and carried inline. `examples/lakeflow-telemetry` is now a
  project plus generated `bundle/` output pinned by a drift test; the
  hand-written `databricks.yml` with workspace file paths is gone. The
  runtime's own artifacts-storage discovery is unchanged.

### Fixed

- **Declaration-only platform fallback crashed instead of falling back.**
  When the Databricks platform service cannot be constructed inside a
  serverless Lakeflow pipeline (no detectable workspace id), bootstrap falls
  back to the standalone service for declaration-time operations. The
  fallback's warning used printf-style arguments, which `SparkLogger.warning`
  does not accept, so every such pipeline failed with a `TypeError` that hid
  the original error. Found by deploying a `kindling bundle build` bundle to a
  real serverless pipeline.

### Changed

- **Domain devcontainer image installs the Kindling CLI only when nothing
  provides one.** The published image (`.github/Dockerfile.devcontainer`)
  no longer bakes in a "latest release" CLI at build time. `kindling` on its
  PATH is a lazy shim that runs the project's own pinned CLI when present and
  otherwise installs the latest release on first use, so `kindling env
  bootstrap` still works in a fresh project while a project that declares
  `spark-kindling-cli` runs exactly that version. The image now also ships
  `uv`, which `kindling env bootstrap`/`env add`/`env update` drive. This
  replaces the build-time release lookup that passed GitHub's release JSON
  through the shell's `echo`; the 0.12.48 release body had broken that parse
  and with it the image publish job on `main`.
- **Devcontainer images ship the Databricks CLI** (pinned `DATABRICKS_CLI_VERSION`,
  currently 1.18.0, downloaded from the GitHub release and verified against
  its `SHA256SUMS`), in both the repository's `.devcontainer/Dockerfile` and
  the published domain image built from `.github/Dockerfile.devcontainer`. `databricks bundle validate/deploy/run` now works inside
  the container without manual setup, which is what the `kindling bundle
  build` workflow hands off to. Rebuild the container (or pull the republished
  image) to pick it up.

## [0.12.48] - 2026-09-23

### Added

- **Cosmos DB extension 0.2.0: change-feed streaming reads, config-first
  throughput controls, formal merge, Spark 3/4 connector matrix** (#201,
  proposal `docs/proposals/cosmos_streaming_and_throughput_controls.md`).
  `CosmosEntityProvider` now implements `StreamableEntityProvider` and
  `DeclarableStreamingSource`: `read_entity_as_stream()` reads the
  container's change feed (`cosmos.oltp.changeFeed`) with
  `provider.changefeed.mode` (`latest_version` default / `full_fidelity`),
  `provider.changefeed.start_from` and `provider.changefeed.items_per_trigger`,
  so a Cosmos entity can drive a streaming pipe and lower as an external
  streaming source in Lakeflow declarations. `merge_to_entity()` declares the
  existing upsert-by-id write formally so the persist path treats Cosmos
  entities with `merge_columns` as merge-capable (requires an exact `id`
  column). Every write path (`write_to_entity`, `append_to_entity`,
  `merge_to_entity`, `append_as_stream`) honours the entity's `write.mode`
  like Delta does: `insert` writes with `ItemAppend` (insert if absent),
  `merge` with `ItemOverwrite`; `ItemDelete` is never a merge, and a
  `provider.option.spark.cosmos.write.strategy` passthrough that conflicts
  with a mode- or merge-selected strategy is rejected. New `kindling.cosmos.*`
  run-level config sets the connector's read partitioning strategy and page
  size explicitly and exposes Throughput Control (off by default; when
  enabled `group_name` and exactly one of `target_threshold`/
  `target_throughput` are required, and without a `global_control`
  container the connector's dedicated-container mode is switched off),
  applied below per-entity `provider.option.*`. Named read/write tags
  (`infer_schema`, `query`, `write_strategy`) are now laid down before the
  `provider.option.*` passthrough, so the passthrough wins for those too.
  `changefeed.start_from` accepts only the connector's `ISO_INSTANT` form
  (`2026-01-31T00:00:00Z`, parsed as a real instant) besides `Beginning`/`Now`. In SDP/Lakeflow
  declarations only a *driving* Cosmos input can be lowered (as a
  change-feed streaming source); a non-driving Cosmos lookup is not
  declarable, because the declaration engine reads only Delta externals in
  batch — the same limitation every non-Delta provider has there. The provider takes an optional
  `ConfigService`; direct construction with only a logger provider still
  works (#302, closes #201).
- **Cosmos connector coordinate per Spark line.** The connector is a JVM
  artifact built per Spark minor and Scala binary. The extension now
  publishes `COSMOS_SPARK_CONNECTOR_MAVEN_COORDINATES` (3.4/3.5 on Scala
  2.12 for Fabric, Synapse and Databricks 13-16; 4.0/4.1 on Scala 2.13 for
  Databricks 17+ and Spark 4 standalone) at connector 4.49.2, and
  `resolve_cosmos_spark_connector_coordinate()` picks the row for the
  installed `pyspark` (or a given version string). The wheel gains `spark_3_x` / `spark_4_x` extras that pin `pyspark` to a
  Spark family for local and CI environments, named by Spark line rather than
  platform; managed runtimes install the bare wheel as before.
  `COSMOS_SPARK_CONNECTOR_MAVEN_COORDINATE` still names the Spark 3.5
  artifact (#302).

### Fixed

- **Cosmos extension system test could not run locally.** `tests/conftest.py`
  enables Kindling's Delta session config, so the provider's
  `get_or_create_spark_session()` applied the Delta catalog to the test's
  session while only the Cosmos connector jar was on the classpath, and every
  action failed with `Cannot find catalog plugin class ... DeltaCatalog`. The
  fixture now builds the session through `configure_spark_with_delta_pip`
  with the Cosmos connector as an extra package, resolving the connector
  coordinate for the installed pyspark's Spark line. A live change-feed
  streaming round trip joins the existing upsert round trip (#302).

## [0.12.47] - 2026-09-16

### Fixed

- **Devcontainer: docker-init runs as PID 1.** `sleep infinity` as PID 1
  never calls `wait()`, so every orphaned process became a permanently
  unreapable zombie holding a cgroup PID (19.7k in 24 hours under agent
  load). The compose service sets `init: true`, so the daemon runs tini as
  PID 1; no image change (#300).

### Changed

- **`BaseEntityProvider._get_provider_config()` returns `provider.*` tags
  only** (prefix stripped, values type-converted as before). Previously every
  unprefixed entity tag was copied into the provider configuration too, so
  generic metadata leaked into connectors that forward their config
  verbatim: a Unity Catalog `comment` tag on a CSV entity became Spark's
  single-character CSV `comment` option and reads failed with `comment
  cannot be more than one character`. Tags such as `provider_type`, `layer`,
  `stage`, `comment` and `sdp.*` are framework/catalog/application metadata
  and are no longer visible through provider config. A provider (including a
  third-party subclass) that read a bare tag through `_get_provider_config`
  must read it from `entity_metadata.tags` instead, or the application must
  declare it as `provider.<key>`. No `provider.comment` workaround is needed
  for UC comments (#301).

### Removed

- **`kindling.lakeflow.config_files`**, the comma-separated Lakeflow
  compatibility alias that 0.12.35 (#281) deprecated in favour of
  `spark.kindling.bootstrap.config_files`, is gone (#298). The key is now
  ignored: not bridged into bootstrap `config_files`, not warned about. A
  pipeline that still sets it loads no settings files from it and must move
  the paths to `spark.kindling.bootstrap.config_files` as a JSON array string
  (or a bare string for one file). `LakeflowConfigSourceError`, the
  never-raised stub kept for the same cycle, is removed from
  `kindling_ext_databricks` with it. Removed ahead of the 0.13.0 eligibility
  the deprecation notice named, by decision on #298.

## [0.12.46] - 2026-09-13

### Added

- CI job **Full Suite (single process)** (`poe test-all-ci`): runs the unit,
  integration and KDA suites in one interpreter, integration before unit in
  collection order, so state that leaks across suites — invisible to the
  per-suite jobs — fails the PR that introduces it. It gates `publish-release`
  alongside the other suite jobs; fast-track runs bypass it as they do the
  rest (#297).

### Fixed

- Delta-backed test sessions are order-independent: whether Delta is
  available is decided by how the JVM was launched (the gateway's spark-submit
  command line), not by session state. A jar-less JVM launched by an earlier
  module is torn down -- reaping the launcher process, which
  `gateway.shutdown()` alone leaves alive and which had been OOM-killing the
  4-worker CI job -- and relaunched with Delta; a Delta-launched JVM is never
  killed, active session or not. `get_standalone_spark_session`,
  `get_local_spark_session` (the conftest fixture's path) and the Azure helper
  share one preflight; the six private teardown copies in integration modules
  are gone; conftest's `spark_session` is module-scoped so a session another
  module `stop()`s is recreated rather than served stale. Fixes `main`'s
  Integration Tests job, red since #296 with `Cannot find catalog plugin
  class ... DeltaCatalog` (#297).
- `tests/test_kda_packaging.py` asserts its verdict. Under pytest a returned
  `False` was a PASS (only `PytestReturnNotNoneWarning`), so neither the KDA
  suite nor the single-process suite that collects it could fail on a
  packaging failure (#297).
- The JVM lifecycle in `tests/spark_test_helper.py` has focused unit tests
  (`tests/unit/test_spark_test_helper_jvm_lifecycle.py`, fakes only, no JVM)
  so jar-less reuse, orphaned launcher processes or an external gateway being
  shut down cannot come back silently (#297).
- The `dataentities:` / `dataentities-bytag:` overlay logs a warning when a
  configuration rule replaces a declared `merge_columns` list, naming the
  entity, the declared columns and the replacement, instead of silently
  clearing the merge key and surfacing later as "delta entity missing
  merge_columns" (#294).
- `test_lake_wheel_bfs` no longer deletes the shared lake test wheels on
  fixture teardown when a base path is set, ending the cross-lane race that
  intermittently failed one platform's system tests during releases (#292);
  its failure message now quotes the `[BFS] Not found in lake` lines from the
  job log so a missing top-level wheel is reported as such (#297).

### Changed

- Spark-dependent tests moved from `tests/unit` to `tests/integration` (four
  modules plus the Event Hubs preprocessing, temporal engine and watermark-span
  tests, with shared Event Hubs helpers extracted); `poe test-unit` starts no
  JVM (#296). The real-Spark SDP dataset test uses an isolated injector and
  covers physical-name resolution across all three tag shapes (#295).
- Every test under `tests/system` carries the `system` marker automatically,
  so the `--skip-system` gate (and the cloud-free `poe test` / `test-all-ci`
  runs that rely on it) no longer depends on each module remembering
  `pytestmark`; one live ADX round-trip had none (#297).
- `poe test` passes `--skip-system` so a bare developer run no longer fails
  cloud system tests as environment noise (#297).
- `docs/contributing/release_process.md` documents that Copilot reviews only
  the first head it sees and must be asked to re-review fix-up commits before a
  fast-track merge (#297).
- Proposal: Cosmos DB change-feed streaming reads and config-first throughput
  controls, `docs/proposals/cosmos_streaming_and_throughput_controls.md` (#293).

## [0.12.45] - 2026-09-12

### Fixed

- The test suite is green under `--suite all` (one process, integration
  before unit in collection order): 3136 passed, 0 failed, 0 errors, up from
  3120 / 18 failed / 1 error. Test-only; no package code changed. Three
  cross-test state leaks were removed at their source: `test_sdp_mode`
  depended on ambient injector state for `EntityNameMapper` (the test red on
  `main` since 2026-09-10); `test_config_integration` reloaded
  `kindling.spark_config`, minting new `ConfigService` class objects that no
  longer matched the ones `kindling.bootstrap` holds and failing seventeen
  later tests with `KeyError`; and `register_kindling_loaders()` left
  `LOADERS_FOR_DYNACONF` in `os.environ` for the whole process, so later
  `Dynaconf` instances resolved `@secret:` references at load time — now
  restored around every test by an autouse fixture. `tests/local`, a
  standalone script pytest was collecting as a test, joins
  `tests/local-project` in `norecursedirs`.

## [0.12.44] - 2026-09-12

### Added

- Normal Kindling pipes can read an external Delta driving input
  incrementally on Databricks Lakeflow, opting in per pipe with the
  adapter-tier engine-config key `streaming_inputs`. The output is then
  declared as a streaming table plus one append flow, the named input is
  read with `spark.readStream.table(...)`, and every other input stays a
  batch read so reference joins remain stream-static — the same emission
  path provider-owned streaming sources already used. The opt-in is never
  inferred: an incremental read makes a pipe append-only with no
  reprocessing of revised rows, which is the app's decision. Unsupported
  shapes are rejected at declaration time (`streaming_input_not_an_input`,
  `streaming_input_not_driving`, `streaming_inputs_partial`,
  `multiple_streaming_inputs`, `streaming_input_not_delta`,
  `streaming_input_internal`, `streaming_input_provider_owned`, and the
  existing `streaming_dataset_type_conflict`). `engine="sdp"` reports
  `capability_not_supported`. Behavior is unchanged for any pipe that does
  not declare the key.

### Fixed

- Databricks Lakeflow temporal chains no longer declare empty event strata.
  `kindling.temporal.max_generations` is a ceiling, but the topology was
  built from it directly, so a single-condition app declared eleven strata
  at the default of 10 — nine of them permanently empty, each a real
  dataset with a flow that discards everything. A chain whose conditions are
  all registry-declared now declares exactly the depth its rules reach,
  since both emission and `validate()`'s name reservation can compute that
  in-process. Chains with any table-sourced engine keep the ceiling as their
  topology: rule rows change between updates and the reservation path has no
  Spark session to read their depth with. Any failure to resolve the depth
  falls back to the ceiling, so a degraded lookup can never fail a
  declaration.
- `kindling.temporal.max_generations` is now bridged into the restricted
  runtime point-lookup list. The declaration path reads it, but it was
  absent from that list, so on serverless and shared-access clusters —
  where every config enumeration surface is blocked — setting it as
  pipeline configuration was silently ignored and the ceiling stayed at its
  default.
- Streamed external reads in the SDP engines now resolve the physical table
  name through `EntityNameMapper`, exactly as batch reads always have. The
  default streamed resolver called `spark.readStream.table(<logical entity
  id>)`, so any entity using `provider.table_catalog`/`table_schema`/
  `table_name` or a non-default naming strategy streamed from the wrong name
  or failed to resolve. This was already live on the AUTO CDC change-feed
  path, which uses the same route; its tests overrode the batch resolver but
  not the streaming one, so both sides agreed on raw ids and the divergence
  stayed invisible.

## [0.12.43] - 2026-09-11

### Fixed

- Databricks Lakeflow temporal chains now run registry-declared conditions.
  The stratified lowering resolved rules from the conditions table only, so
  an app declaring rules through `DataConditions.register` lowered a
  pipeline that never emitted their boundary events — an episode opened by a
  base event and closed by a registry-backed condition had no end boundary
  and ran to its synthetic expiry. The omission was silent: the conditions
  read swallowed every failure into an empty rule set, and an absent
  condition is indistinguishable from one not yet ingested. Both sources are
  now resolved, exactly as `declare_temporal_chain` always has, and each
  engine's declared `condition_source` gates them the same way (a
  registry-only chain reads no conditions table at all). Generation layering
  is computed over the combined rule set rather than per source: the stratum
  count is fixed at declaration time, so a rule layered against a partial
  graph lands in the wrong stratum. The cross-source checks (`condition_id`
  collisions, cross-source cycles) and the layering moved to shared helpers
  in `kindling-ext-temporal` called by both lowerings, so the two cannot
  diverge on which rules run again. A conditions read now re-raises anything
  that is not catalog-level absence — a registered table whose storage path
  is missing or unreadable is corruption, not a first run — and the resolved
  rule counts per source and per stratum are logged at declaration.
- Temporal conditions declared `enabled=False` through
  `DataConditions.register` no longer run. `validate()` already excluded
  disabled rows from a table-sourced set, but `get_all_conditions()` returns
  every registration and `execute_rules` runs whatever it is handed, so a
  disabled registry rule emitted boundary events and occupied a generation
  on both the chain and Lakeflow paths. The shared merge point now filters
  them.

## [0.12.42] - 2026-09-10

### Fixed

- Databricks Lakeflow temporal chains registered under a non-default chain id
  now declare their episode branch. `DatabricksSdpEngine` resolved
  `temporal.chain_id` from the output entity's tags, but
  `collapse_temporal_chain` records it only on the two composite chain pipes,
  so any chain other than `default` looked up
  `temporal.chain.episodes.default`, found no sibling, and silently omitted
  the episode snapshot view, the episodes Auto CDC target, and the
  determinations view while still declaring the event strata. Both the
  emission path and the `validate()` name-reservation path now read the chain
  pipe's own tags.

### Added

- `kindling.lakeflow.temporal_strata_materialization` (`table` default,
  `view` opt-in) chooses whether the numbered event strata
  `<events>__g0..gK` are persisted. `view` declares them as pipeline-scoped
  temporary views, so no `__g*` tables are created and nothing intermediate
  is written. Only the numbered strata are affected — the determinations
  view, higher-order boundaries, the episodes Auto CDC target, and the public
  events union are declared identically, so results are unchanged. Requires
  `kindling.lakeflow.temporal_mode: batch` and fails the declaration
  otherwise, since a streaming stratum is an append-flow target that a
  temporary view cannot be. Each generation reads every lower one, so a view
  is re-expanded per reference and the plan behind `events` grows
  exponentially in `kindling.temporal.max_generations`; prefer `table` at any
  meaningful generation ceiling. The canonical
  `spark.kindling.lakeflow.temporal_strata_materialization` bundle key is
  point-looked-up by the Lakeflow selector so it resolves on restricted
  runtimes. Behavior is unchanged when the key is unset.

## [0.12.41] - 2026-09-10

### Added

- `kindling.lakeflow.temporal_mode` (`streaming` default, `batch` opt-in)
  selects how `engine="databricks_sdp"` lowers a temporal chain's event
  strata `<events>__g0..gK`. `batch` emits one materialized view per stratum
  with batch reads, so a base-event transform may use ordered analytic
  windows (`row_number`, `lag`, unbounded forward fill) that Structured
  Streaming rejects. Episodes, determinations, higher-order boundaries, and
  the public events union are unchanged, as is multi-source fan-in and
  external base-source resolution. Batch strata carry batch-query semantics
  rather than append-only history, and the value is validated before any
  Lakeflow object is created. Behavior is unchanged when the key is unset.
  The canonical `spark.kindling.lakeflow.temporal_mode` bundle key is
  point-looked-up by the Lakeflow selector, so it also resolves on
  restricted runtimes that cannot enumerate Spark configuration.

## [0.12.40] - 2026-09-10

### Fixed

- SDP and Databricks Lakeflow external Delta batch inputs now resolve physical
  table names through the registered `EntityNameMapper`, honoring entity catalog,
  schema, explicit table name, and leaf-name metadata. Internal pipeline graph
  references and streaming read paths retain their existing behavior.

## [0.12.39] - 2026-09-09

### Added

- Databricks Lakeflow SDP declarations can lower a normal Kindling pipe with
  an Event Hub driving input to a provider-owned streaming source: the shared
  planner validates a secret-safe `StreamingSourceSpec`, infers a streaming
  table output, and the Databricks adapter emits one `create_streaming_table`
  plus one `append_flow` while Lakeflow owns checkpoints and query lifecycle.
- Entity providers can implement the new `DeclarableStreamingSource`
  declaration-only capability. Event Hub is the first implementation, with
  secret-safe source-spec validation and declarative Kafka schema aliases that
  preserve native Kafka fields only on the Lakeflow path.

- Bootstrap config now supports `declaration_only` to initialize declaration
  state without dependency installation, watermark registration, workspace
  package loading, or `app_name` auto-run.
- Bootstrap config now supports `discover_config_files` to control
  `artifacts_storage_path` configuration discovery independently from
  `use_lake_packages`.

### Fixed

- SDP and Databricks declarative query-function lowering now stream inputs
  selected by `driving_entity_ids` instead of assuming input position zero,
  aligning non-default driving declarations with runner streaming behavior.

- Databricks Lakeflow app selection now feeds the selected app name and
  canonical `spark.kindling.*` settings into shared bootstrap configuration,
  so `data-apps/{app}/settings*.yaml` overlays and bootstrap aliases resolve
  the same way they do outside Lakeflow.
- Restricted-runtime SparkConf ingestion now lives in the shared bootstrap
  layer and falls back through `RuntimeConfig.getAll()`,
  `SparkContext.getConf().getAll()`, `SET`, and explicit point lookups without
  raising from the cascade.
- `use_lake_packages: false` no longer suppresses configuration discovery when
  `artifacts_storage_path` is set; use `discover_config_files: false` for an
  explicit opt-out.
- Explicit `config_files` now warn when none of the listed paths are readable,
  and comma-separated canonical SparkConf values are split with a migration
  warning instead of being treated as one path.
- Bootstrap dictionary payloads under structured sections preserve literal
  dotted mapping keys such as `bronze.device_telemetry` and dotted metadata
  keys such as `provider.path`.

### Deprecated

- `kindling.lakeflow.config_files` is now a warning-only compatibility alias
  for `spark.kindling.bootstrap.config_files`; removal is eligible at 0.13.0.
  The alias no longer owns Lakeflow-specific file validation or YAML parsing.
- `LakeflowConfigSourceError` remains importable for one release cycle as a
  deprecated subclass of `LakeflowAppSelectionError`; it is no longer raised,
  and source diagnostics now come from the shared configuration loader.

## [0.12.35] - 2026-09-08

### Added

- Databricks Lakeflow pipelines can set `kindling.lakeflow.config_files`
  to a comma-separated list of deployed YAML paths for structured Kindling
  configuration loaded by `declare_from_pipeline_config()`. The files can
  define `dataentities:`, `dataentities-bytag:`, `datapipes:`, and
  `datapipes-bytag:` sections while preserving dotted logical entity IDs;
  flat bridged pipeline-configuration keys still take precedence, and
  behavior is unchanged when the key is unset.

## [0.12.34] - 2026-09-08

### Added

- Configurable SDP and Databricks Lakeflow output dataset names via
  `kindling.sdp.dataset_naming: leaf`. The default keeps replacing dots
  with underscores. Internal reads, AUTO CDC, and temporal declarations
  use the configured names.

### Changed

- Declaration validation rejects collisions among selected output names and
  generated AUTO CDC/temporal datasets, including implicitly emitted episodes.
  Conditional temporal helper names are reserved for future rule updates.
- Dataset naming configuration accepts case and surrounding whitespace; invalid
  modes are collected with other declaration errors. External table resolution
  stays independent and is documented with explicit consumer-name overrides.

## [0.12.33] - 2026-09-07

### Added

- Batch pipes can declare `driving_entity_ids` to read multiple inputs
  incrementally, with independent source cursors and execution whenever any
  driving input has data. Omission preserves the first-input default; other
  inputs remain full reference reads.
- Temporal chains can span multiple base-event source entities, with each
  source watermarked independently. Reverting this after apps adopt
  multi-source chains would require those apps to normalize sources into a
  staging entity again.

### Changed

- Streaming pipes select their streamed inputs from `driving_entity_ids`:
  every declared driving input is read as a stream and every other input
  stays a full reference read, so one declaration means the same thing in
  batch and in streaming. Omitting the field preserves the first-input
  default. A pipe still runs as one query against one checkpoint
  (`{checkpoint_root}/{pipeid}`), with Spark tracking per-source offsets
  inside it, and the pipe body still receives one frame per input and
  composes them. Two consequences of several driving sources in one query:
  it advances at the pace of its slowest source, and adding a source later
  needs a new checkpoint.

### Removed

- Removed the temporal chain multi-source engine attribute, config key, and
  single-driving-entity restriction. No action is required for downstream
  engines.

### Fixed

- A failed watermark cursor save after a successful output write no longer
  aborts updates for other driving sources or reports the output persist as
  failed. Failed captures remain pending for retry; the next read recognizes
  that retry without emitting a misleading missing-lifecycle warning.

## [0.12.32] - 2026-08-26

Stable release. Promotes the 0.12.32a3–a9 alpha series (see entries below)
to stable; no code changes since 0.12.32a9.

## [0.12.32a9] - 2026-08-25

### Fixed

- **A parallel batch generation's first write to a new Delta destination
  could fail with `IllegalStateException: No api url found in local
  command context`** on a Unity Catalog-governed (Shared/Standard access
  mode) cluster. `GenerationExecutor` hands each pipe in a parallel
  generation to a `ThreadPoolExecutor` worker thread; if that pipe's
  output table didn't exist yet, the managed-table-creating `saveAsTable`
  call happened on the worker thread instead of the thread that owns the
  Spark Connect session's command context, and Unity Catalog's ACL
  permission check couldn't resolve the workspace API URL from there.
  `GenerationExecutor` now ensures every pipe's output destination exists
  up front, sequentially, on the calling thread, before any pipe in a
  parallel generation is dispatched to a worker thread.

## [0.12.32a8] - 2026-08-25

### Fixed

- **`remove_duplicates()` built `Window.partitionBy()` with no columns for
  append-only/keyless entities (`merge_columns=[]`)**, e.g.
  `temporal.chain.events`. An empty `partitionBy()` collapses to a single
  global partition, so ranking would silently keep only one arbitrary row
  from the entire dataset, and trigger Spark's "No Partition Defined for
  Window operation" warning on every initial full read
  (`WatermarkManager._legacy_version_read` and
  `DeltaEntityProvider.read_entity_changes`). `remove_duplicates()` now
  skips window/row-number ranking entirely when `keycolumns` is empty, so
  every row passes through unchanged.

## [0.12.32a7] - 2026-08-25

### Fixed

- **A watermarked read against a memory-backed entity crashed with
  `AttributeError: '...EntityProvider' object has no attribute
  'get_entity_version'`.** `WatermarkManager._read_changes` routed any
  provider that isn't `IncrementalReadableEntityProvider` into
  `_legacy_version_read`, which assumed it must therefore implement the
  older `EntityProvider` interface's version-tracking methods
  (`get_entity_version`/`read_entity_since_version`). A provider built on
  the newer split-interface design (`BaseEntityProvider` et al. --
  `MemoryEntityProvider` among them) is neither, and has no notion of a
  table "version" at all. `_legacy_version_read` now detects that case
  and falls back to a plain full read every time instead of crashing;
  watermarking simply has no effect for such an entity.

## [0.12.32a6] - 2026-08-25

### Fixed

- **`kindling env update` still failed with "conflicting URLs" the first
  time it tried to update a workspace member alongside the root.** The
  fix that made `env update` propagate to every nested project declaring
  Kindling (previous release) called `uv add` once per project in
  sequence -- but `uv add`/`uv remove` always locks the *whole* uv
  workspace against what's on disk right now, so updating the root while
  a member's pyproject.toml still held yesterday's URL failed
  immediately, before the loop ever reached that member. Each `uv add`
  in a multi-project update now passes `--frozen` (write the manifest
  only, no per-add lock), and the trailing `uv sync` resolves the whole
  workspace once, after every target has already been rewritten.

## [0.12.32a5] - 2026-08-25

### Fixed

- **A keyless/append-only entity (`merge_columns=[]`) with an unset
  `write.mode` tag crashed with `IndexError: list index out of range`
  instead of appending.** The batch persist path
  (`SimpleReadPersistStrategy._persist_output`) called `merge_to_entity`
  whenever `write.mode` was unset and the provider supported merge,
  regardless of whether the entity actually declared any merge/business
  keys -- `_build_merge_condition` then indexed `cols[0]` on an empty
  list. The streaming path (`SimplePipeStreamStarter`) already checks
  `merge_columns` before defaulting to merge; the batch path now mirrors
  it, defaulting to append when the entity has no merge columns. An
  explicit `write.mode: merge`/`insert` tag still reaches the provider
  unchanged.

## [0.12.32a4] - 2026-08-25

### Fixed

- **`kindling env update` left a nested project's own Kindling pin
  untouched, breaking the next `uv sync`/`uv add` in the workspace.** It
  only rewrote the version at `--project`'s own pyproject.toml (adopting
  a nested project's declaration into the root when the root had none),
  but never updated that nested project's own copy, nor any other
  workspace member that independently declares Kindling. In a `[tool.uv.
  workspace]` monorepo this left the root and a member pinned to two
  different releases, and uv's resolver correctly refused to lock the
  result ("conflicting URLs for package spark-kindling") on the very next
  sync -- recreating the exact same conflict on every subsequent release.
  `env update` now also updates every other project under `--project`
  that declares its own Kindling dependency, so the whole workspace
  converges on one release together.

- **Remote app runs could silently install a very old, wrong Kindling
  wheel.** `DataAppManager._select_best_wheel` (used to resolve an
  unpinned `spark-kindling`/`spark-kindling-*` entry in `lake-reqs.txt`
  against every wheel in the artifacts `packages/` directory) sorted
  candidates ascending by `(priority, version)` and returned index `0` --
  which picks the *lowest* version within the winning priority group, the
  opposite of the intended "prefer higher version." Any lake packages
  directory holding more than one version of the same wheel (the normal
  state after more than one `kindling runtime deploy`/release) could
  resolve an unpinned dependency to the oldest version present instead of
  the newest, with no warning. Now correctly picks the highest version
  within the best-priority group.
- **`kindling app deploy --platform databricks` silently uploaded nothing on
  a Unity Catalog volume-only setup.** `DatabricksAPI.deploy_app`/
  `cleanup_app` only understood ABFSS (`storage_account`/`container`),
  even though the rest of the class already resolves a Volumes artifacts
  root (`artifacts_path`/`KINDLING_ARTIFACTS_STORAGE_PATH`) for job
  submission and cluster logs. With no ABFSS storage account configured,
  app deploy printed "Storage account/container not configured. Files not
  uploaded." and reported the deploy as successful anyway. Both methods now
  resolve the artifacts destination the same way the rest of the class
  does and upload through the shared `ArtifactStore` abstraction, so a
  Volumes-only Databricks setup works without also needing an Azure
  storage account.
- **`kindling env update`/`kindling env bootstrap` could leave a uv workspace
  looking "in sync" while installing none of its Kindling packages.** Both
  commands finish by running `uv sync`, but bare `uv sync` at a `[tool.uv.
  workspace]` root only installs the *root* package's own dependencies --
  for a project shaped like the CLI's own "adopt from nested project" case
  (a thin root with no Kindling dependency of its own, real dependencies
  declared by a workspace member under `packages/`/`apps/`), that silently
  skipped the member entirely. `uv` still reported the sync as clean, but
  `spark-kindling`/`spark-kindling-cli` were never installed and the
  `kindling` console script never got created in `.venv/bin`, so `kindling`
  on `PATH` fell through to any devcontainer-preinstalled global CLI
  instead. Both commands now run `uv sync --all-packages`, which is a no-op
  on a non-workspace project.

## [0.12.32a3] - 2026-08-25

### Fixed

- Updated `kindling package deploy` and `kindling package check` to read PEP 621
  project metadata and build wheels with uv, while retaining support for legacy
  Poetry metadata.

## [0.12.32a2] - 2026-08-25

### Changed

- **The CLI now owns framework bootstrap for every local/standalone
  command; apps no longer call `initialize_framework()` themselves.**
  Previously, `entity tags`/`entity list/show/validate`/`app validate/
  check/inspect`/`pipeline run/list/show`/`migrate *` all required
  `app.py` to define an `initialize(env, config_dir)` function that
  called `initialize_framework()` itself (hardcoding `platform:
  "standalone"`), while `kindling app run` used a completely different,
  incompatible convention (a top-level script, framework already
  initialized externally, no `initialize()` at all) — a freshly
  scaffolded app failed every inspection command until someone hand-wrote
  `initialize()`. Now the CLI resolves env/platform/config_files itself
  (the same resolution `kindling config show` already does) and calls
  `initialize_framework()` unconditionally before loading any app code,
  for both conventions alike. `--platform` (already accepted by `entity
  tags`/`pipeline show --tags`) now actually reaches the framework
  instead of being silently dropped in favor of standalone.
- **Entity/pipe registration is driven by `lake-reqs.txt`, not hand-written
  imports.** The existing `--local-package` auto-registration walker
  (`pkgutil.walk_packages` over `<package>.entities/.pipes/.ingestion`,
  in `kindling.bootstrap`) is now driven by every package `lake-reqs.txt`
  declares, not just packages passed via `--local-package` — an app
  never "owns" a package (entities/pipes always live in one or more
  separate `packages/<name>/` packages this app depends on), and
  `lake-reqs.txt` is the existing, already-per-line manifest of those
  dependencies. `app.py` is now optional everywhere except `kindling app
  run` (nothing to execute without it); when present, it's imported for
  its `if __name__ == "__main__":` block only — plain Python semantics
  mean inspection commands (which import, never exec-as-main) never run
  it, so custom execution logic there can't accidentally fire during
  `entity tags`/`app validate`. New `kindling.apps` module
  (`run_batch_app`/`run_streaming_app`/`run_file_ingestion_app`) holds
  the reusable execution helpers a thin app's `__main__` block calls —
  the CLI/runner never special-cases an app's execution pattern.
  Existing hand-written `initialize()`/`register_all()` apps (with no
  `lake-reqs.txt`) need zero changes: `initialize()` is still called
  when present, so `register_all()`'s imports still fire and any other
  custom logic in it is preserved; its own `initialize_framework()` call
  becomes a harmless no-op re-init. Scaffold templates updated to match:
  `lake-reqs.txt` declares the app's package by default, and the four
  `app*.py.j2` templates lost their dead "import your domain modules"
  comment boilerplate.

## [0.12.32a1] - 2026-08-24

### Added

- **New CLI config/entity/pipe introspection and health-check commands**:
  `kindling config show`/`kindling config diff` print the merged
  base -> platform -> env `settings.yaml` stack (and diff two env/platform
  combinations) without starting Dynaconf or Spark; `kindling entity list`
  and `kindling pipeline show` round out `entity`/`pipeline` with the
  listing/show commands the other side already had; `kindling entity tags`
  and `kindling pipeline show --tags` print an entity/pipe's fully resolved
  tags annotated with the config layer that last set each one
  (`dataentities-bytag:`/`dataentities:`/`entity_tags:` and their
  `datapipes` counterparts); `kindling app check` and `kindling package
  check` are new composite health checks (app-import smoke test, entity/
  pipe graph validation, optional deployed-runtime version-skew check for
  `app check`; Poetry metadata, `src/` layout, and a real wheel build for
  `package check`). Resolved `@secret:` values are redacted by default
  everywhere tags/config are printed; `--reveal-secrets` opts in with a
  warning banner. `--trace`/`--trace-level` on `app run`/`pipeline run` are
  documented sugar for `--param print_trace=true`/`--param
  kindling.telemetry.tracing.level=<level>`. See
  `docs/proposals/kindling_cli_devex_gaps.md`.
- **`kindling env check` reports Kindling version alignment**: if
  `pyproject.toml` declares any Kindling dependency, prints its pinned
  version and whether a newer release is available (e.g. `spark-kindling:
  1.2.3 (latest: 1.3.0 -- run \`kindling env update\`)`). Informational only
  — never fails the check, and degrades gracefully without network access.
- **`kindling env bootstrap`**: ensures a project can load Kindling, adding
  the framework, SDK, and CLI (pinned to a release wheel URL, default:
  latest) only if none is declared yet in `pyproject.toml`; otherwise a
  no-op aside from `poetry install --sync`. This is now the generated
  devcontainer's `postCreateCommand` — the devcontainer image itself no
  longer installs the Kindling framework or SDK directly (see Changed).
- **`kindling env add <package>`**: adds a Kindling framework or extension
  package (e.g. `spark-kindling-ext-databricks`) as a project dependency,
  pinned to the exact wheel published in a Kindling GitHub release (default:
  latest) via `poetry add <release wheel URL>`. No local wheel cache or
  Poetry source configuration is required. If the package is already
  declared anywhere in the project, its existing dependency group and
  `extras` are read from `pyproject.toml` and re-supplied automatically —
  Poetry does not preserve either on its own when re-adding an existing
  URL dependency.
- **Databricks Lakeflow system test for the general SDP execution path**:
  `tests/system/extensions/databricks/test_lakeflow_engine_platform.py`
  deploys a new `lakeflow-engine-test-app` (two materialized views, SDP
  inferring the dependency between them) into a real serverless pipeline
  and validates application selection, `sdp`/`databricks_sdp` configuration
  overlays, dataset metadata, and Lakeflow expectations (warn/drop).
  Wheel-version resolution, notebook generation, update polling,
  error-event reporting, SQL execution, and warehouse selection — duplicated
  across the existing SCD and temporal Lakeflow platform tests — are now
  shared via a new `lakeflow_test_helpers.py`.
- **Generic `provider.kafka.<option>` passthrough for the Event Hub
  provider's Kafka transport**: any tag under that prefix is forwarded
  verbatim as a Kafka connector option (prefix stripped) instead of
  requiring a named mapping per option — e.g. `provider.kafka.includeHeaders:
  true` includes Kafka record headers as a `headers` column. Backed by a new
  shared `BaseEntityProvider._extract_prefixed_options()` helper other
  providers can reuse for the same pattern.

### Changed

- **`kindling env update` no longer mutates `/opt/kindling-packages`**: it now
  scans `pyproject.toml` for every dependency named `spark-kindling` or
  `spark-kindling-*` (framework, SDK, CLI, and any extensions added via
  `env add`), wherever declared, and re-points each at its matching wheel in
  the target Kindling release via `poetry add <release wheel URL>` — no
  local wheel cache, PEP 503 index, or Poetry source configuration involved.
  Existing dependency group and `extras` are preserved automatically.
  `--package-dir`, `--no-project`, `--no-global`, and `--no-sudo` are removed
  since there is no longer a shared cache or global reinstall step.
- **`kindling repo init`/`kindling package init` now generate Kindling
  dependencies pinned to a release wheel URL** (`spark-kindling = { url =
  "https://github.com/sep/spark-kindling-framework/releases/download/v<version>/
  spark_kindling-<version>-py3-none-any.whl", extras = [...] }`) instead of an
  open-ended `>=<version>` constraint against a local `[[tool.poetry.source]]`
  index. Generated projects no longer need `/opt/kindling-packages` or a
  local Poetry source at all — `poetry.lock` is the sole source of truth for
  the pinned version. The generated devcontainer's `postCreateCommand` is
  now `kindling env bootstrap` (see Added), also fixing a dead health check
  that always failed (`import spark_kindling` — the importable module is
  `kindling`, not `spark_kindling`) and silently ran on every container
  creation.
- **The devcontainer image no longer builds or installs the Kindling
  framework/SDK from source**: `.github/Dockerfile.devcontainer` previously
  ran `poetry build` against whatever source commit triggered the image
  build and `pip install`ed the result into system Python. That wheel's
  version only corresponds to a real, fetchable GitHub release when the
  image is built from a release tag — a `workflow_dispatch` dev build is
  not, and every project's release-wheel-URL dependency (pinned from that
  image's installed version, see above) would silently 404 on
  `poetry install`. The image now installs only the Kindling CLI, resolved
  from the latest *published* GitHub release, and relies on
  `kindling env bootstrap` to add the framework/SDK to each project as a
  normal Poetry dependency.
- **The devcontainer image build is no longer tied to Kindling release
  tags**: since it no longer bundles a specific Kindling version (see
  above), `.github/workflows/ci.yml` now rebuilds and publishes it when its
  own inputs change (`.github/Dockerfile.devcontainer`,
  `.github/kindling-agent-reference.md`) on a push to `main`, via a new
  `devcontainer_changed` classifier output — not when a Kindling package
  release happens to be classified `runtime`. `workflow_dispatch` remains
  available as a manual trigger. The published tag is now `build-<sha>`
  rather than a Kindling version string.
- **Generated CI (`kindling repo init`) now runs in `devcontainer:latest`**
  instead of `devcontainer:<kindling_version>`. That version-tagged image was
  never guaranteed to exist — the devcontainer is only rebuilt when its own
  inputs change (see above), not on every Kindling release — so a project
  pinned to a version that never got a matching image build would have had
  CI fail to pull its container entirely.
- **Proposal archive reconciled with shipped and superseded work**: ten completed
  or superseded design records moved under `docs/proposals/obsolete/`; active
  SDP, Event Hub transport, and package-config proposals now state their actual
  implemented scope and remaining work.
- **`kindling.bootstrap.load_workspace_packages` now defaults to `false` on
  every platform**, not just `standalone`. Previously fabric/synapse/
  databricks defaulted to `true`, silently scanning and loading
  workspace/notebook packages during bootstrap unless an app explicitly
  opted out. Apps that rely on workspace-package loading must now set
  `kindling.bootstrap.load_workspace_packages: true` explicitly.
- **`kindling env add`/`env update`/`env bootstrap`/`env check` now read and
  write uv's dependency schema exclusively** (`[project.dependencies]` +
  `[tool.uv.sources]` + `[dependency-groups]`), shelling out to `uv add`/
  `uv sync` instead of `poetry add`/`poetry install --sync`. The
  Poetry-schema code path was removed outright rather than kept alongside
  it — these commands no longer work against a `[tool.poetry.dependencies]`
  project. A one-off `scripts/migrate_domain_project_to_uv.py` converts an
  existing Poetry project to uv in place (optionally wiring up a
  `[tool.uv.workspace]` root); it is a standalone script, not a
  `kindling_cli` command, meant to run once per project and then be
  deleted. New-project scaffolding (`kindling repo init`/`package init`,
  the generated devcontainer/CI templates) is unchanged and still
  Poetry-based — see `docs/proposals/poetry_to_uv_migration.md` for the
  scope and rationale.

### Fixed

- **`kindling entity tags`/`kindling app validate` could fail with
  `KindlingNotInitializedError`**: both commands load `app.py` by executing
  it and only calling its `initialize()` afterward, so an `app.py` that
  imports an entity/pipe-registering module above its own `initialize()`
  definition (a natural but undocumented-against ordering mistake) fired
  that module's `@DataEntities.entity`/`@DataPipes.pipe` decorator before
  the framework was up. `_load_app_module` now retries once — pre-
  initializing the framework (using the same settings.yaml/
  settings.\<env\>.yaml discovery `kindling config show` already uses, so
  reported tag provenance is unaffected) and reloading — whenever the first
  attempt fails that way, matching the initialize-then-load order `kindling
  app run` already uses. Apps that already defer their registering imports
  inside `initialize()` succeed on the first attempt as before; `kindling
  config show` and `kindling pipeline run`/`migrate *` are unaffected.
- **`GET /releases/latest` could resolve to an alpha release**: `ci.yml`'s
  release-publishing steps never set `prerelease` on `softprops/action-gh-
  release`, so every tag-pushed release — including alpha releases like
  `v0.12.22a1`/`v0.12.22a2` (both confirmed published with
  `prerelease: false`) — was eligible to be GitHub's "latest" release.
  Anything resolving "latest" during the window before the next full release
  shipped (`kindling env update`/`env add`/`env bootstrap`, or the
  `spark_kindling-current-url.txt` install recipe in the docs) would have
  silently picked up an alpha. A new step computes `prerelease` from the tag
  using the same PEP 440 alpha/beta/rc pattern `bump_version.py` already
  uses (`softprops/action-gh-release`'s own `prerelease: auto` detection
  expects a hyphenated SemVer prerelease tag, which this project's
  `0.12.22a1`-style tags are not, so it wasn't a safe alternative).
- **Event Hub AMQP header decoding (`provider.amqp_headers: true`) could
  crash Spark executors with `ModuleNotFoundError: No module named
  'kindling'`**: `_decode_amqp_headers_udf` wrapped a module-level function,
  which Spark ships to every executor via cloudpickle by *reference*
  (reconstructed with `import kindling...` on the receiving side) — fatal on
  any executor without kindling installed, which is every executor by
  design (kindling stays driver-side). The UDF's function is now built
  entirely inside a local factory (`_build_decode_amqp_headers_udf`), so
  cloudpickle embeds it by value instead — no import of anything beyond the
  stdlib `struct` module required to unpickle or run it on a worker. A new
  regression test spawns a real subprocess with kindling's import path
  removed and proves the UDF's function unpickles and runs correctly there.
- **Databricks SDK job submission ignored `KINDLING_ARTIFACTS_STORAGE_PATH`**
  (gh#216): `DatabricksAPI.from_env()` only ever read the legacy
  `AZURE_STORAGE_ACCOUNT`/`AZURE_CONTAINER`/`AZURE_BASE_PATH` triple, so
  `kindling app run --platform databricks` / `kindling app job register`
  failed job submission with `InvalidParameterValue: Invalid python file
  reference: artifacts/scripts/kindling_bootstrap.py` on any workspace
  configured with `KINDLING_ARTIFACTS_STORAGE_PATH=/Volumes/...` and no
  legacy Azure storage vars set. `DatabricksAPI` now accepts an
  `artifacts_path` (populated from `KINDLING_ARTIFACTS_STORAGE_PATH`) that
  takes precedence over the legacy ABFSS synthesis; a Databricks Volumes
  path now resolves to a valid, non-bare `python_file`. Existing
  `AZURE_STORAGE_ACCOUNT`-only configurations are unaffected. When neither
  is configured, artifact resolution now raises an actionable `ValueError`
  instead of silently falling back to the bare `"artifacts"` literal.
- **Databricks job clusters now get a UC-compatible access mode whenever the
  resolved job paths point at Unity Catalog Volumes** (gh#217). `_build_job_spec`
  previously only set `data_security_mode=SINGLE_USER` when the opt-in
  `cluster_logs_volume` was provided, so any other new-cluster submission
  whose `artifacts_storage_path` or `python_file` resolved to `/Volumes/...`
  (directly, via an explicit `python_file`/`bootstrap_script_root` override,
  or via classic-mode env vars) still got a legacy "No Isolation Shared"
  cluster, which cannot read Unity Catalog Volumes regardless of grants.
  Detection now also checks the shape of the resolved `artifacts_storage_path`
  and `python_file`; cluster log delivery (`cluster_log_conf`) remains a
  separate, still-opt-in decision.

## [0.12.6] - 2026-08-10

### Added

- Added `--param KEY=VALUE` and `--parameters` runtime configuration overrides to standalone
  `kindling app run` executions, matching remote app runs.

## [0.12.4] - 2026-07-30

### Added

- **`MemoryEntityProvider.merge_to_entity()`** (gh#220): the in-memory
  provider now supports the same `merge_to_entity` contract as
  `DeltaEntityProvider` — SCD Type 2 upsert (`scd.type=2`), insert-only
  (`write.mode=insert`), and full-row SCD1 upsert (default) — implemented as
  plain DataFrame joins/unions rather than a Delta `MERGE INTO`. This lets
  `kindling_ext_temporal.ingest_conditions()` (and any other caller that
  merges into an entity) be exercised against Memory, the framework's
  no-external-dependency test provider, instead of only against a real Delta
  table.
- **Registry-declared temporal conditions** (`kindling_ext_temporal`, gh#222):
  a second, explicit `condition_source` for condition engines, alongside the
  existing table-backed rules-as-data path.
  - `DataConditions.register(...)`: declares a static, application-owned
    condition directly in Python — `enter_when`/`exit_when` are
    `Callable[[DataFrame], Column]` predicate builders invoked with the
    scoped events DataFrame at execution time, rather than serialized SQL
    strings. Required fields and duplicate `condition_id`s raise
    `ConditionValidationError` immediately (registry conditions are code,
    not data, and fail fast rather than being quarantined).
  - `DataEvents.condition_engine(..., condition_source="registry")`:
    evaluates the condition registry's current contents instead of the
    table-backed conditions entity — zero conditions table/entity
    involvement. `condition_source="table"` (the default, unchanged) keeps
    reading rows from the configured current conditions entity.
    Event-type graph cycles in the registry are rejected at this
    declaration call. `declare_temporal_chain()`/`collapse_temporal_chain()`
    omit the conditions-current input entirely for a chain whose declared
    condition engines are all registry-sourced, and raise if a table rule
    and a registry rule combine into a cross-source event-type cycle.
  - Both sources normalize to the same `ConditionRule` representation and
    emit the same `{condition_id}.entered`/`.exited` boundary events through
    `ConditionEngineRunner`, so a table rule and a registry rule can execute
    side by side in the same pass.
  - Existing table-backed declarations, entities, schemas, and chain
    behavior are unchanged.

### Changed

- `augment_schema_for_scd2`, `quote_sql_identifier`, and
  `build_null_safe_change_condition` moved from `entity_provider_delta.py`
  (as private, Delta-only helpers) to `data_entities.py` as public,
  provider-agnostic functions. `DeltaEntityProvider` behavior is unchanged;
  `_augment_schema_for_scd2` is now a one-line delegate to the shared
  function.

### Fixed

- **`ingest_conditions()` no longer crashes with a raw `AttributeError`
  against a non-merge-capable provider** (gh#221):
  `kindling_ext_temporal.conditions.ingest_conditions()` called
  `provider_factory(entity).merge_to_entity(...)` unconditionally. It now
  raises a clear `ValueError` naming the entity and the concrete provider
  implementation class when the resolved provider does not implement
  `merge_to_entity` (csv, parquet, sql, adx today), matching the existing
  guard in `simple_read_persist_strategy.py`. The message names the
  provider's class rather than the entity's `provider_type` tag, since
  that tag is always `"delta"` for `silver.conditions` regardless of the
  actual provider resolved.

## [0.12.3] - 2026-07-29

### Added

- **`collapse_temporal_chain()`** (`kindling_ext_temporal`): supersedes
  `declare_temporal_chain()` for the common case. `declare_temporal_chain`
  only ever added the two composite chain pipes, leaving the per-declaration
  base-event/condition-engine/episode/episode-event pipes still registered
  alongside them; `collapse_temporal_chain` additionally unregisters those
  superseded pipes and returns the corrected pipe id list.
- New `kindling.temporal.autocollapse` config key (default `true`): any
  `run_datapipes`/`run_datapipes_dag` call whose requested pipes reference a
  per-declaration temporal pipe is automatically collapsed before execution
  starts, so most apps never need to call `collapse_temporal_chain()`
  directly. Disable with `kindling.temporal.autocollapse: false` to run one
  granular per-declaration pipe standalone (e.g. for debugging).
- Every temporal pipe now carries a `temporal.lowering` tag (`declared` for
  per-declaration pipes, `chain` for the composite chain pipes), exported as
  `TEMPORAL_LOWERING_TAG`/`TEMPORAL_LOWERING_DECLARED`/`TEMPORAL_LOWERING_CHAIN`
  — the reliable way to distinguish the two lowerings, since `pipeid` itself
  is user-overridable.
- `DataPipesRegistry.unregister_pipe()` (`kindling.data_pipes`): the registry
  previously had no removal primitive at all.

## [0.12.2] - 2026-07-29

### Added

- **Comprehensive tracing instrumentation** (gh#210): every major framework
  operation now produces a coherent span tree on all three trace providers.
  - Entity-provider operations (read/write/append/merge/replace/ensure/
    stream setup) are traced automatically at the `EntityProviderRegistry`
    chokepoint (`kindling.trace_ops`) — object identity, `isinstance`
    capability probes, and `hasattr` checks are preserved; micro-batch hot
    loops never produce spans.
  - Structural seam spans: pipe read/persist, watermark
    get_cursor/save_cursor/read_changes, config reload, migration
    plan/apply/per-entity/per-change/blue-green sub-steps/snapshot,
    orchestrator plan/generation/pipe (covering retries), streaming
    orchestrator start/stop and recovery attempts, file ingestion
    (per-file at verbose level), and job deploy/create/run.
  - Bootstrap span tree: phase windows (config download → app run) are
    recorded and retro-flushed as `kindling.bootstrap/initialize` plus one
    child per phase with faithful timestamps via the new
    `SparkTraceProvider.record_span` (concrete ABC default, so third-party
    providers keep working).
  - Design-time CLI spans (`kindling.cli`) around workspace init/deploy,
    app deploy/run, package deploy, and runtime deploy, gated by
    `KINDLING_TRACE=1` (no ConfigService exists pre-app-load).
  - New config keys `kindling.telemetry.tracing.enabled` (default true)
    and `kindling.telemetry.tracing.level` (minimal/standard/verbose,
    default standard), read once at initialization.
  - Spans now carry `parent_id`/`parentSpanId`, so trees are linked
    explicitly rather than inferred from time containment.
  - Public `kindling.test_framework.RecordingTraceProvider` for asserting
    span structure in tests (`find()`/`tree()` helpers).
  - Decision record: `docs/proposals/obsolete/comprehensive_tracing_instrumentation.md`.

### Changed

- **Span names normalized to the `kindling.<area>` convention** (gh#210):
  `data_pipes_executer/execute_datapipes` → `kindling.pipes/run`,
  `pipe-{pipeid}/execute_datapipe` → `kindling.pipes/pipe.run` (+`pipe_id`
  attr), `data_utils/merge_and_watermark|replace_entity_table` → single
  `kindling.pipes/persist` span, stage spans → `kindling.pipes/stage`,
  `kindling-app-{name}/*` → `kindling.apps/*` (+`app_name` attr),
  `SimpleFileIngestionProcessor/process_path` → `kindling.ingestion/process`,
  `query-{label}/streaming_query` → `kindling.streaming/query` (+ label
  attr), generation executor `execute_{mode}` → `kindling.orchestrator/run`.
  Dashboards keyed on the old names must re-key. Span attributes are now
  whitelisted per seam — `pipe.tags`/caller-supplied stage details are no
  longer exported wholesale (tags may carry credential references).
- `EventBasedSparkTrace` restores the enclosing span on exit: consecutive
  top-level operations in one session now get distinct trace ids (matching
  the plain and OTel providers) instead of blurring into one trace.

### Fixed

- **Failed merges can no longer advance the watermark past unpersisted
  data**: the batch persist path swallowed merge/append failures inside a
  `reraise=False` span, fired `persist.after_persist`, and let
  WatermarkAspect record the pending cursor. The consolidated persist span
  propagates failures, pairing `persist.persist_failed` with the raise.
- `AzureMonitorTraceProvider.start_span` constructed `SparkSpan` without
  the required `traceId` (TypeError on first manual span under the otel
  provider); it now adopts the OTel trace id when available.
- File ingestion's trace component no longer names a nonexistent class.
- **Databricks ad-hoc app runs no longer raise `AttributeError`** (gh#214).
  `DatabricksAPI._submit_one_time_run` called
  `self.client.jobs.runs.submit(...)`, but `WorkspaceClient.jobs` has no
  `.runs` sub-namespace — `submit` is a direct method on `jobs`, matching
  every other call site in the file. This broke `kindling app run
  --platform databricks` for every ad-hoc run.

## [0.12.1] - 2026-07-29

### Fixed

- **Databricks pre-flight no longer hard-requires `DATABRICKS_TOKEN`**
  (gh#211). The CLI run gate and `env check` now accept any of the SDK's
  auth alternatives, evaluated in the SDK's resolution order:
  `DATABRICKS_TOKEN`, the `AZURE_TENANT_ID`/`AZURE_CLIENT_ID`/
  `AZURE_CLIENT_SECRET` service principal triple, or a usable Azure CLI
  session (probed lazily and secret-safely with
  `az account get-access-token --output none`). Pre-flight failures list
  all three alternatives plus the PAT-disabled workaround (minting an
  Entra ID token for the Databricks first-party resource). A partial
  service principal triple is called out by name — the SDK silently
  ignores it and falls through, so pre-flight is where users learn this.
  `env check --platform fabric|synapse` is now aligned with the run gate
  and the auto-detect path: a wholly absent service principal triple
  passes with an informational `az login / managed identity` line instead
  of failing (a partial triple still fails naming the missing vars). CI
  jobs that relied on `env check --platform fabric|synapse` to enforce
  service-principal presence will now pass in that no-SP case.
  Pre-flight resource vars are also reconciled with what the SDK clients
  actually require: `env check --platform fabric` now checks
  `FABRIC_LAKEHOUSE_ID` alongside `FABRIC_WORKSPACE_ID` (matching the run
  gate and `FabricAPI.from_env`), and the synapse run gate now requires
  `SYNAPSE_SPARK_POOL_NAME` alongside `SYNAPSE_WORKSPACE_NAME` (matching
  `env check` and the Livy batch URLs `SynapseAPI` builds) — synapse runs
  without a pool name previously passed pre-flight and then failed
  against `sparkPools/None`.

## [0.12.0] - 2026-07-28

### Changed

- **Extension distributions renamed to `spark-kindling-ext-*`.** The five
  extensions still published as `kindling-ext-*` (adx, cosmos, otel-azure,
  temporal, visualization) now share the `spark-kindling-ext-*` namespace
  with sdp and databricks. Import names are unchanged (`kindling_ext_*`).
  `kindling.extensions` entries written against either naming generation
  keep working: the loader treats `kindling-ext-X` and
  `spark-kindling-ext-X` as aliases when checking installed distributions
  and when matching wheel filenames in artifacts storage.

### Added

- **Artifact store abstraction — UC Volumes and local artifacts roots**
  (gh#207, Phase 1): new `kindling_sdk.artifact_store` module. The CLI's
  deploy commands (`workspace init`, `workspace deploy`, `package deploy`,
  `runtime deploy`, plus `app run`'s version check) now write through a
  store dispatched on the artifacts path's shape: `abfss://…` (existing
  Azure behavior, unchanged), `/Volumes/<catalog>/<schema>/<volume>/…`
  (Databricks Files API), or a local directory / `file://` (tests, local
  dev). The destination resolves from one value — `--artifacts-path`, then
  `KINDLING_ARTIFACTS_STORAGE_PATH` (the env spelling of the runtime's
  existing `artifacts_storage_path` config key, so one variable configures
  both sides), then the legacy `AZURE_STORAGE_ACCOUNT`/`AZURE_CONTAINER`/
  `AZURE_BASE_PATH` triple (deprecated but fully supported, synthesized to
  abfss). `runtime deploy --source/--dest` accept any store root, so
  staging→prod promotion works across backends; `dbfs:/` roots are
  rejected with a Unity Catalog volume hint. `package deploy --json` now
  reports a scheme-neutral `artifacts_path` (legacy `storage_account`/
  `container` fields kept for abfss for one minor release) and no longer
  contaminates JSON stdout with per-wheel progress echoes. Requires
  databricks-sdk >= 0.20.0 (Files API directory operations) for volume
  roots.
- **Config override overlay for pipes and entities**: top-level
  `datapipes:`/`dataentities:` config sections now overlay registered
  `PipeMetadata`/`EntityMetadata` via `ConfigPatternMatcher` glob patterns
  (gh#30). Bootstrap applies the overlay once after local package
  registrations import; the compiled patterns persist on the managers, so
  later registrations (workspace packages, app `register_all()`, notebook
  cells) are overlaid at registration — before anything executes.
  Resolution always starts from the original declaration params, so the
  pass is idempotent and re-callable for hot reload
  (`config_service.reload()` + `bootstrap.apply_config_overrides()`).
  Identity and structural fields (`pipeid`/`execute`,
  `entityid`/`schema`/`sql`) are never overridable; underscore keys
  (`_enabled`, `_remove_tags`, ...) are carried inertly until gh#32.
  Entity validation re-runs on overlaid metadata (failing fast at
  bootstrap with config-overlay context), and SCD2 current-row companions
  converge with config — enabling SCD by config creates the companion,
  disabling it removes the auto-created one. Runtime channels keep their
  per-read precedence above baked patterns: `set_entity_tags`, then
  `tag_overrides`.
- **Wildcard config pattern engine**: new `kindling.config_patterns` module
  with `ConfigPatternMatcher` — glob patterns (`*`, `?`, `**`) over
  dot-segmented pipe/entity ids, tiered specificity (exact > single
  wildcard > multi wildcard, last-declared wins ties), and copy-on-merge
  override resolution. Groundwork for wildcard `datapipes:`/`dataentities:`
  config overrides (gh#31); no behavior change until consumers wire it in.
- **Public `kindling.reset()`**: clears in-process framework state (DI
  container, config service, declaration registries, signal handlers, active
  engine reference) for notebook recovery and tests after a failed or repeated
  initialization. Spark sessions, streaming queries, and external resources
  are deliberately untouched; declaration modules must re-register afterward.
- **Per-run entity tag overrides**: `run_datapipes(..., entity_tags={"entity.id":
  {"provider.start": "...", "provider.end": "..."}})` applies JIT tag
  overrides for that run only (both sequential and DAG modes), then
  restores — the parameter channel for per-run values like a provider read
  window in a backfill loop. Overrides win over declared tags and
  config-level `set_entity_tags`, which remains the durable-config channel.

### Fixed

- **Extension import no longer guesses the module name from the pip name.**
  Extension loading derived import names by dash-to-underscore substitution,
  so distributions whose import package differs from their pip name
  (`spark-kindling-ext-sdp` installs `kindling_ext_sdp`) installed
  successfully but their import-time DI registration silently never ran,
  and the already-installed check missed them, re-downloading the wheel on
  every bootstrap. Import names now resolve from installed distribution
  metadata (`top_level.txt`, then the file listing), with the underscore
  heuristic over the name and its rename aliases kept as a fallback for
  PYTHONPATH dev checkouts.
- **Databricks startup no longer scans the whole workspace.** The platform
  service eagerly walked every workspace directory (one REST call each,
  recursively, no timeout) at construction to prime its notebook cache —
  minutes of `initialize()` latency on large workspaces, paid even with
  `load_workspace_packages: false`. The scan now runs lazily on first
  actual use, its REST calls carry timeouts, and it logs at INFO when it
  does run.
- `adx-api` provider: Kusto `dynamic` columns (dicts/lists in the pandas
  result) are serialized to JSON strings before Spark conversion —
  previously reads failed with `PySparkValueError` during Arrow
  conversion; the `tostring()` KQL workaround is no longer required.

## [0.11.1] - 2026-07-23

### Added

- `adx-api` provider: **declarative windowed reads** — `provider.time_column`
  plus `provider.lookback` (e.g. `"30d"`) or explicit `provider.start`/
  `provider.end` bound the read on the time column, and `provider.slice`
  (e.g. `"30m"`, `"2h"`) executes the range as multiple bounded queries.
  Slices that exceed ADX's per-query result-size limit
  (E_QUERY_RESULT_SET_TOO_LARGE) are bisected automatically down to one
  minute. Windowing bounds each query, not total driver memory; loop
  externally with `ConfigService.set_entity_tags` overriding
  `provider.start`/`provider.end` for ranges too large to hold at once.
- `adx-api` provider: `provider.auth: "device_code"` — interactive AAD
  device-code authentication (login URL + code printed on first token
  acquisition; `provider.tenant_id` selects the authority, default
  `organizations`).

### Fixed

- `EntityProviderRegistry.register_provider` over an already-registered type
  now evicts the cached provider instance — previously `get_provider` kept
  serving the old class, so swapping in a provider subclass after any pipe
  had run silently had no effect.

## [0.11.0] - 2026-07-23

### Changed

- **Extension packages moved and renamed**: extensions now live under
  `packages/extensions/` with `kindling_ext_*` module naming
  (`kindling_ext_otel_azure`, `kindling_ext_temporal`, …). Update imports if
  you referenced extension modules directly; pip package names are unchanged.

- Migration now refuses ambiguity instead of proceeding: the planner skips
  non-Delta entities with an explicit `[SKIP]` status (previously a
  memory/parquet/eventhub entity was silently planned as a Delta
  `CREATE_TABLE`), and `migrate apply` fails fast when the plan contains
  inspection errors (previously it skipped errored entities, applied the
  rest, and reported "Migration complete.").

- `persist.before_persist` is now emitted inside the persist failure
  boundary: a raising handler (the supported validation-gate pattern) blocks
  the write, propagates, and pairs with `persist.persist_failed`, so
  watermark bookkeeping discards the pending cursor and a retry re-reads the
  same slice. Observers no longer see an unpaired `before_persist`.

- DAG execution options (`parallel`, `max_workers`, `error_strategy`,
  `pipe_timeout`, `auto_cache`) now resolve config-first from
  `kindling.execution.*` through the hierarchical config layers, with
  function parameters acting as just-in-time overrides. Behavior note:
  deployments that already set `kindling.execution.*` keys will have them
  take effect — previously these options could only be enabled via code.

- Renamed the bootstrap config key `load_local` (YAML) / `load_local_packages` (flat) to
  `load_workspace_packages`, since it controls whether packages are loaded from the platform
  workspace, not "local" packages. The old names still work as deprecated aliases and log a
  warning when used; update `settings.yaml` / `settings.local.yaml` to the new name at your
  convenience.

- Streaming pipes whose output entity declares `merge_columns` now default to
  a per-micro-batch **merge** instead of an append when the sink provider
  supports streaming merges (see Added). Migration note: this applies to
  existing queries under their existing checkpoint — after upgrading, new
  micro-batches merge by business key, but rows appended by earlier runs are
  not retroactively reconciled. If an append-era table already contains
  duplicate business keys, deduplicate or rebuild it before relying on merge
  semantics, or pin the old behavior with the `write.mode: append` entity
  tag. The resolved write mode is logged at query start.

### Added

- **JVM-free telemetry for Databricks UC shared/standard access mode
  clusters**: `spark._jvm` access in the telemetry paths is guarded with
  latched fallbacks, feature discovery probes a new `spark.jvm_bridge`
  runtime capability, and bootstrap swaps in plain-python logger/trace
  providers (`kindling.plain_telemetry`) when the py4j bridge is absent —
  fixing `[JVM_ATTRIBUTE_NOT_SUPPORTED]` crashes on every span. Override
  with `kindling.features.spark.jvm_bridge`. An architecture test now bans
  `_jvm`/`_jsc` outside a justified allowlist.
- **Notebook round-tripping**: `kindling notebook list|pull|push` round-trips
  workspace notebooks (Databricks, Synapse, Fabric) as git-friendly `.py`
  source files (`# COMMAND ----------` cells, markdown as `# MAGIC` blocks —
  the same format the standalone platform reads locally). Backed by new
  `kindling.notebook_source` converters and `kindling_sdk.notebooks` REST
  clients, both usable programmatically. Live-verified byte-identical on all
  three platforms.
- **API-based ADX entity provider in core** (`provider_type: "adx-api"`,
  `[adx]` extra): reads via KQL and append-oriented queued ingestion through
  the azure-kusto Python SDKs — runs where the JVM Kusto connector cannot
  (UC shared clusters, serverless, standalone). Creates tables from the
  declared entity schema via `.create-merge table`. Live-verified round-trip.
- Temporal ontology and episode runtime (`kindling_ext_temporal`): condition
  evaluation, episode lifecycle (determination events, open episodes,
  expiration, invalidation), stateful late real-end revision, validated
  conditions ingestion with per-row quarantine, and chained lowering with
  stratified Lakeflow execution on Databricks.
- Declarative pipelines engine (`kindling_ext_sdp`): declaration-engine
  interface with read classification and capability gating, OSS emission
  engine with write-guard provider and dry-run harness, entity-metadata
  emission with a Databricks Lakeflow adapter, and SCD declared flows
  mapped to Databricks AUTO CDC.
- ADX (Kusto Spark connector) and Cosmos DB entity provider extensions
  (`kindling_ext_adx`, `kindling_ext_cosmos`), both verified against live
  services; Cosmos writes are idempotent upserts by `(id, partition key)`.
- Derived datasets (`dataset.kind: derived`) with atomic replacement writes,
  optionally scoped by `derived.replace_keys`.
- `schema.drift` policy tag — declared handling of write-time schema drift.
- Entity declaration sugar per the tags-first convention (annotations set
  default tags; explicit tags win).
- Kindling data apps selectable in Databricks Lakeflow pipelines.
- Streaming merge support: new `StreamMergeableEntityProvider` capability
  interface (`merge_as_stream` + `is_stream_mergeable`), implemented by
  `DeltaEntityProvider` via `foreachBatch` so every micro-batch runs through
  the batch `merge_to_entity` path — SCD1 upserts and SCD2 version chaining
  (including the per-merge `entity.before_merge`/`entity.after_merge`
  signals) behave identically to batch merges. When the entity declares
  `scd.sequence_by`, each micro-batch is collapsed to the latest row per
  business key by sequence — the same latest-change-per-key convention the
  batch incremental path applies to change feeds — and entities explicitly
  tagged `scd.source_kind: change_feed` without `scd.sequence_by` are
  rejected at query start rather than failing mid-stream. Streaming pipes
  now merge instead of append when the output entity declares
  `merge_columns` and the sink provider supports streaming merges.
- `write.mode` entity tag (`append` | `merge`), honored by both the batch
  persist path and streaming pipes: `append` skips the merge even when the
  provider supports it (append-only fact tables no longer pay MERGE cost);
  `merge` makes the merge requirement explicit instead of a silent append
  fallback. Unset keeps the existing defaults.
- Parquet entity provider (`provider_type: "parquet"`, core): batch and
  streaming read/write of plain-parquet datasets via native Spark, with
  partitioned writes and destination ensuring. For interchange at solution
  boundaries — no transaction log, so no merge and no safe retry; Delta
  remains the provider for internal pipeline storage.
- `skip_dependents` error strategy for DAG execution: on pipe failure, only
  its transitive consumers are skipped (reported with
  `reason: upstream_failed`) while independent branches keep running —
  notebook-DAG (`runMultiple`) dependent-skipping semantics. Select via
  `kindling.execution.error_strategy: skip_dependents` or
  `ErrorStrategy.SKIP_DEPENDENTS`.
- Per-pipe retry for DAG execution: `kindling.execution.retry.attempts` /
  `interval_seconds` (run-level) and `kindling.execution.pipes.<pipeid>.retry.*`
  (per-pipe), with `retry_attempts`/`retry_interval_seconds` as just-in-time
  parameter overrides. Emits `orchestrator.pipe_retrying`; records `attempts`
  on pipe results; warns when retry targets a non-merge-capable provider
  (retried appends are at-least-once).
- New guide: [Migrating from notebook-based execution (`runMultiple`)](docs/guide/migrating_from_runmultiple.md)
  for Synapse/Fabric users moving notebook DAGs to Kindling pipes.
- Added `kindling env update` to refresh Kindling wheels and the local
  devcontainer package index in place, so domain projects can update Kindling
  packages without rebuilding the whole devcontainer.
- Generated packages now include a `poe update-kindling` task that runs the new
  update workflow.

### Fixed

- Watermarking incremental-read correctness: signal-aspect refactor with
  opaque cursors; a failed persist discards the pending cursor so retries
  re-read the same input slice.
- Runtime platform notebook services, live-verified on all three platforms:
  Databricks `get_notebook` no longer corrupts content (it wrapped the whole
  export in one blob cell and dropped every newline) and
  `create_or_update_notebook` no longer silently imports empty notebooks,
  creates parent folders, and accepts bare names; Synapse
  `create_or_update_notebook` now builds Azure SDK models (it previously
  crashed before reaching the API); Fabric notebook create/update uses the
  real item endpoints with status-aware long-running-operation polling
  (async failures were previously reported as success).
- Runtime feature discovery: `kindling.features.discovery: "false"`
  off-switch, `SHOW CATALOGS` short-circuit on large metastores, and the
  DBR version regex.
- Delta ensure-on-write only runs when there is a schema to ensure from.
- Databricks temporal execution homed in the databricks extension.
- Standalone/local Spark sessions created by Kindling now add the available
  Hadoop Azure support JARs from `/tmp/hadoop-jars` to `spark.jars`, not only
  the custom Azure CLI auth provider JAR. This lets local `abfss://` access load
  the Azure Blob FileSystem classes during `kindling app run`.

## [0.10.35] - 2026-06-25

### Fixed

- Updated public GitHub release downloads to use `requests` with HTTPS-only
  release asset URLs so the runtime deploy fix passes the release security
  scan. This supersedes the failed `v0.10.34` tag.

## [0.10.34] - 2026-06-25

### Fixed

- `kindling runtime deploy --source github:*` now downloads public Kindling
  release assets directly from `sep/spark-kindling-framework`, without
  requiring the GitHub CLI or inspecting the caller's current git repository.

### Added

- Added implementation proposals for ABFSS local auth via Azure CLI, CSV
  provider writes, and renaming `load_local` to `load_workspace_packages`.

## [0.10.33] - 2026-06-23

### Changed

- Removed legacy agent workflow references from repository agent instructions and
  quickstart documentation.
- Removed legacy agent tooling setup from the devcontainer configuration.
- Added the app-local settings overlay proposal document.

## [0.10.31] - 2026-06-19

### Fixed

- `kindling app run` (standalone) no longer incorrectly fetches lake-reqs packages from the
  lake by default. Packages already installed in the current Python environment (editable,
  regular pip, devcontainer pre-install, or published to a registry) are used as-is without
  contacting the lake. This fixes a regression where `artifacts_storage_path` was required
  even for purely local runs.
- Fixed `lake-reqs.txt` spec parsing to correctly handle `~=` and `!=` version operators.
- Added `--load-lake` flag to `kindling app run` (standalone-only) to explicitly force
  downloading lake-reqs packages from the lake regardless of local install state.

## [0.10.32] - 2026-06-23

### Changed

- App runtime configuration now treats `app.yaml` as manifest-only and loads runtime
  settings from `settings.yaml`, `settings.<platform>.yaml`, then
  `settings.<env>.yaml`, with environment overlays taking precedence. Legacy
  `platform_<platform>.yaml`, `env_<env>.yaml`, and app-local `app.<target>.yaml`
  files remain fallback inputs for compatibility, but new config should use the
  dot-style `settings.*.yaml` names.
- `runtime publish` renamed to `runtime deploy`. Same behavior; the new name is consistent with
  `app deploy`, `package deploy`, and `workspace deploy`. **Breaking change**: update scripts
  and CI pipelines to use `kindling runtime deploy`.
- `workspace init` — completely new behavior. Now initializes the platform workspace by deploying
  `settings.yaml` + overlays to `{base}/config/` in storage. With `--notebook-bootstrap`, also
  generates and imports notebook bootstrap files into the platform workspace.
  **Breaking change**: the old local file generation behavior (`--output-dir`, `--force`) is
  removed. Use `--notebook-bootstrap` with `--workspace` for notebook import.
- `workspace deploy` — now deploys config only (`settings.yaml` + overlays to `{base}/config/`).
  Wheel and bootstrap script deployment have been removed; use `kindling runtime deploy` for those.
  **Breaking change**: `--dist-dir`, `--skip-wheels`, `--skip-bootstrap-script`,
  `--allow-missing-bootstrap-script`, `--create-notebooks`, and `--workspace` options removed.
- `workspace check` removed. Use `kindling env check --platform <platform>` instead.

- `app package <APP_NAME>` — positional is now the app name; kindling discovers `apps/<name>/`
  by convention (kebab→snake normalized). `--local-folder` overrides for non-standard layouts.
  **Breaking change** for callers passing a path as the positional; use `--local-folder` instead.
- `app deploy <APP_NAME>` — positional is now the app name with the same convention lookup.
  `--local-folder` overrides; `--kda-package` deploys a pre-built archive. Removed the
  "must supply --local-folder or --kda-package" requirement; passing just the app name is now
  the normal workflow. `--app-name` renamed to `--remote-name` to avoid naming conflict.
- `app run <APP_NAME>` — standalone mode now does convention lookup (`apps/<name>/`) instead of
  requiring a path. `--local-folder` overrides. Remote mode (`--platform`) no longer auto-deploys
  when a local path is detected — the app must be deployed first with `kindling app deploy`.
  Added `--local-folder` option (standalone-only; errors if used with `--platform`).
  **Breaking change** for `app run <path> --platform` workflows; split into separate
  `app deploy` + `app run` calls.
- `app cleanup <APP_NAME>` — removed `--local-folder` and `--kda-package` flags; APP_NAME is now
  required. Pass the app name directly instead of inferring it from a path.
  **Breaking change** for callers using `--local-folder` or `--kda-package`; pass the name directly.
- `package deploy <PACKAGE_NAME>` — positional is now the package name; kindling discovers
  `packages/<name>/` by convention. `--local-folder` overrides.
  **Breaking change** for callers passing a path as the positional; use `--local-folder` instead.

## [0.9.30] - 2026-05-26

### Added
- `kindling._runner` module — standalone app execution now initializes the Kindling framework before running the app entrypoint, mirroring the remote `DataAppManager` execution path; `app.py` no longer contains bootstrap code
- `DataAppConstants.LOCAL_SETTINGS_FILE` — `settings.local.yaml` is excluded from KDA packages at build time

### Changed
- App and package scaffolds no longer generate a `config/` subdirectory; config files now sit at the project root following ASP.NET-style layering: `settings.yaml` (base, deployed) and `settings.local.yaml` (local dev overlay, gitignored, never deployed)
- Generated `app.py` is now a passive entrypoint — contains only domain module import stubs and a startup log line; all framework initialization is owned by the CLI runner or platform
- `kindling app run` (standalone) invokes `python -m kindling._runner` with explicit `--config` args resolved from the app directory instead of passing `KINDLING_CONFIG_DIR`
- Default app entrypoint renamed from `main.py` to `app.py` across CLI, `DataAppConstants`, and `notebook_framework`; `LEGACY_ENTRY_POINT` constant and silent `main.py` fallback removed

### Fixed
- `settings.local.yaml` excluded from KDA packaging in both single-platform and multi-platform build paths

### Added
- `scd.close_on_missing: "true"` tag on SCD2 entities — rows absent from the source batch are logically closed (`__effective_to = now`, `__is_current = false`) via `whenNotMatchedBySourceUpdate`; safe for full-snapshot sources (TASK-20260430-004, #83)
- `scd.optimize_unchanged: "true"` tag on SCD2 entities — SHA2-256 hash comparison over tracked columns replaces per-column change detection; reduces merge cost for large dimensions with many unchanged rows (TASK-20260430-004, #84)
- CLI Quick Start section in `README.md` — covers `kindling new` → `poetry install` → `kindling run` end-to-end local workflow (TASK-20260430-003)
- Local Development section in `docs/setup_guide.md` — placed before cloud-platform sections so developers can run locally without cloud credentials (TASK-20260430-003)
- Sentinel-based missing-key debug logging to `DynaconfConfig.get()` in `spark_config.py` — surfaces misconfigured keys without raising at call-time (TASK-20260430-003)
- Entity guidance comments to scaffold entity templates (`records.medallion.py.j2`, `records.minimal.py.j2`) — inline hints steer developers toward correct field/SCD patterns (TASK-20260430-003)
- `TestKindlingPipeExecution` class to scaffold integration test template — gives generated projects a ready-to-run pipe execution test (TASK-20260430-003)
- `kindling run <pipe_id>` CLI command — executes a registered pipe locally after auto-discovering `app.py`; no cloud credentials required (TASK-20260430-001, #85)
- `kindling validate` CLI command — statically validates entity/pipe definitions without starting Spark (TASK-20260430-001, #85)
- `KindlingNotInitializedError` — raised with actionable message when entity/pipe decorators fire before `initialize()` (TASK-20260430-001, #85)
- `DataEntities.reset()` and `DataPipes.reset()` public classmethods for test isolation (TASK-20260430-001, #85)

### Changed
- Scaffold `env.local.yaml` now uses `provider_type: memory` by default — no Azure credentials needed to run locally (TASK-20260430-001, #85)
- Scaffold `conftest.py` includes `reset_kindling` fixture using public reset API (TASK-20260430-001, #85)
- Scaffold poe tasks use plain `pytest` instead of `kindling test run` wrapper (TASK-20260430-001, #85)
- `kindling env check` auto-probes `config/settings.yaml` before `settings.yaml` when `--config` is omitted (TASK-20260430-001, #85)
- `kindling new` next-steps output uses a single `cd` command (TASK-20260430-001, #85)

### Fixed
- Stale pinned version `0.6.6` removed from `docs/intro.md` — version line deleted to avoid future staleness (TASK-20260430-003)
- 29 bare `print()` calls in `data_apps.py` routed to `self.logger`; additional bare prints fixed in `spark_session.py` and `notebook_framework.py` — structured log output consistent throughout (TASK-20260430-003)
- `NullWatermarkEntityFinder` auto-bound in standalone platform — `kindling run` now executes pipes in scaffolded projects without Azure credentials (TASK-20260430-002, #87)
- Removed/routed 109 unconditional debug `print()` calls in `bootstrap.py` and `spark_config.py` — CLI output is clean by default (TASK-20260430-002, #87)
- Added `--env` option to `kindling validate` for consistency with `kindling run` (TASK-20260430-002, #87)
- `kindling new` next-steps now annotates `.env` copy step as optional for local-first dev (TASK-20260430-002, #87)
- `spark-kindling-cli` uncommented as dev dependency in scaffold `pyproject.toml.j2` — `kindling` available after `poetry install` (TASK-20260430-002, #87)

### Tests
- Added `test_di_wiring_standalone.py` — real DI construction test with no mocking; catches abstract-class binding gaps before they ship (TASK-20260430-002, #88)
