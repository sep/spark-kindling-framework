# Configuration Reference

This page enumerates the configuration keys Kindling reads and what they do.

Kindling has three main configuration surfaces:

- **Bootstrap config**: a flat `dict` passed to `kindling.initialize(...)` / `initialize_framework(...)` or injected as `config:<key>=<value>` arguments in system test jobs.
- **YAML config**: layered YAML files (see `docs/platform_workspace_config.md`) loaded into `kindling.*` keys.
- **Entity tag overrides**: per-entity tag overrides provided via the YAML `entity_tags` map, merged when entities are retrieved from `DataEntityRegistry`.

Kindling also supports SparkConf injection via `spark.kindling.*` keys; Kindling reads these and merges them into bootstrap/YAML config at startup.

## How Settings Layers Merge

The YAML layers (base, platform, workspace, environment, then the app's base,
platform and environment files) merge in that order, later layers winning:

- **Mappings deep-merge**: a layer that sets `kindling.storage.root` keeps the
  rest of `kindling.storage` from the layers below.
- **Lists and scalars replace**: `kindling.extensions: [b]` in an environment
  file replaces `[a]` from the base; it does not become `[a, b]`.
- **Appending is opt-in**, with Dynaconf's markers: put `dynaconf_merge` (or
  `dynaconf_merge_unique`, which skips items already present) in the list,
  write the value as `"@merge [b]"`, or `"@merge b,c"`. A mapping with
  `dynaconf_merge: false` replaces the one below instead of merging.

The runtime, config overlays (`dataentities:`, `entity_tags`, ...) and
`kindling bundle build` all use these rules, so a setting resolves to the same
value everywhere.

`settings.local.yaml` is the environment layer for `environment: local` and
is applied only then (it is never deployed). It does not apply to any other
environment, even when it sits beside the files being loaded.

`@format` templates, `@secret` references and `KINDLING_` environment
variables are resolved after the files are merged.

## Bootstrap Config Keys

These are read from the bootstrap config dict and/or job parameters passed to the Kindling bootstrap script.

- `app_name`: Data app name to auto-run after framework initialization.
- `artifacts_storage_path`: Artifacts root used to download config and wheels (enables hot reload and lake package loading).
- `platform`: Platform selector (`fabric`, `synapse`, `databricks`, `standalone`); used to choose the platform module.
- `platform_environment`: Alias for `platform` used by platform runner internals.
- `environment`: Environment name used for config layering (for example `development`, `prod`).
- `workspace_id`: Workspace identifier used for workspace-specific config selection.
- `use_lake_packages`: If true, load Kindling and extensions from artifacts storage (instead of local environment). Defaults to `false` when `platform` is `standalone`, `true` otherwise. This does not opt out of configuration discovery; use `discover_config_files` for that. Artifact-backed package loading also makes configuration discovery strict because both paths require storage utilities.
- `discover_config_files`: Boolean; controls whether `artifacts_storage_path` is used to discover the canonical config hierarchy. Defaults to `true` when `artifacts_storage_path` is set. An explicit `true` requires storage utilities; the implicit default degrades to explicit `config_files` only when storage utilities are unavailable and `use_lake_packages` is not requiring artifact-backed loading.
- `declaration_only`: Boolean; initialize enough framework state to resolve configuration and declarations without runtime side effects. Suppresses bootstrap dependency installation, watermark aspect registration, workspace package loading, the `system.runs` record, and `app_name` auto-run. If real platform-service construction fails during declaration-only initialization, Kindling warns and falls back to the standalone service for declaration-time operations. Used by Databricks Lakeflow declaration.
- `load_workspace_packages`: If true, load workspace packages (notebooks) after platform init.
  (`load_local_packages` still accepted as a deprecated alias.)
- `temp_path`: Temporary file path root used during wheel/extension install; `kindling.temp_path` is the YAML equivalent. On Databricks, staging of the Kindling wheel and the settings files happens before any settings file is read, so the path for that staging must come from the job parameters: `--param kindling.temp_path=/Volumes/<catalog>/<schema>/<volume>/...`, or the `CONFIG__platform_databricks__kindling__temp_path` (or `CONFIG__kindling__temp_path`) variable that `kindling app run` sends as one. With neither, that staging uses `dbfs:/tmp` (DBFS root) and the bootstrap warns, because workspaces that restrict DBFS root access fail at that step. See [Databricks staging path](#databricks-staging-path).
- `config_dir`: Directory holding the shared settings overlays (`settings.yaml`, `settings.<platform>.yaml`, `workspace_<id>.yaml`, `settings.<environment>.yaml`; the documented legacy names `platform_<p>.yaml` / `env_<e>.yaml` are honoured when the canonical file is absent). Bootstrap resolves the ordered file list itself, in the same order it uses for artifacts storage.
- `app_dir`: Directory holding the app's own overlays (`settings.yaml`, `settings.<platform>.yaml`, `settings.<environment>.yaml`), applied after the shared overlays so the app wins. Local directories layer on top of anything discovered in artifacts storage.
- `config_files`: **Deprecated.** Explicit list of local YAML config file paths (or a single path string). Still loaded, after downloaded and directory-resolved files, but bootstrap warns; name the directories with `config_dir` / `app_dir` instead and let the settings convention find the files.
- `install_bootstrap_dependencies`: Boolean; controls whether `install_bootstrap_dependencies()` runs to install `kindling.required_packages` and `kindling.extensions` at startup. Defaults to `true` for cloud platforms and `false` for `standalone`.
- `allow_standalone_fallback`: Boolean; when `true`, platform detection falls back to `standalone` if no cloud platform (Databricks, Fabric, Synapse) is detected. Default `false`.
- `job_name`: Optional job name (mostly used by system test harness).
- `spark_app_name`: Optional Spark application name.
- `spark_configs`: Dict of Spark configuration keys and values. The bootstrap sets each one on the live Spark session after initialization (`spark.conf.set`), so it suits session-level settings, not ones Spark reads only at startup. Also accepted under the YAML key `spark_configs`.

  On Fabric, reading a file the same job just wrote can stall about 55 seconds per read in Fabric's [intelligent cache](https://learn.microsoft.com/en-us/fabric/data-engineering/intelligent-cache) (the driver log shows `Pipe has no content; awaitReadable() returned false`) before a retry succeeds. A job that writes files and reads them back (for example a CSV entity a later pipe reads) can turn the cache off for its session:

  ```yaml
  spark_configs:
    spark.synapse.vegas.useCache: "false"
  ```

  The cache speeds up repeated reads of the same files, so leave it on for jobs that don't hit the stall.

Job-deployment (system-test / deployment API) keys:

- `entry_point`: Python entry point filename for the deployed app (default depends on platform deployer).
- `parameters`: Parameter list/values passed to the platform runner (platform-specific).
- `libraries`: Additional libraries for the job (platform-specific).
- `additional_files`: Extra `.py` files packaged into the job (Synapse uses this for `py_files`).
- `command_line_arguments`: Fabric Spark job definition argument string.
- `additional_lakehouse_ids`: Fabric multi-lakehouse attachment list (when needed).
- `retry_policy`: Fabric run retry policy.
- `lakehouse_id`: Fabric Lakehouse artifact id (required for Fabric job deployment).
- `environment_id`: Fabric environment artifact id (optional).
- `spark_pool_name`: Synapse Spark pool name (required for Synapse job deployment).
- `executors`: Synapse executor count (dynamic allocation bounds and job sizing).
- `executor_cores`, `executor_memory`, `driver_cores`, `driver_memory`: Resource sizing hints used by platform deployers.

## Kindling YAML Keys (`kindling.*`)

### Core

- `kindling.platform.name`: Platform name used by platform config files.
- `kindling.platform.environment`: Environment label (used by platform code and diagnostics).
- `kindling.apps.directory`: Subdirectory under artifacts used to discover data apps (default `data-apps`).
- `kindling.apps.pin_runtime_packages` (default `false`): Pin the runtime's key packages (pyspark, pandas, pyarrow, ...) at their installed versions during an app's dependency install, as extension installs do. Off by default because an app may need a newer one; either way, every package an app install adds or replaces is logged and recorded in the runtime manifest (`kindling.runtime_manifest.get_runtime_manifest()`).
- `kindling.temp_path`: Temp path root (preferred over `temp_path` when using YAML). In a settings file it affects only staging after the bootstrap has read settings, such as extension wheels; see [Databricks staging path](#databricks-staging-path).

### Bootstrap Behavior

- `kindling.bootstrap.load_lake`: Same intent as bootstrap `use_lake_packages`.
- `kindling.bootstrap.discover_config_files`: Same intent as bootstrap `discover_config_files`.
- `kindling.bootstrap.declaration_only`: Same intent as bootstrap `declaration_only`.
- `kindling.bootstrap.load_workspace_packages`: Same intent as bootstrap `load_workspace_packages`.
- `kindling.bootstrap.ignored_folders`: Folder names ignored when loading workspace packages/notebooks.
- `kindling.required_packages`: List of PyPI packages to `pip install` at startup
  (with `--ignore-installed`, so a listed version replaces the runtime's).
- `kindling.extensions`: List of Kindling extension wheels to load from artifacts storage
  (`{artifacts}/packages/`). Upload them with
  `kindling runtime deploy --extension <name>` (or `--all-extensions`). An extension's
  requirements are installed keeping the runtime's packages: pip keeps any installed
  version that satisfies them, and the runtime's key packages (azure-core,
  azure-identity, msal, azure-monitor-opentelemetry, OpenTelemetry, typing-extensions,
  numpy, pandas, pyarrow, protobuf, pyspark, py4j) stay at their installed versions
  unless the extension can't be installed otherwise. Each installed package an install
  replaces is logged as a warning.

Legacy/compat keys (still accepted by config translation, logged as deprecated):

- `kindling.bootstrap.load_local` / `kindling.BOOTSTRAP.load_local` (use
  `kindling.bootstrap.load_workspace_packages`)
- `kindling.BOOTSTRAP.load_lake`
- `kindling.REQUIRED_PACKAGES`
- `kindling.EXTENSIONS` or `kindling.extensions`
- `kindling.IGNORED_FOLDERS`

### Delta

- `kindling.delta.access_mode`: Default Delta access mode.
  - `catalog`: Use Spark table names (`saveAsTable`, `spark.read.table`, metastore/catalog lookup). This supports Unity Catalog and workspace-local Hive metastore databases.
  - `storage`: Use direct Delta storage paths (`DeltaTable.forPath`, `spark.read.format("delta").load(...)`). This is the safest default for Databricks workspaces without Unity Catalog.
- `kindling.delta.tablerefmode`: Legacy compatibility key. Prefer `kindling.delta.access_mode`.
- `kindling.features.delta.auto_clustering`: Static feature flag override to allow `cluster_columns: auto` (Databricks only; Kindling also computes a default under `kindling.runtime.features.delta.auto_clustering` during startup).

### Cosmos DB (extension `spark-kindling-ext-cosmos`)

Run-level defaults applied to every Cosmos connector read and write, below
per-entity `provider.option.*` overrides (config dictates, tags override).

- `kindling.cosmos.read.partitioning_strategy`: `Default` (default) | `Custom` | `Restrictive` | `Aggressive`. `Aggressive` maximizes Spark-side parallelism and therefore concurrent RU draw.
- `kindling.cosmos.read.max_item_count`: Page size per query/change-feed request (default `1000`, the connector default made explicit).
- `kindling.cosmos.throughput_control.enabled`: Enable the connector's Throughput Control feature (default `false`). When enabled, `group_name` and exactly one of the two targets below are required.
- `kindling.cosmos.throughput_control.target_threshold`: Fraction in `(0, 1]` of the container's provisioned/autoscale RU/s the job may consume.
- `kindling.cosmos.throughput_control.target_throughput`: Absolute RU/s budget. Alternative to `target_threshold`; setting both is an error.
- `kindling.cosmos.throughput_control.group_name`: Throughput control group name (required when enabled; the connector asserts it).
- `kindling.cosmos.throughput_control.global_control.database` / `.container`: Shared control container for cross-job coordination; both or neither. When neither is set, Kindling emits `globalControl.useDedicatedContainer=false` so the connector splits the budget across executors instead of requiring a control container.

### Runtime Feature Flags

These are primarily runtime-discovered keys under `kindling.runtime.features.*`. Static overrides may be supplied under `kindling.features.*` where appropriate.

- `kindling.runtime.features.databricks.runtime_version`: Best-effort Databricks runtime version string (for example `15.4.x-scala2.12`).
- `kindling.runtime.features.databricks.runtime_major`: Parsed Databricks runtime major version when available.
- `kindling.runtime.features.databricks.runtime_minor`: Parsed Databricks runtime minor version when available.
- `kindling.runtime.features.databricks.uc_enabled`: Best-effort detection that Databricks Unity Catalog is active.
- `kindling.runtime.features.databricks.volumes_enabled`: Best-effort detection that Databricks `/Volumes/...` paths are available.
- `kindling.runtime.features.databricks.any_file_required_for_bootstrap`: Indicates Databricks bootstrap staging will need URI/DBFS fallback rather than governed volume staging.
- `kindling.runtime.features.databricks.name_mode_catalog_qualified`: Indicates Databricks name-based defaults should assume catalog-qualified names.
- `kindling.runtime.features.delta.cluster_by`: Best-effort detection that the runtime parser supports `ALTER TABLE ... CLUSTER BY`.
- `kindling.runtime.features.delta.auto_clustering`: Best-effort detection that `CLUSTER BY AUTO` is supported.

### Storage (Delta Table Naming/Paths)

These keys are used by the config-driven `EntityNameMapper`/`EntityPathLocator` defaults.

- `kindling.storage.table_catalog`: Default catalog for `catalog` access mode tables (when the engine supports catalogs). Leave unset for Hive metastore-only Databricks workspaces.
- `kindling.storage.table_schema`: Default schema/database for `catalog` access mode tables.
- `kindling.storage.table_schema_location`: Optional schema/database LOCATION for engines that require it for managed table creation (notably Synapse). When set, Kindling may `CREATE SCHEMA IF NOT EXISTS ... LOCATION ...` as a best-effort convenience before name-based table writes.
- `kindling.storage.table_name_prefix`: Optional prefix added to the generated leaf table name.
- `kindling.storage.table_root`: Default path root for `storage` access mode entities (default `Tables`).
- `kindling.storage.checkpoint_root`: Default checkpoint root used by system test apps (common default `Files/checkpoints`).
- `kindling.databricks.volume_staging_root`: Optional Databricks-specific governed staging root for bootstrap wheel/config temp files. When omitted, Databricks bootstrap will try to derive a volume-backed staging root from `kindling.storage.checkpoint_root` or `kindling.storage.table_root` before falling back to DBFS.

Per-entity tags (highest precedence, override all of the above):

- `provider.table_catalog` / `provider.table_schema`: Explicit catalog/schema override for a single entity.
- `provider.table_name`: Full table-name override, bypassing catalog/schema resolution entirely.

These tags can be set directly on an entity's `tags=`, or assigned to a whole family of entities by tag value via `dataentities-bytag:` (see "Tag-Based Config Overrides" below) — e.g. tagging every `tier: bronze` entity with `provider.table_catalog: dev_bronze` without needing an entityid naming convention.

### Tag-Based Config Overrides

`dataentities-bytag:` / `datapipes-bytag:` are general-purpose counterparts to the `dataentities:` / `datapipes:` config sections (`ConfigPatternMatcher`, documented in `packages/kindling/config_patterns.py`): instead of matching by an id glob pattern, they match by one of the item's own already-declared tag values, and can set **any** overridable field — not just storage/catalog config.

```yaml
dataentities-bytag:
  tier:
    bronze:
      tags:
        provider.table_catalog: dev_bronze
    "gold*":
      tags:
        provider.table_catalog: dev_gold
        schema.drift: fail
```

Every entity tagged `tier: bronze` picks up `provider.table_catalog: dev_bronze` (merged into its existing tags, same deep-merge semantics as `dataentities:`); every entity whose `tier` tag matches the glob `gold*` (`gold-us`, `gold-eu`, ...) additionally gets a stricter drift policy. Tag values support the same `*`/`?`/`**` glob syntax and exact-beats-wildcard specificity tiering as `dataentities:` id patterns (`TagRuleMatcher` compiles each tag key's value map as its own `ConfigPatternMatcher`). Tag rules apply before `dataentities:`/`datapipes:` glob-pattern overrides, so a specific id-pattern entry can still override a broader tag-based default for one item. `datapipes-bytag:` works identically for `PipeMetadata` fields. Reach for the `-bytag` sections when placement/config follows a semantic tag; reach for `dataentities:`/`datapipes:` when it follows an id naming convention.

A tag value inside `dataentities:`/`dataentities-bytag:`/`datapipes:`/`datapipes-bytag:` may itself be a `@secret:<key>` / `@secret:<scope>:<key>` reference (e.g. a provider connection string). Bootstrap overlays these sections once before platform services exist (secrets still literal at that point), resolves `@secret:` references once platform services are up, then re-overlays so the resolved value — not the literal — lands in the registered entity/pipe metadata. A secret that still can't be resolved after platform init fails bootstrap loudly rather than handing a literal reference to a provider.

### Databricks Staging Path

The Databricks bootstrap stages files in two phases:

1. **Before settings are read.** The bootstrap script stages the Kindling wheel, and the bootstrap stages the settings files it downloads from artifacts storage. These steps see only the bootstrap (job) parameters.
2. **After settings are read.** Later staging, such as extension wheels, uses the resolved `kindling.temp_path`.

So `kindling.temp_path` for bootstrap staging must be a job parameter: `--param kindling.temp_path=/Volumes/<catalog>/<schema>/<volume>/...` on `kindling app run`, `--config kindling.temp_path=...` on `kindling runner register`, or a `CONFIG__platform_databricks__kindling__temp_path` / `CONFIG__kindling__temp_path` variable, which `kindling app run` sends as a job parameter. A `kindling.temp_path` in a settings file affects only post-bootstrap staging.

The staging path resolves in this order: the job parameter (a `--param` wins over a `CONFIG__` variable), then a derived volume root (`kindling.databricks.volume_staging_root`, or the volume parent of `kindling.storage.checkpoint_root` / `kindling.storage.table_root`, used once Volumes are known to be enabled), then `dbfs:/tmp` (DBFS root). The wheel staging in the bootstrap script uses only an explicit `/Volumes/...` or `dbfs:/...` parameter.

The bootstrap warns when this matters:

- When phase 1 has no staging path and falls back to `dbfs:/tmp`, the bootstrap script prints `⚠️  WARNING: No kindling.temp_path in the job parameters; staging the Kindling wheel under dbfs:/tmp (DBFS root)...`, and `kindling.bootstrap` logs the same warning for configuration files. Workspaces that restrict DBFS root access fail at that step; pass the path as a job parameter.
- When phase 1 used the fallback and a settings file names `kindling.temp_path`, `kindling.bootstrap` warns that the settings value applies only to later staging and that the framework wheel and configuration files were staged under `dbfs:/tmp`.

Runs that pass the path as a parameter get neither warning. Fabric, Synapse and standalone stage to local temp directories and are unaffected.

### Databricks Without Unity Catalog

Azure Government Databricks regions should be treated as non-UC environments unless the target workspace proves otherwise. The recommended baseline is direct cloud storage:

```yaml
kindling:
  features:
    databricks:
      uc_enabled: false
  delta:
    access_mode: storage
  storage:
    table_root: abfss://artifacts@<account>.dfs.core.usgovcloudapi.net/kindling/tables
    checkpoint_root: abfss://artifacts@<account>.dfs.core.usgovcloudapi.net/kindling/checkpoints
```

If the workspace has a usable Hive metastore/database and you want table-name semantics, use `catalog` mode without a catalog:

```yaml
kindling:
  features:
    databricks:
      uc_enabled: false
  delta:
    access_mode: catalog
  storage:
    table_schema: kindling
    table_schema_location: abfss://artifacts@<account>.dfs.core.usgovcloudapi.net/kindling/hive/kindling
    table_root: abfss://artifacts@<account>.dfs.core.usgovcloudapi.net/kindling/tables
    checkpoint_root: abfss://artifacts@<account>.dfs.core.usgovcloudapi.net/kindling/checkpoints
```

DBFS mounts can still be used for legacy workspaces, but prefer direct `abfss://...` paths for new Gov deployments because DBFS root and mounts are deprecated by Databricks.

Backward-compatible fallbacks that are still read if the generic keys are not set:

- `kindling.databricks.catalog`, `kindling.databricks.schema`, `kindling.databricks.table_root`
- `kindling.synapse.schema`, `kindling.synapse.table_root`
- `kindling.fabric.catalog`, `kindling.fabric.schema`, `kindling.fabric.table_root`

### Telemetry

YAML keys:

- `kindling.telemetry.logging.level`: Logging level (INFO/WARN/DEBUG).
- `kindling.telemetry.logging.print`: If true, print logs to stdout.
- `kindling.telemetry.tracing.print`: If true, print trace spans to stdout.
- `kindling.telemetry.tracing.enabled` (default `true`): Master switch for
  the framework's span instrumentation — provider-op tracing, structural
  seam spans, and the bootstrap span tree. Read once at initialization
  (registration-gated); a config hot-reload does not re-gate a running
  process. Set `false` to opt out of instrumentation added in 0.13.
- `kindling.telemetry.tracing.level` (`minimal` | `standard` | `verbose`,
  default `standard`): Span volume tier. `minimal` keeps bootstrap, pipe
  run/read/persist, migration, app, deploy, and CLI spans. `standard` adds
  entity-provider operation spans, watermark spans, config reload,
  streaming lifecycle, and orchestrator plan/generation spans. `verbose`
  adds per-file ingestion spans.
- `kindling.telemetry.azure_monitor.enable_logging` /
  `kindling.telemetry.azure_monitor.enable_tracing`: Enable the Azure
  Monitor OpenTelemetry providers (requires the `kindling-ext-otel-azure`
  extension).
- `kindling.telemetry.azure_monitor.connection_string`: Application
  Insights connection string used by the Azure Monitor providers. Without
  it the extension's providers no-op.

Flat keys (supported for bootstrap/back-compat):

- `log_level`: Logging level.
- `print_logging`: Print logs to stdout.
- `print_trace` / `print_tracing`: Print traces to stdout.

Legacy/compat keys (translated into flat keys):

- `kindling.TELEMETRY.logging.level`
- `kindling.TELEMETRY.logging.print`
- `kindling.TELEMETRY.tracing.print`

Design-time CLI tracing (no ConfigService exists before an app loads) is
env-gated instead: `KINDLING_TRACE=1` enables `kindling.cli` spans and
`KINDLING_KINDLING__TELEMETRY__TRACING__PRINT=true` prints them.

### Run records

- `kindling.runs.enabled` (default `false`): Record each initialization in
  the `system.runs` Delta table (stored like `system.watermarks`). Bootstrap
  inserts the row when initialization completes (`status` `running`) and
  updates it when an auto-run app ends (`succeeded` or `failed`, with
  `ended_at`, `error` and the executor run ids). A killed run keeps
  `running`. Columns: `run_id`, `started_at`, `ended_at`, `status`, `error`,
  app name and version, platform and runtime version, Spark, Python and
  Kindling versions, `runtime_match`, both fingerprints, `execution_ids` and
  the full runtime manifest as JSON (`manifest`). Rows join to provenance
  stamps on `run_id`. A failed write is logged as a warning and never stops
  the run.

### Provenance

Row-level provenance stamping (see "Provenance Stamping" in
`docs/guide/data_entities.md`). Not telemetry: tracing settings do not affect
it. Each key is a default for the matching `provenance.*` entity tag, applied
to Delta and memory entities (not read-only, SQL, SCD2 companion or
`system.*` ones) that do not set the tag themselves.

- `kindling.provenance.enabled` (default `false`): Stamp output entities.
- `kindling.provenance.column` (default `__provenance`): The column name.
- `kindling.provenance.pipe_tags` (list or comma-separated string, default
  none): Allow-list of pipe tag names (literal names and fnmatch globs) copied
  into the stamp's `tags` map. `*` is rejected.

### Secrets

- `kindling.secrets.key_vault_url`: Azure Key Vault URL used by Fabric/Synapse secret resolution.
- `kindling.secrets.linked_service`: Fabric/Synapse linked service name (alternative to `key_vault_url`).
- `kindling.secrets.secret_scope`: Databricks secret scope name used with `dbutils.secrets`.

### Standalone Platform

These keys are only meaningful when `platform` is `standalone` (local/OSS Spark deployments).

- `kindling.standalone.abfss_az_cli_auth`: Boolean (default `true`). When `true` and `az` is present on PATH, configures the Spark session to acquire Azure Storage tokens via `az account get-access-token` so that `abfss://` paths work without a service principal or storage key. Set to `false` to opt out of this injection (for example when using a different credential mechanism or when `az` is on PATH but you do not want automatic auth configuration).

### Declaration derivations in config (`clone_of`, `add_columns`, `add_inputs`)

An exact-id entry under `dataentities:` or `datapipes:` may declare a
derivation alongside its ordinary overrides (see
`docs/proposals/declaration_derivations.md`):

```yaml
dataentities:
  silver.orders_eu:
    clone_of: silver.orders                 # new entity from a template
    add_columns:
      - { name: region, type: string }      # atomic type, decimal(p,s) or array<type>
    tags: { region: eu }                    # ordinary override, applies to the clone
datapipes:
  silver.build_orders_eu:
    clone_of: silver.build_orders
    output_entity_id: silver.orders_eu
    add_inputs: [ref.regions]
```

`clone_of` requires an exact id (no glob patterns) and an id that is not also
registered in code. `add_columns` accumulates by column name; the same name
with a different type is an error. `add_inputs` appends unique inputs; without
a code `transform`, the original execute still receives only its declared
inputs. Config-sourced derivations are re-applied wholesale on every overlay
pass, after code-declared ones, so they are idempotent and environment
overlays keep the final word.

## Entity Tag Overrides (`entity_tags`)

YAML can specify a top-level `entity_tags` mapping where the key is an `entityid` and the value is a dict of tags to merge over the entity’s base tags at lookup time.

Example:

```yaml
entity_tags:
  stream.my_entity:
    provider.access_mode: catalog
    provider.table_name: main.analytics.my_entity
```

## Provider Configuration via Entity Tags (`EntityMetadata.tags`)

Provider configuration is driven by entity tags. Tags with the `provider.` prefix are treated as provider config.
Only those tags make up a provider's configuration mapping: the prefix is
stripped, and `true`/`false` and integer strings are type-converted. Everything
else on the entity (`provider_type`, `layer`, `comment`, `sdp.*`, application
tags) is generic metadata that stays out of that mapping and therefore out of
any connector options a provider builds from it. Providers still receive the
full `EntityMetadata`, and `provider_type` still selects the provider. A Unity
Catalog `comment` tag therefore cannot collide with a connector option of the
same name (Spark's CSV `comment`, for instance); to set a connector option,
declare it as `provider.<option>`.

Common tags:

- `provider_type`: Provider selector (for example `delta`, `csv`, `eventhub`, `memory`).

### Delta Provider (`provider_type: delta`)

- `provider.access_mode`: `catalog` | `storage` (per-entity override).
- `provider.table_name`: Fully qualified table name override.
- `provider.path`: Storage path override (`storage` access mode).

### CSV Provider (`provider_type: csv`)

- `provider.path`: CSV file path.
- `provider.header`: boolean (default true).
- `provider.inferSchema`: boolean (default true).
- `provider.delimiter`: string (default `,`).
- `provider.encoding`: string (default `UTF-8`).
- `provider.quote`: string (default `"`).
- `provider.escape`: string (default `\\`).
- `provider.multiLine`: boolean (default false).
- `provider.compression`: write codec — one of `none`, `gzip`, `bzip2`, `lz4`, `snappy`,
  `deflate` (default `none`, write only).

CSV supports both `write_to_entity` (overwrite) and `append_to_entity` (append) via Spark's
CSV writer. Like any Spark file write, output is a directory of part-files at `provider.path`,
not a single `.csv` file — merge them downstream if a single file is required.

### EventHub Provider (`provider_type: eventhub`)

- `provider.eventhub.connectionString`: Event Hubs SAS connection string,
  namespace-level or scoped to one Event Hub. Both transports use it as
  supplied; Kindling does not append `EntityPath`.
- `provider.eventhub.name`: Event Hub name (the Kafka topic). Optional when
  the connection string carries `EntityPath`; must match it when both are
  set.
- `provider.eventhub.consumerGroup`: Consumer group (default `$Default`).
  The `eventhubs` transport reads through it. The Kafka transport does not
  map `$Default`: Spark generates a unique Kafka group per query and the
  checkpoint records progress. Any other value becomes `kafka.group.id`;
  queries that share a group ID interfere, so give each query its own (or
  use `provider.kafka.groupIdPrefix`).
- `provider.transport`: `auto` (default), `kafka`, or `eventhubs`. `auto`
  resolves to Kafka on every platform: the Event Hub's Kafka endpoint on
  port 9093, which needs a Standard-tier or higher namespace. `eventhubs`
  selects the legacy Azure Event Hubs Spark connector, which is deprecated:
  Synapse and Fabric deprecate it, Databricks runtimes do not include it,
  each use logs a warning, and Lakeflow declarations reject it. Moving an
  existing streaming query between transports needs a new checkpoint
  location, because a checkpoint holds one source's offsets.
- `provider.startingPosition`: `earliest` | `latest` or JSON offset specification (default `latest`).
  The Kafka transport supports only `earliest` and `latest`; JSON Event
  Hubs offset specifications are legacy-connector-only (use
  `provider.kafka.startingOffsets` for Kafka partition offsets). A Kafka
  batch read (`read_entity`) cannot start at `latest`, the default: set
  `earliest` or explicit offsets for batch reads, and stream to read from
  the latest offset. A batch read returns the whole retained backlog on
  every run, and a pipe with `use_watermark` cannot read an Event Hub
  entity; to read only new events, run a streaming pipe with the
  `availableNow` trigger (see the Data Entities guide).
- `provider.maxEventsPerTrigger`: Max events per micro-batch (streaming only).
- `provider.receiverTimeout`: Receiver timeout (ms; `eventhubs` transport only).
- `provider.operationTimeout`: Operation timeout (ms).
- `provider.kafka.<option>`: Any Kafka transport connector option, passed
  through verbatim with the `kafka.` prefix stripped (e.g.
  `provider.kafka.includeHeaders: true` includes Kafka record headers as a
  `headers` column; Kafka transport only).
- `provider.kafka.failOnDataLoss`: Kafka transport; default `true`, so a
  read fails instead of skipping offsets that are no longer available (for
  example, past the Event Hub's retention). Set `false` to accept the gap.
- `provider.kafka.loginModule`: Kafka transport; the SASL PLAIN login module
  class. Defaults to the Databricks-shaded
  `kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule` on
  Databricks and `org.apache.kafka.common.security.plain.PlainLoginModule`
  elsewhere. Consumed by the provider, not forwarded to the connector.
- `provider.preprocess`: Opt-in payload mode, applied identically to batch
  and streaming reads after transport-specific reading and normalization —
  a pipe consuming this entity never needs to know whether Kafka or the
  native Event Hubs connector produced the data. Unset by default, which is
  a strict no-op: entities that don't set this tag get exactly today's raw,
  transport-shaped output (binary `body`, Kafka header arrays where
  requested). Two built-in modes, chosen by payload codec:
  - `kafka`: for text payloads (JSON, delimited text) — decodes the binary
    `body` to UTF-8 text and flattens Kafka's `headers` array into a
    `map<string,string>` (the same shape as the provider's `properties`/
    `systemProperties` columns). Do not use this for binary-schema payloads
    (Avro, Protobuf) — decoding non-text bytes as UTF-8 is lossy.
  - `avro`: for [Avro single-object-encoded](https://avro.apache.org/docs/current/spec.html#single_object_encoding)
    payloads (the Avro spec's standard, registry-free way to prefix a
    binary payload with a schema fingerprint — 2-byte marker + 16-byte
    fingerprint + Avro-encoded body). Extracts the fingerprint into a new
    `avro_schema_fingerprint` column (hex string) and strips it from `body`,
    which stays binary — this framework has no schema-registry client, so
    deserializing with the resolved schema is the consuming pipe's job.
    Also flattens Kafka headers, same as `kafka`. Rows that don't start
    with the marker are left untouched rather than corrupted.

  Leave this unset for an entity meant to capture the untouched Event Hub
  wire format (e.g. a bronze landing table relying on byte-for-byte replay
  from that table, since Event Hub's own retention is typically short) —
  opting in trades that raw fidelity for a consumer-ready shape. It is
  well suited to entities that are themselves the canonical, schema-bearing
  representation of the stream (no separate raw capture depends on them),
  or to structural-only normalization (decoding, reshaping containers)
  where no information is actually discarded.

  This tag covers **generic transport normalization only** — decoding the
  wire format into consistent types. Application semantics (which header
  identifies a device, how to interpret or fall back on enqueue time,
  which columns to persist) stay the consuming pipe's responsibility; the
  provider does not and should not know about them.
- `provider.amqp_headers`: Opt-in boolean (default `false`), only relevant
  alongside `provider.preprocess`. Event Hubs' Kafka protocol head surfaces
  its own AMQP message annotations (e.g. enqueue time, sequence number) as
  `x-opt-`-prefixed Kafka headers whose *values* are still
  [AMQP 1.0 primitive-encoded](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-types-v1.0-os.html#type-primitive),
  not plain UTF-8 — `true` decodes those `x-opt-` headers per the AMQP
  primitive type system instead of blind UTF-8, which would otherwise
  corrupt them into garbage. `x-opt-` headers are always assumed genuinely
  AMQP-encoded and decoded best-effort. Every other header key is also
  checked against the AMQP primitive decoder, but only accepted when the
  encoding is *structurally exact* (the declared length exactly accounts
  for every remaining byte, with nothing left over) — otherwise it falls
  back to a plain UTF-8 decode. This covers producers that AMQP-encode
  their own custom headers too, not just Event Hubs' system properties
  (observed with Azure IoT Hub's Kafka-compatible endpoint), while still
  protecting genuinely-plain headers: a plain value's first byte can
  coincidentally match a real AMQP type-constructor byte, but for that
  false match to also survive the exact-length check, the value's total
  byte count would have to exactly equal that type's required width — a
  coincidence that becomes vanishingly unlikely past a couple of bytes.
  Output stays `map<string,string>` either way (numeric/timestamp values
  become their string representation); interpreting what a given header
  *name* means is still the consuming pipe's job.

For Databricks Lakeflow declarations, an Event Hub entity can be the single
driving input of a normal Kindling pipe. The SDP planner asks the provider for
a `StreamingSourceSpec`, validates the source configuration without emitting
secret-bearing values, and the Databricks adapter lowers the output to one
Lakeflow streaming table plus one append flow. Later pipe inputs remain
static reads. Lakeflow owns checkpoints, query startup, retries, and
persistence; application code and Kindling providers do not set
`checkpointLocation`, call `writeStream`, or start the query.

### Cosmos DB Provider (`provider_type: cosmos`, extension)

Connection and auth tags (`provider.account_endpoint`, `provider.database`,
`provider.container`, `provider.auth` with the matching credential tags) are
documented in the extension README. Read/write tags:

- `provider.query`: Cosmos SQL for batch reads (default: whole container).
- `provider.infer_schema`: boolean (default true).
- `provider.write_strategy`: `ItemOverwrite` (default, upsert by id) | `ItemAppend` | `ItemDelete`. Every write path maps the entity's `write.mode` tag onto this: `insert` → `ItemAppend`, `merge` → `ItemOverwrite`; an explicit strategy or `provider.option.spark.cosmos.write.strategy` must agree.
- `provider.changefeed.mode`: `latest_version` (default) | `full_fidelity` (all versions and deletes; container must be provisioned for it). Streaming reads only.
- `provider.changefeed.start_from`: `Beginning` (default) | `Now` | UTC instant with a `Z` suffix (e.g. `2026-01-31T00:00:00Z`, the connector's `ISO_INSTANT` form).
- `provider.changefeed.items_per_trigger`: Approximate items per micro-batch.
- `provider.assume_exists`: boolean (default true) returned by `check_entity_exists`.
- `provider.option.<connector option>`: Verbatim passthrough; wins over `kindling.cosmos.*` and change-feed defaults.

The provider is a declarable streaming source: a Cosmos *driving* input lowers
to an external streaming source in Lakeflow declarations, using the
`cosmos.oltp.changeFeed` data source. A non-driving Cosmos input (a container
lookup) is not declarable in an SDP pipe: the declaration engine reads only
Delta externals in batch, as for every non-Delta provider. Use the runner for
such pipes, or stage the lookup into a Delta table first.

### Memory Provider (`provider_type: memory`)

Batch:

- `provider.table_name`: In-memory table name.
- `provider.seed.rows`: Optional list of inline row mappings used to seed a memory entity on first read. Requires a schema on the entity. Existing table/store data takes precedence; seed rows are not written if data already exists. Use for small starter data in local standalone runs; prefer `tests/entities/<entity>.csv` for larger samples and test fixtures.

Streaming reads:

- `provider.stream_type`: `rate` | `memory` (default `rate`).
- `provider.rowsPerSecond`: Rate source rows per second (default 10).
- `provider.numPartitions`: Rate source partitions (default 1).

Streaming writes:

- `provider.output_mode`: `append` | `complete` | `update` (default `append`).
- `provider.query_name`: Streaming query name (default entity name).

## SDP and Databricks Lakeflow

- `kindling.sdp.dataset_naming`: `normalized` (default) or `leaf`.
  Controls single-part pipeline output names and internal references for
  both `engine="sdp"` and `engine="databricks_sdp"`. `normalized` turns
  `silver.device_telemetry` into `silver_device_telemetry`; `leaf` emits
  `device_telemetry`. Both normalize hyphens to underscores. Configuration
  values ignore surrounding whitespace and case; null uses the default.
  External `EntityNameMapper` resolution remains independent. See the
  [SDP extension documentation](../../packages/extensions/kindling_ext_sdp/README.md#output-dataset-naming)
  for consumer alignment, resource scoping, and generated-name reservations.
- `kindling.lakeflow.temporal_mode`: `streaming` (default) or `batch`.
  Selects how `engine="databricks_sdp"` lowers a temporal chain's event
  strata `<events>__g0..gK`. `streaming` emits streaming tables fed by append
  flows, reading each source with `spark.readStream.table`. `batch` emits one
  materialized view per stratum, reading with `spark.table`, so a base-event
  transform may use ordered analytic windows (`row_number`, `lag`, unbounded
  forward fill) that Structured Streaming rejects. Values ignore surrounding
  whitespace and case; anything else fails the declaration before any
  Lakeflow object is created. The setting is inert when no temporal
  chain-events pipe is selected, and never changes episodes, determinations,
  higher-order boundaries, the public events union, or the runner engine's
  watermark/incremental behavior. Batch strata carry batch-query semantics:
  a refresh can revise or remove previously produced events, so retain the
  source history the computation needs. Changing the value changes dataset
  types, so select it for newly provisioned pipeline outputs. See the
  [Databricks extension documentation](../../packages/extensions/kindling_ext_databricks/README.md#temporal-chain-execution-mode).
- `kindling.lakeflow.temporal_strata_materialization`: `table` (default) or
  `view`. Chooses whether the numbered event strata `<events>__g0..gK` are
  persisted. `table` keeps one materialized view per generation. `view`
  declares them as pipeline-scoped temporary views instead, so no `__g*`
  tables are created and nothing intermediate is written. Requires
  `kindling.lakeflow.temporal_mode: batch` — a streaming stratum is an
  append-flow target, which a temporary view cannot be, so the combination
  fails the declaration rather than silently downgrading to batch reads.
  Values ignore surrounding whitespace and case. Only the numbered strata are
  affected: the determinations view, higher-order boundaries, the episodes
  Auto CDC target, and the public events union are declared identically
  either way, so query results are unchanged.

  **Cost:** each generation reads every lower one, so a temporary view is
  re-expanded once per reference and the plan behind `events` grows
  exponentially in `kindling.temporal.max_generations` — roughly `2^K` scans
  of the base stratum at ceiling `K`. Sound at a small ceiling (1–3);
  a foot-gun at the default of 10. You also lose per-generation
  observability: no `__g*` table to query when debugging which generation
  produced an event, and no per-stratum metrics in the event log. Prefer
  `table` unless storage or write amplification is the binding constraint.
- `kindling.lakeflow.settings_json`: Databricks Lakeflow pipeline
  `configuration:` key carrying the app's merged settings tree as a JSON
  object (the shape of a settings YAML file). The selector injects the
  top-level sections literally, so `dataentities:`, `dataentities-bytag:`,
  `datapipes:`, and `datapipes-bytag:` keep literal dotted IDs; flat bridged
  pipeline keys are bootstrap overrides and win over it. `kindling bundle
  build` writes it from the project's settings by convention.
- `spark.kindling.bootstrap.config_files`: **Not read by Lakeflow pipelines**
  (removed from that surface with `spark-kindling-ext-databricks` 0.2.0): the
  selector warns and drops it. Elsewhere it maps to the deprecated bootstrap
  `config_files`; prefer `spark.kindling.bootstrap.config_dir` /
  `spark.kindling.bootstrap.app_dir`.
- `spark.kindling.bootstrap.artifacts_storage_path`,
  `spark.kindling.bootstrap.environment`, and
  `spark.kindling.bootstrap.workspace_id`: Preferred Lakeflow inputs when
  config is published through Kindling's artifacts hierarchy. They use the
  same discovery order documented in
  [platform and workspace configuration](../contributing/platform_workspace_config.md):
  base, platform, workspace, environment, app overlays, SparkConf, then
  bootstrap overrides. A `kindling.platform.environment` in explicitly
  supplied settings files is honored during early platform selection.
- `kindling.lakeflow.config_files`: **Removed in 0.12.47**; ignored with a
  warning since `spark-kindling-ext-databricks` 0.2.0, like
  `spark.kindling.bootstrap.config_files`. Lakeflow settings arrive inline
  through `kindling.lakeflow.settings_json`.
## Testing-Only Settings

These are not framework defaults; they are typically injected by system tests or test apps.

- `test_id`: Unique suffix used by system tests to correlate logs and avoid collisions.
- `kindling.eventhub_test.connection_string`: System test EventHub connection string.
- `kindling.eventhub_test.eventhub_name`: System test EventHub name.
- `kindling.eventhub_test.marker`: Marker string the test searches for in events.
