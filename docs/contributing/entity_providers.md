# Entity Providers

Entity Providers are a core component of the Kindling Framework, responsible for abstracting the storage and access mechanisms for data entities. They provide a consistent interface for performing CRUD operations, regardless of the underlying storage technology.

## Core Concepts

### Interface Composition

The framework uses **interface composition** rather than a single monolithic abstract base class. Providers declare only the capabilities they support by implementing one or more of the following interfaces defined in `entity_provider.py`:

| Interface | Required? | Capability |
|---|---|---|
| `BaseEntityProvider` | Yes (all providers) | Batch read + existence check |
| `WritableEntityProvider` | Optional | Batch write and append |
| `StreamableEntityProvider` | Optional | Streaming read |
| `StreamWritableEntityProvider` | Optional | Streaming write (append) |
| `StreamMergeableEntityProvider` | Optional | Streaming merge (per micro-batch upsert) |
| `DestinationEnsuringProvider` | Optional | Pre-create the write destination |
| `DeclarableStreamingSource` | Optional | Secret-safe declaration metadata for provider-owned streaming sources |

This means a read-only CSV provider only implements `BaseEntityProvider`, while a full-featured Delta provider implements all of them.

Built-in providers: `delta` (all five + merge), `parquet` (all five, no
merge — plain-parquet interchange at solution boundaries; see
`entity_provider_parquet.py` for the no-transaction-log caveats), `csv`,
`memory`, `eventhub`, `view` (SQL entities: read-only, evaluates the
declared SQL), `current_view`, and `adx-api`
(Azure Data Explorer via the azure-kusto Python SDKs, `[adx]` extra —
runs where the JVM Kusto connector cannot). Extensions add `adx`
(Kusto Spark connector) and `cosmos` (Cosmos DB Spark connector: batch
read/write, `merge_to_entity` upsert, streaming write, and change-feed
streaming read with a `DeclarableStreamingSource` spec — see
`packages/extensions/kindling_ext_cosmos/README.md`).

Capability helpers are provided for runtime checks:

```python
from kindling.entity_provider import (
    can_ensure_destination,
    is_declarable_streaming_source,
    is_stream_mergeable,
    is_stream_writable,
    is_streamable,
    is_writable,
)

if is_writable(provider):
    provider.write_to_entity(df, entity)
```

### Provider Abstraction

Each interface is an ABC. Consumers accept `BaseEntityProvider` and narrow to optional interfaces only when needed. The dependency injection system resolves the concrete implementation at runtime.

### Delta Lake Integration

The primary implementation, `DeltaEntityProvider`, implements all five interfaces, providing seamless integration with Delta Lake features:

- ACID transactions
- Schema evolution
- Time travel
- Merge operations (SCD1 and SCD2)
- Partitioning and liquid clustering
- Change Data Feed

## Key Components

### BaseEntityProvider

The required base interface all providers must implement.

```python
class BaseEntityProvider(ABC):
    @abstractmethod
    def read_entity(self, entity_metadata: EntityMetadata) -> DataFrame:
        """Read entity as a batch DataFrame."""

    @abstractmethod
    def check_entity_exists(self, entity_metadata: EntityMetadata) -> bool:
        """Check if the entity exists."""
```

`BaseEntityProvider` also provides concrete helper methods available to all subclasses:

- `_get_provider_config(entity_metadata)` — extracts and type-converts entity tags, stripping the `provider.` prefix from provider-specific keys
- `_convert_tag_type(value)` — converts string tag values to bool or int where appropriate

### WritableEntityProvider

Optional interface for providers that support batch writes.

```python
class WritableEntityProvider(ABC):
    @abstractmethod
    def write_to_entity(self, df: DataFrame, entity_metadata: EntityMetadata) -> None:
        """Write DataFrame to entity (overwrites existing data)."""

    @abstractmethod
    def append_to_entity(self, df: DataFrame, entity_metadata: EntityMetadata) -> None:
        """Append DataFrame to entity (preserves existing data)."""
```

### StreamableEntityProvider

Optional interface for providers that support streaming reads.

```python
class StreamableEntityProvider(ABC):
    @abstractmethod
    def read_entity_as_stream(
        self,
        entity_metadata: EntityMetadata,
        format: Optional[str] = None,
        options: Optional[dict] = None,
    ) -> DataFrame:
        """Read entity as a streaming DataFrame."""
```

### StreamWritableEntityProvider

Optional interface for providers that support streaming writes.

```python
class StreamWritableEntityProvider(ABC):
    @abstractmethod
    def append_as_stream(
        self,
        df: DataFrame,
        entity_metadata: EntityMetadata,
        checkpoint_location: str,
        format: Optional[str] = None,
        options: Optional[dict] = None,
    ) -> StreamingQuery:
        """Append streaming DataFrame to entity."""
```

### StreamMergeableEntityProvider

Optional interface for providers that can merge a streaming DataFrame into an entity. Unlike `append_as_stream` — which returns an unstarted writer for the caller to finish — a stream merge runs per micro-batch (e.g. Spark `foreachBatch` driving the provider's batch merge), so the provider starts the query itself and returns the running `StreamingQuery`.

```python
class StreamMergeableEntityProvider(ABC):
    @abstractmethod
    def merge_as_stream(
        self,
        df: DataFrame,
        entity_metadata: EntityMetadata,
        checkpoint_location: str,
        options: Optional[dict] = None,
    ) -> StreamingQuery:
        """Merge streaming DataFrame into entity, one micro-batch at a time."""
```

### DeclarableStreamingSource

Optional declaration-only capability for providers whose streaming source can
be owned by a declarative engine such as Databricks Lakeflow. Implementations
must also implement `StreamableEntityProvider`; `read_entity_as_stream()`
remains the only runtime operation that constructs a streaming DataFrame.

```python
class DeclarableStreamingSource(ABC):
    @abstractmethod
    def streaming_source_spec(
        self,
        entity_metadata: EntityMetadata,
    ) -> StreamingSourceSpec:
        """Return secret-safe declaration metadata and validation issues."""
```

`streaming_source_spec()` is called while building an inert declaration plan.
It must not create a DataFrame, start a read, touch the JVM, contact the
source system, or resolve secrets. It returns structural metadata only:

```python
@dataclass(frozen=True)
class StreamingSourceSpec:
    provider_type: str
    source_format: str
    source_identity: str
    supported_option_names: Tuple[str, ...] = ()
    applied_option_names: Tuple[str, ...] = ()
    preprocessing: Optional[PreprocessingSpec] = None
    validation_issues: Tuple[SourceValidationIssue, ...] = ()
```

Specs and validation issues must be safe to render in plans, logs, and
exceptions. Include option/tag names and constraints, but never connection
strings, SAS keys, passwords, JAAS values, resolved `@secret` values, or other
secret-bearing option values. At evaluation time the declarative engine
resolves the provider again and calls `read_entity_as_stream()` with the
`DECLARATIVE_SOURCE_OPTION` option so the provider can preserve any schema
needed by declarative lowering without changing batch reads.

### DestinationEnsuringProvider

Optional interface for providers that can pre-create a write destination.

```python
class DestinationEnsuringProvider(ABC):
    @abstractmethod
    def ensure_destination(self, entity_metadata: EntityMetadata) -> None:
        """Ensure the destination exists (provider-specific semantics)."""
```

### DeltaEntityProvider

The default implementation for Delta Lake storage. It implements all of the provider interfaces.

```python
@GlobalInjector.singleton_autobind()
class DeltaEntityProvider(
    EntityProvider,
    BaseEntityProvider,
    DestinationEnsuringProvider,
    StreamableEntityProvider,
    WritableEntityProvider,
    StreamWritableEntityProvider,
    StreamMergeableEntityProvider,
    SignalEmitter,
):
    @inject
    def __init__(
        self,
        config: ConfigService,
        entity_name_mapper: EntityNameMapper,
        path_locator: EntityPathLocator,
        tp: PythonLoggerProvider,
        signal_provider: SignalProvider = None,
    ):
        ...
```

**Injected dependencies:**

| Parameter | Type | Purpose |
|---|---|---|
| `config` | `ConfigService` | Runtime config (access mode, feature flags) |
| `entity_name_mapper` | `EntityNameMapper` | Resolve catalog table names from entity metadata |
| `path_locator` | `EntityPathLocator` | Resolve physical storage paths from entity metadata |
| `tp` | `PythonLoggerProvider` | Logger factory |
| `signal_provider` | `SignalProvider` | Optional observability signal bus |

**Tag-based overrides** (set via entity tags with the `provider.` prefix) take precedence over the injected services:

- `provider.path` — override the physical table path
- `provider.table_name` — override the catalog table name
- `provider.access_mode` — override the access mode (`catalog` or `storage`)

**Methods implemented:**

- `read_entity(entity)` — batch read with signal emissions
- `check_entity_exists(entity)` — checks catalog and/or physical path
- `write_to_entity(df, entity)` — full overwrite with signal emissions
- `append_to_entity(df, entity)` — append with signal emissions
- `merge_to_entity(df, entity)` — SCD1 or SCD2 merge with signal emissions
- `read_entity_as_stream(entity, format=None, options=None)` — streaming read
- `append_as_stream(df, entity, checkpointLocation, format=None, options=None)` — streaming write
- `merge_as_stream(df, entity, checkpoint_location, options=None)` — streaming merge via `foreachBatch` (starts and returns the query)
- `read_entity_since_version(entity, since_version)` — change feed read
- `read_entity_as_of(entity, point_in_time)` — point-in-time read
- `get_entity_version(entity)` — current Delta table version
- `ensure_entity_table(entity)` — create table if it does not exist
- `ensure_destination(entity_metadata)` — `DestinationEnsuringProvider` entry point (delegates to `ensure_entity_table`)

### DeltaTableReference

A utility class for handling different ways of accessing Delta tables.

```python
class DeltaTableReference:
    """Encapsulates how to reference a Delta table"""
    def __init__(self, table_name: str, table_path: Optional[str], access_mode: DeltaAccessMode):
        ...

    def get_delta_table(self) -> DeltaTable:
        """Get DeltaTable instance using the appropriate method."""

    def get_read_path(self) -> str:
        """Get path or name for spark.read operations."""

    def get_spark_read_stream(self, spark, options=None):
        """Build a readStream for this reference."""
```

### DeltaAccessMode

A class (not an `Enum`) with two string constants defining how Delta tables are accessed.

```python
class DeltaAccessMode:
    CATALOG = "catalog"   # Catalog or metastore-managed table names
    STORAGE = "storage"   # Direct Delta path access
```

## Usage Examples

### Basic CRUD Operations

```python
from kindling.injection import get_kindling_service
from kindling.entity_provider import BaseEntityProvider

entity_provider = get_kindling_service(BaseEntityProvider)

# Get entity definition
entity = data_entity_registry.get_entity_definition("sales.transactions")

# Read entity
df = entity_provider.read_entity(entity)
```

For write operations, narrow to `WritableEntityProvider`:

```python
from kindling.entity_provider import WritableEntityProvider, is_writable

if is_writable(entity_provider):
    # Write to entity (overwrite)
    entity_provider.write_to_entity(transformed_df, entity)

    # Append to entity
    entity_provider.append_to_entity(new_records_df, entity)
```

### Merge Operations

```python
from kindling.entity_provider import BaseEntityProvider
from kindling.injection import get_kindling_service

entity_provider = get_kindling_service(BaseEntityProvider)

# Define entity with merge columns
DataEntities.entity(
    entityid="customers.profiles",
    name="Customer Profiles",
    partition_columns=["country"],
    merge_columns=["customer_id"],  # These columns define the merge key
    tags={"domain": "customer"},
    schema=customer_schema
)

# Later, merge new/updated records
entity_provider.merge_to_entity(
    updated_customers_df,
    entity_registry.get_entity_definition("customers.profiles")
)
```

### Versioning and Time Travel

```python
# Get entity version
current_version = entity_provider.get_entity_version(entity)

# Read changes since a specific version
changes_df = entity_provider.read_entity_since_version(entity, last_processed_version)
```

## Implementation Details

### Table Creation

`ensure_entity_table` (and `ensure_destination`) creates tables with appropriate configuration. The strategy differs by access mode:

- **catalog mode** — creates a managed table via `saveAsTable` or `DeltaTable.createIfNotExists(...).tableName(...)`
- **storage mode** — creates physical Delta files via `DeltaTable.createIfNotExists(...).location(...)` or an empty DataFrame write

The method applies schema, clustering, and partitioning based on entity metadata. It emits `entity.before_ensure_table` and `entity.after_ensure_table` signals.

### Merge Operations

`merge_to_entity` dispatches to a registered `DeltaMergeStrategy`:

- **`scd1`** (default) — update-all / insert-all merge
- **`scd2`** — staged-updates SCD Type 2 merge (activated when `tags={"scd.type": "2"}`)

```python
def merge_to_entity(self, df: DataFrame, entity):
    table_ref = self._get_table_reference(entity)
    if self._check_table_exists(table_ref):
        self._merge_to_delta_table(df, entity, table_ref)
    else:
        self.write_to_entity(df, entity)
```

The merge condition is built from `entity.merge_columns`.

## Advanced Features

### SCD Type 2 Merge

When an entity carries `tags={"scd.type": "2"}`, `merge_to_entity` automatically applies the **staged-updates** SCD2 pattern instead of a simple overwrite-in-place merge. For each incoming row:

- If the row matches a current target row **and** tracked columns have changed — the existing row is closed (`__effective_to = now`, `__is_current = false`) and a new version is inserted.
- If the row has no match in the target — it is inserted as a new current row.
- If the row matches but tracked columns are unchanged — no action (no false history entries).

This is handled entirely by `DeltaMergeStrategies` — no pipe-level changes are needed.

### Streaming Merge (`merge_as_stream`)

`merge_as_stream` merges a streaming DataFrame into an entity by running each micro-batch through `merge_to_entity` via `foreachBatch`. SCD1/SCD2 semantics are identical to the batch path — including the `entity.before_merge` / `entity.after_merge` / `entity.merge_failed` signals, which fire once per micro-batch — and micro-batch replay after a failure is safe because the merge is idempotent by business key. The entity must declare `merge_columns`.

The merge contract is **one row per business key per merge** (Delta rejects multiple source rows matching one target row). A streaming micro-batch of change events can carry several rows per key, so when the entity declares `scd.sequence_by` each micro-batch is collapsed to the latest row per key by sequence — the same latest-change-per-key convention the batch incremental path applies to change feeds. Without `scd.sequence_by` the one-row-per-key contract is the source's to uphold; an entity that *explicitly* declares `scd.source_kind: change_feed` without `scd.sequence_by` is rejected at query start, since its micro-batches can be neither collapsed nor ordered.

Note that SCD2 history granularity on this path is **per merge** — per micro-batch when streaming — with `scd.sequence_by` deciding the winner within a batch. Domains that need per-event history fidelity should target the AUTO CDC engine (`kindling_databricks_sdp`).

Ensure the destination before starting the query. For an SCD2 entity this creates the table with the augmented temporal schema (`__effective_from`, `__effective_to`, `__is_current`); without it, the first micro-batch bootstraps a table without the SCD2 columns and the next batch's merge fails. (`SimplePipeStreamStarter` does this for you.)

```python
provider.ensure_destination(entity)

query = provider.merge_as_stream(
    stream_df,
    entity,
    "/checkpoints/orders",
    options={"trigger": {"availableNow": True}, "query_name": "orders-merge"},
)
query.awaitTermination()
```

`options` recognizes `trigger` (kwargs for `DataStreamWriter.trigger`, e.g. `{"availableNow": True}` or `{"processingTime": "5 minutes"}`) and `query_name`. The query runs with `outputMode("update")` — the mode that matches an upsert sink: for stateful queries Spark hands each micro-batch the rows updated since the last trigger (rather than append's finalized-only rows), and each batch is merged into the target by business key. For stateless pipelines `update` and `append` deliver the same rows, so the choice is behavior-neutral there.

Streaming pipes (`SimplePipeStreamStarter`) use this automatically: when the output entity declares `merge_columns` and the sink provider supports streaming merges, the pipe output is merged instead of appended — mirroring the batch persist strategy. The starter logs the resolved write mode at query start and forwards the recognized streaming options (`trigger`, `query_name`) from `start_pipe_stream(pipeid, options=...)` to `merge_as_stream`.

### The `write.mode` tag

The `write.mode` entity tag (`append` | `merge`) forces the sink write mode on **both** persist paths:

- **Batch** (`SimpleReadPersistStrategy`) — `append` skips the merge even when the provider supports it (useful for append-only fact tables, where a MERGE is wasted cost); `merge` makes the merge requirement explicit and errors instead of silently falling back to append.
- **Streaming** (`SimplePipeStreamStarter`) — `append` forces `append_as_stream` even when the entity declares `merge_columns`; `merge` requires a stream-merge-capable sink provider.

Unset keeps each path's default: merge when the provider can (and, for streaming, when the entity declares `merge_columns`), append otherwise. The first write that creates the table is unaffected by the tag.

### Point-in-Time Reads (`read_entity_as_of`)

For SCD2 entities, `read_entity_as_of` returns the entity state as it appeared at a specific instant:

```python
from datetime import datetime

provider = get_kindling_service(BaseEntityProvider)

# Returns rows where effective_from <= point_in_time < effective_to (or is_current=true)
snapshot_df = provider.read_entity_as_of(entity, datetime(2024, 6, 1))

# Also accepts a string timestamp
snapshot_df = provider.read_entity_as_of(entity, "2024-06-01 00:00:00")
```

For non-SCD2 entities the method falls back to Delta's native `timestampAsOf` time travel.

### Schema Evolution

The DeltaEntityProvider supports automatic schema evolution:

```python
# Enable schema evolution in Spark config
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

# During merge operations, new columns will be added automatically
```

### Liquid Clustering

Set `cluster_columns` on the entity definition instead of (or instead of `partition_columns`) to enable Delta liquid clustering. Use `cluster_columns=["auto"]` to request automatic clustering (requires the `kindling.features.delta.auto_clustering` feature flag).

When both `partition_columns` and `cluster_columns` are provided, `cluster_columns` takes precedence and a warning is logged.

In the Lakeflow/SDP declarative path, `cluster_columns=["auto"]` becomes `cluster_by_auto=True` on Databricks (`engine="databricks_sdp"`). No feature flag is needed there, because Lakeflow applies it. Declaration validation reports:

- `auto_clustering_not_supported` on the OSS `sdp` engine, whose decorators have no `cluster_by_auto` keyword;
- `conflicting_partition_and_cluster_columns` when `auto` is combined with `partition_columns`, which liquid clustering does not allow;
- `invalid_auto_cluster_columns` when `auto` is mixed with named columns.

Named cluster columns pass through as `cluster_by` on both engines.

## Best Practices

1. **Use Merge Operations**: Prefer merge operations over appends for upsert scenarios.

2. **Define Proper Merge Keys**: Carefully select merge columns that uniquely identify records.

3. **Partitioning Strategy**: Choose partitioning columns based on query patterns and data distribution.

4. **Schema Evolution**: Enable schema evolution for development, but manage schema carefully in production.

5. **Version Management**: Use versioning for incremental processing and auditing.

6. **Performance Optimization**: Consider liquid clustering (`cluster_columns`) for frequently filtered columns.

7. **Data Retention**: Delta's VACUUM and OPTIMIZE commands can be run directly via `spark.sql` or the Databricks UI; they are not exposed as provider methods.

## Custom Entity Providers

To implement a custom entity provider, extend `BaseEntityProvider` plus whichever optional interfaces match your provider's capabilities, then register it with the dependency injection system.

```python
from kindling.entity_provider import BaseEntityProvider, WritableEntityProvider
from kindling.injection import GlobalInjector, inject

@GlobalInjector.singleton_autobind()
class CustomEntityProvider(BaseEntityProvider, WritableEntityProvider):
    @inject
    def __init__(self, config: ConfigService):
        self.config = config

    def read_entity(self, entity_metadata):
        # Custom read implementation
        ...

    def check_entity_exists(self, entity_metadata) -> bool:
        # Custom existence check
        ...

    def write_to_entity(self, df, entity_metadata) -> None:
        # Custom write implementation
        ...

    def append_to_entity(self, df, entity_metadata) -> None:
        # Custom append implementation
        ...
```

A read-only batch provider such as CSV only needs to implement
`BaseEntityProvider`. A read-only streaming source such as Event Hub also
implements `StreamableEntityProvider`, and can implement
`DeclarableStreamingSource` when a declarative engine may own that stream.
