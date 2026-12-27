import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from functools import reduce
from typing import Callable, Dict, Literal, Optional, Tuple, Type

import pyspark.sql.utils
from delta.tables import DeltaTable
from kindling.common_transforms import *
from kindling.features import get_feature_bool, set_runtime_feature

# Import your existing modules
from kindling.injection import *
from kindling.signaling import SignalEmitter, SignalProvider
from kindling.spark_config import *
from kindling.spark_log_provider import *
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    expr,
    lit,
    sha2,
    struct,
    to_json,
)
from pyspark.sql.types import StructType

from .data_entities import *
from .entity_provider import (
    BaseEntityProvider,
    BatchMergePreparableEntityProvider,
    BatchReadPreparableEntityProvider,
    DestinationEnsuringProvider,
    IncrementalReadableEntityProvider,
    ReplaceWritableEntityProvider,
    StreamableEntityProvider,
    StreamCursorEntityProvider,
    StreamMergeableEntityProvider,
    StreamWritableEntityProvider,
    VersionedReadableEntityProvider,
    WritableEntityProvider,
)

_SCD2_NULL_SENTINEL = "__null__"
_SCD2_MERGE_KEY_COLUMN = "__merge_key"
# Every SCD2 staging helper column starts with this prefix; incoming
# business columns may not (the merge would overwrite them).
_SCD2_RESERVED_PREFIX = "__scd2_"
# Staged-row action for the SCD2 MERGE: which clause a staged row takes.
_SCD2_ACTION_COLUMN = "__scd2_action"
_SCD2_ACTION_INSERT = "insert"
_SCD2_ACTION_CLOSE = "close"
_SCD2_ACTION_TOUCH = "touch"
_SCD2_ACTION_KEEP = "keep"
_SCD2_SRC_HASH_COLUMN = "__scd2_src_hash"
# The staged effective_from of a new version: the sequence_by value, or a
# batch timestamp captured once on the driver. Insert, close and the
# surrogate version key all read it.
_SCD2_EFFECTIVE_FROM_COLUMN = "__scd2_effective_from"
# Delta table property recording the surrogate key encoding.
_SURROGATE_ENCODING_PROPERTY = "kindling.surrogate.encoding"


class DeltaMergeStrategy(ABC):
    """Strategy protocol for Delta merge semantics."""

    @abstractmethod
    def apply(
        self,
        delta_table,
        df: DataFrame,
        entity,
        merge_condition: str,
    ) -> None:
        """Apply a merge strategy to a Delta table.

        Built-in strategies also accept ``key_plan`` (a driver-resolved
        ``SurrogateKeyPlan``); callers pass it only for entities with
        surrogate keys.
        """


class DeltaMergeStrategies:
    """Class-level registry for Delta merge strategies."""

    _registry: Dict[str, Type[DeltaMergeStrategy]] = {}

    @classmethod
    def register(cls, name: str):
        """Register a Delta merge strategy by name."""

        def decorator(strategy_cls: Type[DeltaMergeStrategy]) -> Type[DeltaMergeStrategy]:
            if name in cls._registry:
                raise ValueError(f"Merge strategy '{name}' is already registered.")
            cls._registry[name] = strategy_cls
            return strategy_cls

        return decorator

    @classmethod
    def get(cls, name: str) -> DeltaMergeStrategy:
        """Return a fresh strategy instance for a registered strategy name."""
        if name not in cls._registry:
            raise ValueError(
                f"Unknown merge strategy '{name}'. "
                f"Registered strategies: {sorted(cls._registry)}"
            )
        return cls._registry[name]()


# [implementer] add Delta merge strategy implementations — TASK-20260429-001
@DeltaMergeStrategies.register(name="scd1")
class SCD1MergeStrategy(DeltaMergeStrategy):
    """Default SCD1-style merge strategy."""

    def apply(
        self,
        delta_table,
        df: DataFrame,
        entity,
        merge_condition: str,
    ) -> None:
        """Run the legacy update-all / insert-all Delta merge.

        An entity declaring ``scd.untracked`` updates a matched row only when
        a tracked column changed (see ``_scd1_change_condition``); without
        the tag every matched row is updated, as always.

        Schema evolution is enabled explicitly: Kindling assumes additive
        schema evolution everywhere (the write path already sets
        mergeSchema), and without it MERGE silently drops source columns
        the target lacks — e.g. a column added to an entity's declared
        schema after the table was deployed would never materialize.

        ``DeltaMergeBuilder.withSchemaEvolution()`` exists only from Delta
        3.2; Kindling's floor is delta-spark 2.4 because supported managed
        runtimes still ship older Delta. On older builders, fall back to
        the session-conf mechanism (``schema.autoMerge.enabled``) scoped
        to this merge and restored afterward.
        """
        builder = delta_table.alias("old").merge(source=df.alias("new"), condition=merge_condition)
        key_columns = surrogate_key_columns(entity)
        case_sensitive = spark_case_sensitive(df.sparkSession) if key_columns else True
        update_condition = _scd1_change_condition(delta_table, df, entity, key_columns)
        if key_columns:
            # Surrogate keys are insert-only: the matched update is an
            # explicit set without them, so an update never rewrites a key.
            update_set = _scd1_update_set(df.columns, key_columns, case_sensitive)
            _execute_with_schema_evolution(
                builder,
                df.sparkSession,
                lambda b: _when_matched_update_set(
                    b, update_condition, update_set
                ).whenNotMatchedInsertAll(),
            )
            return
        _execute_with_schema_evolution(
            builder,
            df.sparkSession,
            lambda b: _when_matched_update_all(b, update_condition).whenNotMatchedInsertAll(),
        )


def _execute_with_schema_evolution(builder, spark, add_clauses) -> None:
    """Execute a MERGE with additive schema evolution enabled.

    ``add_clauses`` takes the merge builder and returns it with its clauses.
    ``DeltaMergeBuilder.withSchemaEvolution()`` exists only from Delta 3.2;
    on older builders the session-conf mechanism (``schema.autoMerge``) is
    scoped to this merge and restored afterward.
    """
    if hasattr(builder, "withSchemaEvolution"):
        add_clauses(builder.withSchemaEvolution()).execute()
        return

    # Delta < 3.2 compatibility path.
    conf_key = "spark.databricks.delta.schema.autoMerge.enabled"
    previous = spark.conf.get(conf_key, None)
    spark.conf.set(conf_key, "true")
    try:
        add_clauses(builder).execute()
    finally:
        if previous is None:
            spark.conf.unset(conf_key)
        else:
            spark.conf.set(conf_key, previous)


def _scd1_update_set(columns, key_columns, case_sensitive: bool) -> Dict[str, str]:
    """Explicit SCD1 update assignments for every batch column except keys."""
    keys = {name if case_sensitive else name.lower() for name in key_columns}
    return {
        quote_sql_identifier(column): quote_sql_identifier(column, "new")
        for column in columns
        if (column if case_sensitive else column.lower()) not in keys
    }


def _when_matched_update_set(builder, condition: Optional[str], update_set: Dict[str, str]):
    """``whenMatchedUpdate(set=...)``, conditional only when a condition applies."""
    if condition is None:
        return builder.whenMatchedUpdate(set=update_set)
    return builder.whenMatchedUpdate(condition=condition, set=update_set)


def _scd1_change_condition(delta_table, df: DataFrame, entity, key_columns=None) -> Optional[str]:
    """Matched-row update condition for the SCD1 merge, or None (update all).

    Only entities declaring ``scd.untracked`` get change detection: a
    matched row is rewritten when a tracked (non-key, non-untracked) column
    differs, null-safely; an untracked-only difference is skipped. Tracked
    columns are those the batch and the table share. A tracked column the
    table does not have yet drops the condition for this batch, so schema
    evolution materializes it on every matched row.
    """
    cfg = scd_config_from_tags(entity)
    if not cfg.untracked_columns:
        return None
    case_sensitive = spark_case_sensitive(df.sparkSession)
    name_key = column_name_key(case_sensitive)
    tracked_columns, _ = scd_change_columns(
        cfg,
        df.columns,
        entity.merge_columns,
        case_sensitive=case_sensitive,
        insert_only_columns=key_columns,
        uncompared_columns=provenance_batch_columns(entity, df.columns, case_sensitive),
    )
    target_columns = {name_key(column) for column in delta_table.toDF().columns}
    if any(name_key(column) not in target_columns for column in tracked_columns):
        return None
    return build_null_safe_change_condition("new", "old", tracked_columns, schema=df.schema)


def _when_matched_update_all(builder, condition: Optional[str]):
    """``whenMatchedUpdateAll``, conditional only when a condition applies."""
    if condition is None:
        return builder.whenMatchedUpdateAll()
    return builder.whenMatchedUpdateAll(condition=condition)


@DeltaMergeStrategies.register(name="insert_only")
class InsertOnlyMergeStrategy(DeltaMergeStrategy):
    """Insert-if-absent merge for immutable state tables.

    Selected by ``write.mode: insert``: rows whose business keys already
    exist in the target are left untouched (no matched clause, so replays
    of already-landed batches rewrite nothing), new keys are inserted.
    Schema evolution follows the same additive policy as SCD1 — see
    ``SCD1MergeStrategy.apply`` for the Delta-version fallback rationale.
    """

    def apply(
        self,
        delta_table,
        df: DataFrame,
        entity,
        merge_condition: str,
    ) -> None:
        builder = delta_table.alias("old").merge(source=df.alias("new"), condition=merge_condition)

        if hasattr(builder, "withSchemaEvolution"):
            builder.withSchemaEvolution().whenNotMatchedInsertAll().execute()
            return

        # Delta < 3.2 compatibility path.
        spark = df.sparkSession
        conf_key = "spark.databricks.delta.schema.autoMerge.enabled"
        previous = spark.conf.get(conf_key, None)
        spark.conf.set(conf_key, "true")
        try:
            builder.whenNotMatchedInsertAll().execute()
        finally:
            if previous is None:
                spark.conf.unset(conf_key)
            else:
                spark.conf.set(conf_key, previous)


@DeltaMergeStrategies.register(name="scd2")
class SCD2MergeStrategy(DeltaMergeStrategy):
    """SCD Type 2 staged-updates merge strategy."""

    def apply(
        self,
        delta_table,
        df: DataFrame,
        entity,
        merge_condition: str,
        key_plan=None,
    ) -> None:
        """Run an SCD2 merge for changed/new business keys."""
        _execute_scd2_merge(delta_table, df, entity, key_plan=key_plan)


def _routing_key_column_expr(business_keys: list[str], method: str):
    if method == "concat":
        # Coalesce to sentinel so (None, "x") and ("x", None) produce distinct keys.
        return concat_ws(
            "||",
            *[
                coalesce(col(quote_sql_identifier(key)).cast("string"), lit(_SCD2_NULL_SENTINEL))
                for key in business_keys
            ],
        )
    return sha2(to_json(struct(*[col(quote_sql_identifier(key)) for key in business_keys])), 256)


def _routing_key_target_sql(business_keys: list[str], method: str) -> str:
    if method == "concat":
        key_exprs = [
            f"COALESCE(CAST({quote_sql_identifier(key, 'target')} AS STRING), '{_SCD2_NULL_SENTINEL}')"
            for key in business_keys
        ]
        return f"concat_ws('||', {', '.join(key_exprs)})"

    named_struct_args = []
    for key in business_keys:
        safe_key = key.replace("'", "''")
        named_struct_args.append(f"'{safe_key}'")
        named_struct_args.append(quote_sql_identifier(key, "target"))
    return f"sha2(to_json(named_struct({', '.join(named_struct_args)})), 256)"


def _capture_batch_micros(spark) -> int:
    """One processing-time instant for a whole SCD2 merge, captured on the driver.

    Integer microseconds keep the value exact and timezone-independent when
    it is turned back into a timestamp (``timestamp_micros``).
    """
    return int(spark.sql("SELECT unix_micros(current_timestamp()) AS us").collect()[0]["us"])


def _execute_scd2_merge(delta_table, df: DataFrame, entity, key_plan=None) -> None:
    """Execute an SCD Type 2 staged-updates merge for a Delta table.

    Each incoming row that matches a key's current version is classified:

    - a tracked column changed: CLOSE the current version and insert a new
      one (the closed version keeps every value it had, untracked included);
    - only untracked columns (``scd.untracked``, the columns outside
      ``scd.tracked``, and the ``sequence_by`` column) changed: TOUCH — update
      those columns on the current version in place, without versioning;
    - nothing changed: no-op.

    Rows for unknown keys insert a first version. Every class is staged
    with an action column, and every matched clause is conditional on it.

    Declared-flow semantics (see SCDConfig):

    - ``sequence_by``: ordering authority comes from the named data column.
      A new version's effective_from and the closed version's effective_to
      carry the incoming row's sequence value (contiguous history in
      sequence time). Rows whose sequence is not strictly later than the
      current version's own ``sequence_by`` value are stale out-of-order
      arrivals and are ignored. The guard compares against the current
      row's sequence column, not its effective_from: an in-place update
      advances the former past the latter, and an older event must never
      overwrite a newer in-place value. Without ``sequence_by``, effective
      columns are stamped ``current_timestamp()`` at merge time (arrival
      order) as before.
    - ``delete_when`` (change-feed only): rows matching the predicate CLOSE
      the current version without inserting a new one. Deletes for unknown
      keys are no-ops; stale deletes are ignored under the same
      strictly-later rule.
    - Snapshot sources (``source_kind=snapshot`` / ``close_on_missing``)
      close missing keys at processing time — there is no incoming row to
      take a sequence value from. Present keys with nothing to apply are
      staged as KEEP sentinels so the missing-key close skips them.

    effective_from is staged explicitly (``__scd2_effective_from``): the
    ``sequence_by`` value, or a batch timestamp captured once on the driver.
    The insert clause, the close clause and the surrogate version key all
    read that one staged value.

    Surrogate keys (``surrogate.column`` / ``surrogate.durable_column``) are
    computed on the inserted rows only, from the staged effective_from, and
    are insert-only: excluded from change detection and from the in-place
    (touch) update set, never touched by a close. Key columns in the
    incoming batch are ignored. ``key_plan`` is the driver-resolved plan
    (the streaming merge passes it); without it, the plan is resolved here.
    """
    # Column names compare the way the session resolves them: by default
    # (spark.sql.caseSensitive=false) `STATUS` in the batch is the table's
    # `status`, not a new column.
    case_sensitive = spark_case_sensitive(df.sparkSession)
    name_key = column_name_key(case_sensitive)
    reserved = [
        column
        for column in df.columns
        if name_key(column) == _SCD2_MERGE_KEY_COLUMN
        or name_key(column).startswith(_SCD2_RESERVED_PREFIX)
    ]
    if reserved:
        raise ValueError(
            f"Incoming DataFrame contains reserved column(s) {reserved}: "
            f"'{_SCD2_MERGE_KEY_COLUMN}' and '{_SCD2_RESERVED_PREFIX}*' names are "
            "reserved for SCD2 merge staging. Rename them before writing to an "
            "SCD2 entity."
        )
    cfg = scd_config_from_tags(entity)
    if key_plan is None:
        from kindling.surrogate_keys import resolve_surrogate_keys

        key_plan = resolve_surrogate_keys(entity)
    key_columns = key_plan.key_columns if key_plan is not None else []
    if key_plan is not None:
        from kindling.surrogate_keys import drop_surrogate_key_columns

        df = drop_surrogate_key_columns(df, key_plan, case_sensitive)
    if cfg.sequence_by and name_key(cfg.sequence_by) not in {name_key(c) for c in df.columns}:
        raise ValueError(
            f"Entity '{entity.entityid}': scd.sequence_by column "
            f"'{cfg.sequence_by}' is missing from the incoming DataFrame"
        )
    # A null sequence value has no position in the ordering: it would stamp
    # null effective columns and make the strictly-later guard evaluate to
    # NULL, silently discarding the row's updates/deletes.
    if cfg.sequence_by and df.filter(col(quote_sql_identifier(cfg.sequence_by)).isNull()).head(1):
        raise ValueError(
            f"Entity '{entity.entityid}': scd.sequence_by column "
            f"'{cfg.sequence_by}' contains null values in the incoming batch; "
            "every row must carry a sequence value"
        )
    # One row per business key: the latest by sequence, or reject duplicates.
    df = normalize_scd2_batch(df, entity, cfg)
    business_keys = entity.merge_columns
    temporal_columns = {
        cfg.effective_from_column,
        cfg.effective_to_column,
        cfg.is_current_column,
    }
    # The sequence column is ordering authority, not content: a row whose
    # only difference is a newer sequence value is an in-place update.
    temporal_keys = {name_key(column) for column in temporal_columns}
    # The provenance column is in no change test; it is written with every
    # insert and every in-place update (overwrite overwrites), and a close
    # leaves the closed version's stamp as it was.
    provenance_columns = provenance_batch_columns(entity, df.columns, case_sensitive)
    tracked_columns, untracked_columns = scd_change_columns(
        cfg,
        df.columns,
        business_keys,
        case_sensitive=case_sensitive,
        insert_only_columns=key_columns,
        uncompared_columns=provenance_columns,
    )
    # Batch columns the table does not have yet (additive schema): compare
    # them against typed nulls, and let the MERGE evolve the table to add
    # them (a new untracked column lands on the current version in place, a
    # new tracked column re-versions every key that now carries a value).
    target_df = delta_table.toDF()
    target_keys = {name_key(column) for column in target_df.columns}
    new_columns = [
        column
        for column in df.columns
        if name_key(column) not in target_keys and name_key(column) not in temporal_keys
    ]
    for column in new_columns:
        target_df = target_df.withColumn(column, lit(None).cast(df.schema[column].dataType))
    current_target = target_df.filter(
        col(quote_sql_identifier(cfg.is_current_column)) == lit(True)
    ).alias("target")

    # Change-feed deletes are split out before change detection: they close
    # but never insert, and never count as new rows.
    upserts_df = df
    deletes_df = None
    if cfg.delete_when:
        delete_predicate = expr(cfg.delete_when)
        deletes_df = df.filter(delete_predicate)
        upserts_df = df.filter(~delete_predicate)

    seq_guard = None
    if cfg.sequence_by:
        # A current row without a sequence value (written before the tag
        # existed) has no position in the ordering; any incoming row wins.
        target_seq = quote_sql_identifier(cfg.sequence_by, "target")
        seq_guard = (
            f"({target_seq} IS NULL OR "
            f"{quote_sql_identifier(cfg.sequence_by, 'source')} > {target_seq})"
        )

    def _guarded(condition: str) -> str:
        return f"({condition}) AND {seq_guard}" if seq_guard else condition

    # The staged effective_from of new versions (and effective_to of the
    # versions they close): the sequence value, or one processing-time
    # instant captured on the driver for the whole merge.
    if cfg.sequence_by:
        staged_effective_from = col(quote_sql_identifier(cfg.sequence_by))
    else:
        staged_effective_from = expr(f"timestamp_micros({_capture_batch_micros(df.sparkSession)})")
    staged_effective_from_ref = quote_sql_identifier(_SCD2_EFFECTIVE_FROM_COLUMN, "staged")
    close_set = {
        quote_sql_identifier(cfg.effective_to_column): staged_effective_from_ref,
        quote_sql_identifier(cfg.is_current_column): "false",
    }
    # Missing-key closes (snapshot) have no staged row to read a sequence
    # value from; they always close at processing time.
    close_set_missing = {
        quote_sql_identifier(cfg.effective_to_column): "current_timestamp()",
        quote_sql_identifier(cfg.is_current_column): "false",
    }
    touch_set = {
        quote_sql_identifier(column): quote_sql_identifier(column, "staged")
        for column in untracked_columns + provenance_columns
    }

    source_df = upserts_df
    if cfg.optimize_unchanged:
        hash_expr = sha2(
            to_json(struct(*[col(quote_sql_identifier(c)) for c in tracked_columns])), 256
        )
        source_df = upserts_df.withColumn(_SCD2_SRC_HASH_COLUMN, hash_expr)
        # SQL mirror of hash_expr: struct field names (the unqualified column
        # names) must match on both sides or the JSON — and thus the hash —
        # never compares equal.
        tgt_hash_sql = "sha2(to_json(struct({})), 256)".format(
            ", ".join(quote_sql_identifier(c, "target") for c in tracked_columns)
        )
        tracked_change = f"source.{_SCD2_SRC_HASH_COLUMN} != {tgt_hash_sql}"
    else:
        tracked_change = build_null_safe_change_condition(
            "source", "target", tracked_columns, schema=upserts_df.schema
        )

    close_where = _guarded(tracked_change)
    touch_where = None
    if untracked_columns:
        untracked_change = build_null_safe_change_condition(
            "source", "target", untracked_columns, schema=upserts_df.schema
        )
        touch_where = _guarded(f"NOT ({tracked_change}) AND ({untracked_change})")

    matched = source_df.alias("source").join(current_target, on=business_keys, how="inner")
    changed_rows = matched.where(close_where).select("source.*")
    touch_rows = matched.where(touch_where).select("source.*") if touch_where else None
    unchanged_rows = None
    if cfg.close_on_missing:
        # NOT(acted) includes stale out-of-order rows: the key is present in
        # the snapshot, so it must be sentinel-protected from the missing-key
        # close even though it changes nothing.
        acted_where = f"({close_where}) OR ({touch_where})" if touch_where else close_where
        unchanged_rows = matched.where(f"NOT ({acted_where})").select("source.*")
    new_rows = upserts_df.join(current_target, on=business_keys, how="left_anti")

    delete_close_rows = None
    if deletes_df is not None and not cfg.close_on_missing:
        # Inner join: a delete for an unknown key is a no-op. The seq guard
        # drops stale deletes the same way it drops stale changes.
        joined_deletes = deletes_df.alias("source").join(
            current_target, on=business_keys, how="inner"
        )
        if seq_guard:
            joined_deletes = joined_deletes.where(seq_guard)
        delete_close_rows = joined_deletes.select("source.*")

    routing_key_expr = _routing_key_column_expr(business_keys, cfg.routing_key_method)

    def _with_effective_from(frame):
        return frame.withColumn(_SCD2_EFFECTIVE_FROM_COLUMN, staged_effective_from)

    changed_rows = _with_effective_from(changed_rows)
    new_rows = _with_effective_from(new_rows)
    if delete_close_rows is not None:
        delete_close_rows = _with_effective_from(delete_close_rows)

    # Surrogate keys are minted on the rows that are inserted, and only
    # there: closes, touches and keep sentinels never carry a key value.
    changed_inserts, new_inserts = changed_rows, new_rows
    if key_plan is not None:
        from kindling.surrogate_keys import with_scd2_surrogate_keys

        changed_inserts = with_scd2_surrogate_keys(
            changed_rows, key_plan, _SCD2_EFFECTIVE_FROM_COLUMN, case_sensitive
        )
        new_inserts = with_scd2_surrogate_keys(
            new_rows, key_plan, _SCD2_EFFECTIVE_FROM_COLUMN, case_sensitive
        )

    def _stage(frame, action: str, keyed: bool = True):
        merge_key = routing_key_expr if keyed else lit(None).cast("string")
        return frame.withColumn(_SCD2_MERGE_KEY_COLUMN, merge_key).withColumn(
            _SCD2_ACTION_COLUMN, lit(action)
        )

    staged_parts = [
        # A NULL merge key never matches: the changed key's new version.
        _stage(changed_inserts, _SCD2_ACTION_INSERT, keyed=False),
        # Keyed: matches and closes the changed key's current version.
        _stage(changed_rows, _SCD2_ACTION_CLOSE),
        # Keyed, matches nothing: the first version of a new key.
        _stage(new_inserts, _SCD2_ACTION_INSERT),
    ]
    if touch_rows is not None:
        staged_parts.append(_stage(touch_rows, _SCD2_ACTION_TOUCH))
    if unchanged_rows is not None:
        staged_parts.append(_stage(unchanged_rows, _SCD2_ACTION_KEEP))
    if delete_close_rows is not None:
        # Close-only rows: no merge_key-NULL insert companion.
        staged_parts.append(_stage(delete_close_rows, _SCD2_ACTION_CLOSE))
    staged = reduce(
        lambda left, right: left.unionByName(right, allowMissingColumns=True), staged_parts
    )

    source_columns = [column for column in df.columns if name_key(column) not in temporal_keys]
    insert_values = {
        quote_sql_identifier(column): quote_sql_identifier(column, "staged")
        for column in source_columns
    }
    insert_values[quote_sql_identifier(cfg.effective_from_column)] = staged_effective_from_ref
    insert_values[quote_sql_identifier(cfg.effective_to_column)] = "NULL"
    insert_values[quote_sql_identifier(cfg.is_current_column)] = "true"
    for key_column in key_columns:
        insert_values[quote_sql_identifier(key_column)] = quote_sql_identifier(key_column, "staged")
    target_routing_key_sql = _routing_key_target_sql(business_keys, cfg.routing_key_method)
    merge_condition = (
        f"{target_routing_key_sql} = staged.__merge_key "
        f"AND {quote_sql_identifier(cfg.is_current_column, 'target')} = true"
    )

    def _action_is(action: str) -> str:
        return f"staged.{_SCD2_ACTION_COLUMN} = '{action}'"

    # Every clause is conditional on the staged action (all conditioned
    # clauses, so the delta-spark 2.4 floor's clause-ordering rules hold).
    def _add_clauses(builder):
        builder = builder.whenMatchedUpdate(condition=_action_is(_SCD2_ACTION_CLOSE), set=close_set)
        if touch_rows is not None:
            builder = builder.whenMatchedUpdate(
                condition=_action_is(_SCD2_ACTION_TOUCH), set=touch_set
            )
        builder = builder.whenNotMatchedInsert(
            condition=_action_is(_SCD2_ACTION_INSERT), values=insert_values
        )
        if cfg.close_on_missing:
            builder = builder.whenNotMatchedBySourceUpdate(
                condition=f"{quote_sql_identifier(cfg.is_current_column, 'target')} = true",
                set=close_set_missing,
            )
        return builder

    builder = delta_table.alias("target").merge(
        source=staged.alias("staged"), condition=merge_condition
    )
    # A key column the table does not have yet (keys declared on an existing
    # table) is added by schema evolution, like any new batch column.
    target_names = {name_key(name) for name in delta_table.toDF().columns}
    missing_key_columns = [name for name in key_columns if name_key(name) not in target_names]
    if new_columns or missing_key_columns:
        _execute_with_schema_evolution(builder, df.sparkSession, _add_clauses)
    else:
        _add_clauses(builder).execute()


class ReadOnlyEntityError(Exception):
    """Raised when a write is attempted on an entity tagged read_only."""

    def __init__(self, entityid: str):
        super().__init__(
            f"Entity '{entityid}' is tagged read_only — writes are not permitted. "
            "Remove the 'read_only' tag if this entity should be writable."
        )


class SchemaDriftError(Exception):
    """Raised when a write drifts from the target table's schema and the
    entity declares ``schema.drift: fail``."""

    def __init__(self, entityid: str, new_columns, type_conflicts):
        details = []
        if new_columns:
            details.append(f"new columns not in the table: {sorted(new_columns)}")
        if type_conflicts:
            details.append(
                "type conflicts (column: table type != incoming type): "
                + ", ".join(f"{name}: {t} != {d}" for name, t, d in sorted(type_conflicts))
            )
        super().__init__(
            f"Entity '{entityid}' declares schema.drift='fail' and the incoming "
            f"DataFrame drifts from the table schema — {'; '.join(details)}. "
            "Fix the producer, update the declared schema, or relax the policy "
            "to 'warn'/'evolve'."
        )
        self.new_columns = sorted(new_columns)
        self.type_conflicts = sorted(type_conflicts)


class EntityPathConflictError(Exception):
    """Raised when a read_only entity's catalog registration points at a different
    path than its configured provider.path."""

    def __init__(self, entityid: str, registered_path: str, expected_path: str):
        super().__init__(
            f"Entity '{entityid}' is registered in the catalog at '{registered_path}', "
            f"which differs from the configured path '{expected_path}'. "
            "Set tag 'read_only.on_path_conflict: reregister' to re-point the catalog "
            "entry, or resolve the mismatch manually."
        )


class DeltaAccessMode:
    """Defines how Delta tables are accessed"""

    CATALOG = "catalog"  # Catalog-managed tables
    STORAGE = "storage"  # Direct path access


class DeltaTableReference:
    """Encapsulates how to reference a Delta table"""

    def __init__(
        self,
        table_name: str,
        table_path: Optional[str],
        access_mode: DeltaAccessMode,
        spark=None,
    ):
        self.table_name = table_name
        self.table_path = table_path
        self.access_mode = access_mode
        # ``spark`` lets a caller bind this reference to a *specific*
        # session (e.g. a foreachBatch micro-batch's own
        # ``batch_df.sparkSession`` under Spark Connect) instead of
        # whatever ``get_or_create_spark_session()`` would resolve. That
        # global lookup finds the driver's session fine at normal call
        # sites, but inside Spark Connect's isolated foreachBatch worker
        # process there is no such global to find -- it would silently
        # build an unrelated, disconnected local session instead of the
        # Connect session the running micro-batch actually belongs to.
        self.spark = spark if spark is not None else get_or_create_spark_session()

    def get_delta_table(self) -> DeltaTable:
        """Get DeltaTable instance using appropriate method"""
        if self.access_mode == DeltaAccessMode.CATALOG:
            try:
                return DeltaTable.forName(self.spark, self.table_name)
            except Exception as name_error:
                # DeltaTable.forName cannot parse catalog-qualified 3-part
                # names on OSS Delta (and is restricted on some managed
                # runtimes). Resolve the table's storage location through the
                # catalog and fall back to a path handle.
                location = self._resolve_catalog_location()
                if location is None:
                    raise name_error
                return DeltaTable.forPath(self.spark, location)
        elif self.access_mode == DeltaAccessMode.STORAGE:
            return DeltaTable.forPath(self.spark, self.get_read_path())
        raise ValueError(f"Unsupported Delta access mode: {self.access_mode}")

    def _resolve_catalog_location(self) -> Optional[str]:
        """Resolve a catalog table's storage location, or None if unavailable."""
        try:
            quoted = ".".join(
                f"`{part.strip().replace('`', '``')}`"
                for part in self.table_name.split(".")
                if part.strip()
            )
            row = self.spark.sql(f"DESCRIBE DETAIL {quoted}").select("location").first()
            return row["location"] if row else None
        except Exception:
            return None

    def get_spark_read_stream(self, spark, options=None):
        base = spark.readStream.format("delta")

        if options is not None:
            path = options.get("path", None)
            if path is not None:
                del options["path"]
            base = base.options(**options)

        if self.access_mode == DeltaAccessMode.CATALOG:
            base = base.table(self.table_name)
        elif self.access_mode == DeltaAccessMode.STORAGE:
            base = base.load(self.table_path)
        else:
            raise ValueError(f"Unsupported Delta access mode: {self.access_mode}")

        return base

    def get_read_path(self) -> str:
        """Get path for spark.read operations"""
        if self.access_mode == DeltaAccessMode.CATALOG:
            return self.table_name
        if self.access_mode == DeltaAccessMode.STORAGE:
            return self.table_path
        raise ValueError(f"Unsupported Delta access mode: {self.access_mode}")


def _resolve_merge_strategy_name(scd_config: SCDConfig, entity) -> str:
    """Pick the merge strategy name for an entity.

    Pure function of an already-resolved ``SCDConfig`` plus the entity's own
    tags -- no DI, no instance state, safe to call from anywhere including
    an isolated foreachBatch worker process. Shared by the batch merge path
    (``_merge_to_delta_table``) and the streaming merge path
    (``merge_as_stream``), which must resolve the strategy name on the
    driver, before the foreachBatch callback is built and shipped off.
    """
    if scd_config.enabled:
        return "scd2"
    write_mode = str((entity.tags or {}).get("write.mode") or "").strip().lower()
    if write_mode == "insert":
        return "insert_only"
    return "scd1"


def entity_table_schema(entity) -> StructType:
    """The table schema the framework creates for ``entity``: declared
    columns, SCD2 temporal columns, then any surrogate key columns not
    declared, then the provenance column when the entity is stamped."""
    from kindling.provenance import augment_schema_for_provenance
    from kindling.surrogate_keys import augment_schema_for_surrogate_keys

    schema = augment_schema_for_scd2(entity.schema, scd_config_from_tags(entity))
    schema = augment_schema_for_surrogate_keys(schema, entity)
    return augment_schema_for_provenance(schema, entity)


def _enforce_schema_drift_for_batch(
    df: DataFrame, entity, delta_table: DeltaTable, policy: str
) -> None:
    """Streaming-path counterpart to
    ``DeltaEntityProvider._enforce_schema_drift_policy``: identical
    evolve/warn/fail semantics, but built to run inside foreachBatch's
    isolated worker process under Spark Connect. It takes an
    already-resolved ``DeltaTable`` handle (built from the micro-batch's own
    session) instead of a ``DeltaTableReference``, and logs through a fresh
    module-level logger obtained at call time instead of a DI-resolved one
    -- both avoid needing anything from the enclosing ``DeltaEntityProvider``
    instance or the framework's dependency-injection container, neither of
    which exist in this process.
    """
    if policy == "evolve":
        return

    table_fields = {
        field_.name: field_.dataType.simpleString() for field_ in delta_table.toDF().schema.fields
    }
    new_columns = []
    type_conflicts = []
    for field_ in df.schema.fields:
        table_type = table_fields.get(field_.name)
        if table_type is None:
            new_columns.append(field_.name)
        elif table_type != field_.dataType.simpleString():
            type_conflicts.append((field_.name, table_type, field_.dataType.simpleString()))

    if not new_columns and not type_conflicts:
        return
    if policy == "fail":
        raise SchemaDriftError(entity.entityid, new_columns, type_conflicts)

    logging.getLogger(__name__).warning(
        f"Schema drift writing entity '{entity.entityid}' "
        f"(schema.drift=warn): new columns {sorted(new_columns)}, type "
        f"conflicts {sorted(type_conflicts)}; proceeding with evolution"
    )


@dataclass(frozen=True, eq=False)
class DeltaBatchMerge:
    """A merge into one Delta entity, resolved on the driver, run per batch.

    Returned by ``DeltaEntityProvider.prepare_batch_merge``. Calling it
    merges one bounded DataFrame into the entity with the same SCD1/SCD2
    semantics as ``merge_to_entity``, but without its per-merge signals and
    spans.

    Every field is plain, picklable data: no provider instance, no live
    SparkSession, no DI-resolved service. That is the whole point.
    ``foreachBatch()`` cloudpickles its callback, and under Spark Connect
    the callback runs in a freshly spawned worker process
    (``foreach_batch_worker.py``) that never ran ``initialize_framework()``.
    Two failure modes rule out anything else:

    1. A captured provider (or anything holding a live SparkSession or
       Delta table handle) fails to *pickle*: a live session or Connect
       client is not picklable (PySparkPicklingError:
       STREAMING_CONNECT_SERIALIZATION_ERROR).
    2. A ``GlobalInjector.get(...)`` call fails at *run time* with a plain
       ``KeyError``: the worker's injector has no bindings at all.

    The session comes from the batch itself (``batch_df.sparkSession``).
    """

    table_name: Optional[str]
    table_path: Optional[str]
    access_mode: str
    entity: EntityMetadata
    cfg: SCDConfig
    strategy_name: str
    merge_condition: str
    drift_policy: str
    # SCD2 surrogate-key plan: a frozen dataclass that carries a custom
    # generator's *function object*, so its name is never looked up in the
    # worker (whose registry is empty unless the module is imported there).
    key_plan: Optional[object] = None

    def pickled_by_value(self):
        """Context manager to wrap ``foreachBatch()`` in.

        Spark Connect serializes the callback inside
        ``DataStreamWriter.foreachBatch()``. A custom surrogate-key
        generator must travel by value then, because its module may not be
        importable in the worker.
        """
        from kindling.surrogate_keys import generator_pickled_by_value

        return generator_pickled_by_value(self.key_plan)

    def __call__(self, batch_df: DataFrame) -> None:
        cfg = self.cfg
        entity = self.entity
        spark = batch_df.sparkSession

        if cfg.enabled and cfg.sequence_by:
            from pyspark.sql import Window
            from pyspark.sql.functions import row_number

            latest_per_key = Window.partitionBy(*entity.merge_columns).orderBy(
                col(cfg.sequence_by).desc()
            )
            batch_df = (
                batch_df.withColumn("__row_rank", row_number().over(latest_per_key))
                .filter(col("__row_rank") == 1)
                .drop("__row_rank")
            )

        # A *fresh* DeltaTableReference, bound to this batch's own session --
        # never `get_or_create_spark_session()`'s default (a bare
        # `SparkSession.builder.getOrCreate()` in an isolated worker would
        # build an unrelated, disconnected local session, not the Connect
        # session the batch actually belongs to).
        batch_table_ref = DeltaTableReference(
            table_name=self.table_name,
            table_path=self.table_path,
            access_mode=self.access_mode,
            spark=spark,
        )
        delta_table = batch_table_ref.get_delta_table()

        _enforce_schema_drift_for_batch(batch_df, entity, delta_table, self.drift_policy)

        # Class-level lookup, not a provider instance: no tracing wrapper
        # (a span per micro-batch would blow the hot-loop budget; per-batch
        # visibility comes from the streaming listener's batch_progress
        # events) and no merge_to_entity signals. `DeltaMergeStrategies` is a
        # plain class-level registry of stateless strategies, so it needs
        # nothing an isolated worker doesn't already have.
        strategy_kwargs = {"key_plan": self.key_plan} if self.key_plan is not None else {}
        strategy = DeltaMergeStrategies.get(self.strategy_name)
        strategy.apply(delta_table, batch_df, entity, self.merge_condition, **strategy_kwargs)


@dataclass(frozen=True)
class DeltaBatchRead:
    """A read of one Delta entity, resolved on the driver, run anywhere.

    Returned by ``DeltaEntityProvider.prepare_batch_read``. Like
    ``DeltaBatchMerge`` it holds only plain values and takes its session
    from the caller, so it works inside a Spark Connect ``foreachBatch``
    worker that has no DI container. A caller that must see the same data
    on every attempt at a micro-batch records ``current_version`` once and
    passes it back to ``read``.
    """

    table_name: Optional[str]
    table_path: Optional[str]
    access_mode: str

    def _reference(self, spark) -> DeltaTableReference:
        return DeltaTableReference(
            table_name=self.table_name,
            table_path=self.table_path,
            access_mode=self.access_mode,
            spark=spark,
        )

    def current_version(self, spark) -> int:
        """The table's latest committed version."""
        history = self._reference(spark).get_delta_table().history(1)
        return int(history.select("version").first()["version"])

    def read(self, spark, version: Optional[int] = None) -> DataFrame:
        """Read the table, at ``version`` when given."""
        if version is None:
            return self._reference(spark).get_delta_table().toDF()
        reader = spark.read.format("delta").option("versionAsOf", int(version))
        if self.access_mode == DeltaAccessMode.CATALOG:
            return reader.table(self.table_name)
        return reader.load(self.table_path)


@GlobalInjector.singleton_autobind()
class DeltaEntityProvider(
    EntityProvider,
    BaseEntityProvider,
    DestinationEnsuringProvider,
    IncrementalReadableEntityProvider,
    VersionedReadableEntityProvider,
    StreamableEntityProvider,
    StreamCursorEntityProvider,
    WritableEntityProvider,
    ReplaceWritableEntityProvider,
    StreamWritableEntityProvider,
    StreamMergeableEntityProvider,
    BatchMergePreparableEntityProvider,
    BatchReadPreparableEntityProvider,
    SignalEmitter,
):
    """
    Delta Lake implementation with full entity provider capabilities.

    Implements all 4 provider interfaces:
    - BaseEntityProvider: Batch read operations
    - StreamableEntityProvider: Streaming read operations
    - WritableEntityProvider: Batch write operations
    - StreamWritableEntityProvider: Streaming write operations

    Also maintains backward compatibility with legacy EntityProvider interface.

    Provider configuration options (via entity tags with 'provider.' prefix):
    - provider.path: Override table path (optional, defaults to EntityPathLocator)
    - provider.table_name: Override table name (optional, defaults to EntityNameMapper)
    - provider.access_mode: Override access mode (optional, values: catalog, storage)

    Example entity definition with tag-based configuration:
    ```python
    @DataEntities.entity(
        entityid="sales.transactions",
        name="transactions",
        partition_columns=["date"],
        merge_columns=["transaction_id"],
        tags={
            "provider_type": "delta",
            "provider.path": "Tables/custom/sales_transactions",
            "provider.access_mode": "storage"
        },
        schema=transactions_schema,  # a pyspark StructType (or None)
    )
    ```

    Note: Tag-based overrides take precedence over injected services (EntityPathLocator,
    EntityNameMapper). This enables flexible per-entity configuration via YAML.
    """

    @inject
    def __init__(
        self,
        config: ConfigService,
        entity_name_mapper: EntityNameMapper,
        path_locator: EntityPathLocator,
        tp: PythonLoggerProvider,
        signal_provider: SignalProvider = None,
    ):
        self._init_signal_emitter(signal_provider)
        self.config = config
        self.epl = path_locator
        self.enm = entity_name_mapper
        self.access_mode = self.config.get("kindling.delta.access_mode") or "catalog"
        self.spark = get_or_create_spark_session()
        self.logger = tp.get_logger("DeltaEntityProvider")

    def _is_for_name_mode(self, access_mode: str) -> bool:
        return str(access_mode or "").lower() == "catalog"

    def _is_for_path_mode(self, access_mode: str) -> bool:
        return str(access_mode or "").lower() == "storage"

    def _is_read_only(self, entity) -> bool:
        """True when the entity is tagged read_only: writes are blocked and
        ensure only registers the table (never creates or owns the data)."""
        return str((entity.tags or {}).get("read_only", "")).strip().lower() == "true"

    def _read_only_on_path_conflict(self, entity) -> str:
        """Conflict policy for a read_only entity's catalog registration:
        'error' (default) or 'reregister'."""
        return str((entity.tags or {}).get("read_only.on_path_conflict", "error")).strip().lower()

    def _get_cluster_columns(self, entity) -> list[str]:
        cols = getattr(entity, "cluster_columns", None)
        if cols is None:
            return []
        if isinstance(cols, str):
            return [cols]
        try:
            return list(cols)
        except Exception:
            return []

    def _is_auto_clustering_requested(self, cluster_cols: list[str]) -> bool:
        return len(cluster_cols) == 1 and str(cluster_cols[0]).strip().lower() == "auto"

    def _should_partition_files(self, entity) -> bool:
        """True when we should physically partition data files by partition_columns."""
        cluster_cols = self._get_cluster_columns(entity)
        if cluster_cols:
            if getattr(entity, "partition_columns", None):
                self.logger.warning(
                    f"Entity '{getattr(entity, 'entityid', entity)}' specifies both partition_columns "
                    f"and cluster_columns. Preferring cluster_columns and skipping partitionBy."
                )
            return False
        return bool(getattr(entity, "partition_columns", None))

    def _ensure_clustering(self, entity, table_ref: DeltaTableReference) -> None:
        """Best-effort: apply CLUSTER BY when supported by the engine.

        This is state-aware when DESCRIBE DETAIL exposes clusteringColumns; in that
        case we only run ALTER TABLE when the desired columns differ.
        """
        cluster_cols = self._get_cluster_columns(entity)
        if not cluster_cols:
            return

        auto_requested = self._is_auto_clustering_requested(cluster_cols)
        if any(str(c).strip().lower() == "auto" for c in cluster_cols) and not auto_requested:
            raise ValueError(
                f"Entity '{getattr(entity, 'entityid', entity)}' uses cluster_columns containing 'auto' "
                "alongside other columns. Use exactly ['auto'] (or 'auto') to request auto clustering."
            )

        if (
            auto_requested
            and get_feature_bool(self.config, "delta.auto_clustering", default=False) is not True
        ):
            raise ValueError(
                "Auto clustering was requested (cluster_columns='auto'), but the feature flag "
                "`kindling.features.delta.auto_clustering` (or computed "
                "`kindling.runtime.features.delta.auto_clustering`) is not enabled for this runtime."
            )

        if get_feature_bool(self.config, "delta.cluster_by", default=True) is False:
            self.logger.debug("Skipping CLUSTER BY: feature flag delta.cluster_by is false")
            return

        # Choose the correct ALTER TABLE target.
        #
        # For storage mode, we must reference the path-based Delta identifier
        # (delta.`abfss://...`) because the table may not be registered in the catalog.
        # For catalog mode, use the catalog name.
        target = None
        if self._is_for_path_mode(table_ref.access_mode):
            if table_ref.table_path:
                escaped = table_ref.table_path.replace("`", "``")
                target = f"delta.`{escaped}`"
        elif self._is_for_name_mode(table_ref.access_mode):
            if table_ref.table_name:
                try:
                    target = self._quote_table_identifier(table_ref.table_name)
                except Exception:
                    target = table_ref.table_name

        if not target:
            self.logger.warning(
                f"Unable to apply clustering for entity '{getattr(entity, 'entityid', entity)}': "
                "no table_name or table_path available."
            )
            return

        # If the engine reports current clustering, avoid redundant ALTER.
        # For auto clustering we can't reliably compare engine-chosen columns, so always apply.
        current = None if auto_requested else self._get_current_clustering_columns(table_ref)
        desired = [str(c) for c in cluster_cols]
        if current is not None:
            cur_norm = [c.lower() for c in current]
            des_norm = [c.lower() for c in desired]
            if set(cur_norm) == set(des_norm):
                return

        if auto_requested and self._is_for_path_mode(table_ref.access_mode):
            raise ValueError(
                "Auto clustering requires a catalog table target (catalog). "
                f"Entity '{getattr(entity, 'entityid', entity)}' is configured for storage."
            )

        try:
            if auto_requested:
                self.spark.sql(f"ALTER TABLE {target} CLUSTER BY AUTO")
            else:
                cols_sql = ", ".join([f"`{c.replace('`', '``')}`" for c in cluster_cols])
                self.spark.sql(f"ALTER TABLE {target} CLUSTER BY ({cols_sql})")
        except Exception as e:
            # If we hit a parser error, persist a computed runtime feature so future
            # ensures don't keep retrying in this process.
            msg = str(e).lower()
            if "parseexception" in msg or ("mismatched input" in msg and "cluster" in msg):
                try:
                    set_runtime_feature(self.config, "delta.cluster_by", False)
                except Exception:
                    pass
            # Non-fatal: clustering support varies by platform/engine.
            self.logger.warning(
                f"Unable to apply CLUSTER BY for target '{target}' (columns={cluster_cols}): {e}"
            )

    def _extract_detail_field(self, row, field_name: str):
        if row is None:
            return None
        try:
            d = row.asDict(recursive=True)
        except Exception:
            try:
                d = dict(row)
            except Exception:
                d = {}

        for k, v in d.items():
            if str(k).lower() == str(field_name).lower():
                return v
        return None

    def _get_current_clustering_columns(self, table_ref: DeltaTableReference):
        """Return current clustering columns if reported by DESCRIBE DETAIL, else None."""
        try:
            row = None
            # Mirror the target selection logic from _ensure_clustering.
            if self._is_for_path_mode(table_ref.access_mode):
                if not table_ref.table_path:
                    return None
                escaped = table_ref.table_path.replace("`", "``")
                row = self.spark.sql(f"DESCRIBE DETAIL delta.`{escaped}`").first()
            elif self._is_for_name_mode(table_ref.access_mode):
                if not table_ref.table_name:
                    return None
                quoted = self._quote_table_identifier(table_ref.table_name)
                row = self.spark.sql(f"DESCRIBE DETAIL {quoted}").first()
            else:
                return None

            # Record whether DESCRIBE DETAIL exposes the clusteringColumns field.
            try:
                d = row.asDict(recursive=True)
            except Exception:
                try:
                    d = dict(row)
                except Exception:
                    d = {}

            keys = {str(k).lower() for k in d.keys()}
            if "clusteringcolumns" in keys:
                try:
                    set_runtime_feature(
                        self.config, "delta.describe_detail.has_clustering_columns", True
                    )
                except Exception:
                    pass
            else:
                try:
                    set_runtime_feature(
                        self.config, "delta.describe_detail.has_clustering_columns", False
                    )
                except Exception:
                    pass

            val = self._extract_detail_field(row, "clusteringColumns")
            if val is None:
                return None
            # Databricks returns array<string>. Be liberal.
            if isinstance(val, list):
                out = []
                for item in val:
                    if item is None:
                        continue
                    if isinstance(item, str):
                        out.append(item)
                        continue
                    if isinstance(item, dict) and "name" in item:
                        out.append(str(item["name"]))
                        continue
                    out.append(str(item))
                return out
            if isinstance(val, str):
                return [val]
            return None
        except Exception:
            return None

    def _get_table_reference(self, entity) -> DeltaTableReference:
        """
            Create table reference for entity.

            Supports both tag-based and service-based configuration:
            - provider.path: Override table path (optional)
            - provider.table_name: Override table name (optional)
        - provider.access_mode: Override access mode (optional, values: catalog, storage)

            Falls back to injected services (EntityPathLocator, EntityNameMapper) if tags not provided.
        """
        # Get tag-based configuration
        config = self._get_provider_config(entity)

        table_name = config.get("table_name") or self.enm.get_table_name(entity)

        # Check for access_mode override in tags
        access_mode = config.get("access_mode")
        if access_mode:
            # Validate the access mode value
            valid_modes = ["catalog", "storage"]
            if access_mode not in valid_modes:
                self.logger.warning(
                    f"Invalid provider.access_mode '{access_mode}' in tags for entity '{entity.entityid}'. "
                    f"Valid values: {valid_modes}. Using config default: {self.access_mode}"
                )
                access_mode = self.access_mode
        else:
            access_mode = self.access_mode

        # Use tag override path if provided. Otherwise try locator, but allow
        # path-less table bootstrap for name-oriented modes.
        table_path = config.get("path")
        if not table_path:
            try:
                table_path = self.epl.get_table_path(entity)
            except Exception as path_error:
                if self._is_for_name_mode(access_mode):
                    self.logger.debug(
                        f"Path lookup unavailable for {table_name}; proceeding with name-based bootstrap: {path_error}"
                    )
                    table_path = None
                else:
                    raise

        return DeltaTableReference(
            table_name=table_name,
            table_path=table_path,
            access_mode=access_mode,
        )

    def _quote_table_identifier(self, table_name: str) -> str:
        parts = [part.strip() for part in table_name.split(".") if part.strip()]
        if not parts:
            raise ValueError("Table name cannot be empty")
        return ".".join([f"`{part.replace('`', '``')}`" for part in parts])

    def _ensure_configured_table_schema_exists(self) -> None:
        """Best-effort: ensure the configured table schema/database exists.

        This is primarily useful for Synapse-style name-based table creation where
        `saveAsTable()` fails with SCHEMA_NOT_FOUND unless the schema exists and
        has a LOCATION configured.

        No-op unless:
        - `kindling.storage.table_schema` is set
        - `kindling.storage.table_schema_location` is set
        """
        raw_catalog = self.config.get("kindling.storage.table_catalog")
        raw_schema = self.config.get("kindling.storage.table_schema")
        raw_location = self.config.get("kindling.storage.table_schema_location")

        catalog = raw_catalog.strip() if isinstance(raw_catalog, str) else None
        schema = raw_schema.strip() if isinstance(raw_schema, str) else None
        location = raw_location.strip() if isinstance(raw_location, str) else None

        catalog = catalog or None
        schema = schema or None
        location = location or None
        if schema and schema.lower() in {"auto", "none", "null"}:
            schema = None
        if location and location.lower() in {"auto", "none", "null"}:
            location = None
        if catalog and catalog.lower() in {"auto", "none", "null"}:
            catalog = None
        if not schema or not location:
            return

        ident = f"{catalog}.{schema}" if catalog else schema
        quoted_ident = self._quote_table_identifier(ident)
        escaped_loc = location.replace("'", "''")

        # Prefer CREATE SCHEMA (Spark SQL), fall back to CREATE DATABASE for older engines.
        try:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {quoted_ident} LOCATION '{escaped_loc}'")
        except Exception:
            try:
                self.spark.sql(
                    f"CREATE DATABASE IF NOT EXISTS {quoted_ident} LOCATION '{escaped_loc}'"
                )
            except Exception as e:
                # Best-effort: don't fail the caller; downstream writes will raise a clear error.
                self.logger.warning(
                    f"Unable to auto-create schema '{ident}' at location '{location}': {e}"
                )

    def _resolve_catalog_table_location(self, table_name: str) -> Optional[str]:
        try:
            quoted = self._quote_table_identifier(table_name)
            row = self.spark.sql(f"DESCRIBE DETAIL {quoted}").select("location").first()
            if row is None:
                return None
            try:
                return row["location"]
            except Exception:
                return getattr(row, "location", None)
        except Exception:
            return None

    def _create_managed_table(self, entity, table_ref: DeltaTableReference):
        """Create a managed Delta table by name (catalog decides location)."""
        if not table_ref.table_name:
            raise ValueError(
                f"Table name is required for managed table creation: {entity.entityid}"
            )

        # Ensure schema exists when a schema LOCATION is configured (Synapse convention).
        self._ensure_configured_table_schema_exists()

        # Prefer bootstrapping managed tables through the standard Delta writer when
        # a schema is available. Fabric in particular can materialize a non-Delta
        # catalog entry from the builder path, which later causes append/saveAsTable
        # to fail with DELTA_MISSING_DELTA_TABLE.
        if entity.schema:
            schema_struct = self._augment_entity_schema(entity)

            # Prefer Delta table builder for managed tables when clustering is requested.
            # Some engines require clustering to be enabled at create time and reject
            # ALTER TABLE ... CLUSTER BY on an already-created non-clustered table.
            cluster_cols = self._get_cluster_columns(entity)
            if (
                cluster_cols
                and not self._is_auto_clustering_requested(cluster_cols)
                and get_feature_bool(self.config, "delta.cluster_by", default=True) is not False
            ):
                try:
                    dt = (
                        DeltaTable.createIfNotExists(self.spark)
                        .tableName(table_ref.table_name)
                        .property("delta.enableChangeDataFeed", "true")
                    )
                    dt = dt.addColumns(schema_struct)
                    dt = dt.clusterBy(*cluster_cols)
                    if self._should_partition_files(entity):
                        dt = dt.partitionedBy(*entity.partition_columns)
                    dt.execute()
                    table_ref.table_path = self._resolve_catalog_table_location(
                        table_ref.table_name
                    )
                    return
                except Exception as e:
                    self.logger.warning(
                        "Unable to create managed Delta table via DeltaTable builder with clustering "
                        f"for '{table_ref.table_name}' (columns={cluster_cols}); falling back to dataframe bootstrap: {e}"
                    )

            empty_df = self.spark.createDataFrame([], schema=schema_struct)
            writer = (
                empty_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .option("delta.enableChangeDataFeed", "true")
            )
            if self._should_partition_files(entity):
                writer = writer.partitionBy(*entity.partition_columns)
            writer.saveAsTable(table_ref.table_name)

            # Best-effort: persist desired table properties after creation.
            try:
                quoted = self._quote_table_identifier(table_ref.table_name)
                self.spark.sql(
                    f"ALTER TABLE {quoted} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
                )
            except Exception as e:
                self.logger.warning(
                    f"Unable to set delta.enableChangeDataFeed for '{table_ref.table_name}': {e}"
                )
        else:
            # A zero-column Delta table is a trap, not a bootstrap: it reads
            # as "exists" to every existence check, sending retries down the
            # merge path where the merge condition fails on key columns that
            # don't exist. Mirror the physical-table path and refuse.
            raise ValueError(
                f"Cannot create managed Delta table '{table_ref.table_name}' without "
                f"schema for entity '{entity.entityid}'. Provide entity.schema, or "
                "create the table once via an append/write path first (a merge "
                "cannot create a missing table)."
            )
        table_ref.table_path = self._resolve_catalog_table_location(table_ref.table_name)

    def _ensure_schema_applied(self, entity, table_ref: DeltaTableReference):
        """Check if table has schema, apply if missing"""
        try:
            # Read existing table to check schema
            if self._is_for_name_mode(table_ref.access_mode):
                existing_df = self.spark.read.table(table_ref.table_name)
            elif table_ref.table_path:
                existing_df = self.spark.read.format("delta").load(table_ref.table_path)
            else:
                existing_df = self.spark.read.table(table_ref.table_name)
            existing_fields = existing_df.schema.fields

            # If table has no columns, write empty df with schema
            if len(existing_fields) == 0:
                self.logger.warning(
                    f"Table {table_ref.table_name} exists but has no schema, applying schema from entity definition"
                )

                from pyspark.sql.types import StructType

                empty_df = self.spark.createDataFrame([], schema=StructType(entity.schema))

                # Write with mergeSchema to add columns
                writer = empty_df.write.format("delta").mode("append").option("mergeSchema", "true")
                if self._is_for_name_mode(table_ref.access_mode):
                    writer.saveAsTable(table_ref.table_name)
                elif table_ref.table_path:
                    writer.save(table_ref.table_path)
                else:
                    writer.saveAsTable(table_ref.table_name)

                self.logger.info(f"Schema applied to {table_ref.table_name}")
            else:
                self.logger.info(
                    f"Table {table_ref.table_name} already has schema with {len(existing_fields)} columns"
                )

        except Exception as e:
            self.logger.error(f"Failed to check/apply schema for {table_ref.table_name}: {e}")
            raise

    def _check_table_exists(self, table_ref: DeltaTableReference) -> bool:
        """Enhanced existence check that works with both modes"""
        # FOR_NAME mode: DeltaTable.forName()/get_delta_table() cannot be used
        # to test existence. On a Spark-Connect-backed session it builds an
        # unresolved relation client-side without validating against the
        # catalog, so it returns successfully even when the table doesn't
        # exist yet -- the DELTA_MISSING_DELTA_TABLE error only surfaces
        # later, when the relation is actually executed (e.g. mid-merge),
        # by which point ensure_entity_table() has already been skipped.
        # spark.catalog.tableExists() is an eager catalog metadata RPC on
        # both classic and Spark Connect sessions, so use that instead.
        if self._is_for_name_mode(table_ref.access_mode):
            try:
                return bool(self.spark.catalog.tableExists(table_ref.table_name))
            except Exception as e:
                self.logger.debug(f"catalog.tableExists failed: {e}")
                return False

        # FOR_PATH mode: check if path has Delta files.
        # DeltaTable.forPath()/DataFrameReader.load() build a lazy,
        # unresolved relation client-side on a Spark-Connect-backed session
        # and do NOT validate the path against storage -- both calls can
        # return successfully for a path that does not exist yet. The
        # PATH_NOT_FOUND/AnalysisException only surfaces later, when
        # something forces schema resolution (e.g. MigrationPlanner's
        # `.schema` access), by which point this check has already
        # (incorrectly) reported "exists" and the caller has skipped table
        # creation / gone down the wrong branch. Forcing `.schema` here
        # triggers the same eager ANALYZE RPC on both classic and Spark
        # Connect sessions, so a missing path reliably raises inside this
        # try/except instead of escaping uncaught from a later caller.
        if not table_ref.table_path:
            return False
        try:
            self.spark.read.format("delta").load(table_ref.table_path).schema
            return True
        except Exception as e:
            self.logger.debug(f"Path check failed: {e}")
            return False

    def _ensure_table_exists(self, entity, table_ref: DeltaTableReference):
        """Ensure table exists, create if needed"""

        if self._is_read_only(entity):
            self._ensure_external_registration(entity, table_ref)
            return

        if self._is_for_name_mode(table_ref.access_mode):
            catalog_exists = self._check_catalog_table_exists(table_ref)

            if not catalog_exists:
                self.logger.info(f"Creating managed table by name: {table_ref.table_name}")
                self._create_managed_table(entity, table_ref)

            if entity.schema:
                self._ensure_schema_applied(entity, table_ref)

            if not table_ref.table_path:
                table_ref.table_path = self._resolve_catalog_table_location(table_ref.table_name)

            self._ensure_clustering(entity, table_ref)
            return

        if not table_ref.table_path:
            raise ValueError(f"Table path is None for entity {entity.name}")

        # Check what exists
        physical_exists = self._check_physical_table_exists(table_ref)
        catalog_exists = self._check_catalog_table_exists(table_ref)

        self.logger.info(
            f"Table status for {table_ref.table_name}: physical={physical_exists}, catalog={catalog_exists}"
        )

        if physical_exists and catalog_exists:
            self.logger.info(f"Table {table_ref.table_name} already exists (physical and catalog)")
            if entity.schema:
                self._ensure_schema_applied(entity, table_ref)
            else:
                self.logger.info(
                    f"Table {table_ref.table_name} already exists (physical and catalog)"
                )
            self._ensure_clustering(entity, table_ref)
            return

        if not physical_exists:
            self.logger.info(f"Creating physical table at {table_ref.table_path}")
            self._create_physical_table(entity, table_ref)

        if not catalog_exists and table_ref.table_name:
            self._attempt_catalog_registration(table_ref)

        self._ensure_clustering(entity, table_ref)

    def _check_physical_table_exists(self, table_ref: DeltaTableReference) -> bool:
        """Check if physical Delta files exist at the path.

        Mirrors the FOR_PATH branch of ``_check_table_exists``: on a
        Spark-Connect-backed session, ``spark.read.format("delta").load(path)``
        builds a lazy, unresolved relation client-side and does not validate
        the path against storage -- it returns successfully even for a path
        that has no Delta table yet. ``_ensure_table_exists`` (the caller)
        would then treat a brand-new entity as already existing and skip
        ``_create_physical_table``, so a later DESCRIBE DETAIL fails with
        DELTA_MISSING_DELTA_TABLE. Forcing ``.schema`` triggers the same
        eager ANALYZE RPC on both classic and Spark Connect sessions, so a
        missing path is reliably reported as not-existing here instead.
        """
        if not table_ref.table_path:
            return False
        try:
            self.spark.read.format("delta").load(table_ref.table_path).schema
            return True
        except Exception as e:
            self.logger.debug(f"Physical table check failed: {e}")
            return False

    def _check_catalog_table_exists(self, table_ref: DeltaTableReference) -> bool:
        """Check if table is registered in catalog"""
        if not table_ref.table_name:
            return False

        try:
            # spark.catalog.tableExists() is an eager catalog metadata RPC on
            # both classic and Spark Connect sessions -- see _check_table_exists
            # for why a lazily-constructed DataFrame/DeltaTable handle can't be
            # trusted for this check under Spark Connect.
            return bool(self.spark.catalog.tableExists(table_ref.table_name))
        except Exception as e:
            self.logger.debug(f"Catalog table check failed: {e}")
            return False

    def _create_physical_table(self, entity, table_ref: DeltaTableReference):
        """Create physical Delta table files - no catalog interaction"""
        if not table_ref.table_path:
            raise ValueError(f"Cannot create physical table without table path: {entity.entityid}")
        try:
            self.logger.debug(f"Creating physical Delta table at {table_ref.table_path}")
            # Avoid metastore/catalog DDL entirely for FOR_PATH mode.
            # Creating the Delta log by writing an empty dataframe is the most
            # portable approach across Fabric/Synapse/Databricks.
            if not entity.schema:
                # A Delta table can't be bootstrapped without a schema. If the caller
                # wants to ensure storage destinations, they must provide schema;
                # otherwise rely on the first write (which has a schema) to create it.
                raise ValueError(
                    f"Cannot create physical Delta table at '{table_ref.table_path}' without schema "
                    f"for entity '{entity.entityid}'. Provide entity.schema or skip ensure."
                )

            schema = self._augment_entity_schema(entity)

            # Prefer Delta's table builder API when clustering is requested. Some engines
            # (Synapse in particular) reject `ALTER TABLE ... CLUSTER BY` unless the table
            # was created with clustering enabled.
            cluster_cols = self._get_cluster_columns(entity)
            if (
                cluster_cols
                and not self._is_auto_clustering_requested(cluster_cols)
                and get_feature_bool(self.config, "delta.cluster_by", default=True) is not False
            ):
                try:
                    dt = (
                        DeltaTable.createIfNotExists(self.spark)
                        .location(table_ref.table_path)
                        .property("delta.enableChangeDataFeed", "true")
                    )
                    dt = dt.addColumns(schema)
                    dt = dt.clusterBy(*cluster_cols)
                    # If the user provided partition_columns too, _should_partition_files() will return False.
                    if self._should_partition_files(entity):
                        dt = dt.partitionedBy(*entity.partition_columns)
                    dt.execute()
                    self.logger.info(
                        f"Successfully created physical Delta table at {table_ref.table_path} (clustered={cluster_cols})"
                    )
                    return
                except Exception as e:
                    self.logger.warning(
                        "Unable to create physical Delta table via DeltaTable builder with clustering "
                        f"at '{table_ref.table_path}' (columns={cluster_cols}); falling back to dataframe bootstrap: {e}"
                    )

            empty_df = self.spark.createDataFrame([], schema=schema)
            writer = (
                empty_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
            )
            # Keep behavior aligned with DeltaTable.create*() path: set CDF table property when possible.
            writer = writer.option("delta.enableChangeDataFeed", "true")
            if self._should_partition_files(entity):
                writer = writer.partitionBy(*entity.partition_columns)
            writer.save(table_ref.table_path)

            # Best-effort: ensure the table property is persisted even if the writer option is ignored.
            try:
                escaped = table_ref.table_path.replace("`", "``")
                self.spark.sql(
                    f"ALTER TABLE delta.`{escaped}` SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
                )
            except Exception as e:
                self.logger.warning(
                    f"Unable to set delta.enableChangeDataFeed for path '{table_ref.table_path}': {e}"
                )

            # Best-effort clustering for path-based tables (engine support varies).
            self._ensure_clustering(entity, table_ref)

            self.logger.info(f"Successfully created physical Delta table at {table_ref.table_path}")

        except Exception as e:
            self.logger.error(
                f"Failed to create physical Delta table at {table_ref.table_path}: {e}"
            )
            raise

    def _attempt_catalog_registration(self, table_ref: DeltaTableReference):
        """
        Attempt to register table in catalog - this is best-effort and won't fail the operation.
        Catalog registration can fail if the database has no location configured in Hive metastore.

        FOR_PATH mode: This is completely optional
        FOR_NAME mode: Logs an error but doesn't fail since table still works via path
        """
        # Skip catalog registration entirely for FOR_PATH mode
        if self._is_for_path_mode(table_ref.access_mode):
            self.logger.debug(f"Skipping catalog registration for FOR_PATH mode")
            return

        if not table_ref.table_path:
            self.logger.debug(
                f"Skipping explicit LOCATION registration for {table_ref.table_name}: path unavailable"
            )
            return

        try:
            self.logger.info(f"Attempting to register table {table_ref.table_name} in catalog")

            # Try to register using SQL
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_ref.table_name}
                USING DELTA
                LOCATION '{table_ref.table_path}'
            """)

            self.logger.info(f"Successfully registered {table_ref.table_name} in catalog")

        except Exception as e:
            error_msg = str(e)

            if "null path" in error_msg.lower() or "hiveexception" in error_msg.lower():
                # This is the known Hive metastore configuration issue
                database = (
                    table_ref.table_name.split(".")[0] if "." in table_ref.table_name else "unknown"
                )
                self.logger.error(
                    f"Cannot register table {table_ref.table_name} in catalog - database '{database}' has no location in Hive metastore. "
                    f"The table is still accessible via path: {table_ref.table_path}. "
                    f"To fix: Switch to storage access mode (kindling.delta.access_mode='storage') "
                    f"or recreate database with: CREATE DATABASE {database} LOCATION 'abfss://...';"
                )
            else:
                # Some other error
                self.logger.error(
                    f"Could not register table {table_ref.table_name} in catalog: {e}"
                )

            # For FOR_NAME mode, this is a problem but don't fail - table still works via path
            if self._is_for_name_mode(table_ref.access_mode):
                self.logger.warning(
                    f"FOR_NAME mode requested but catalog registration failed. Table will work via path access only."
                )

    def _ensure_external_registration(self, entity, table_ref: DeltaTableReference) -> None:
        """Register (never create) a read_only entity's table so it can be read by name.

        Storage-mode entities have no catalog to register in — read freely, block writes.
        Catalog-mode entities are registered as external tables pointing at provider.path
        without Kindling ever taking ownership of the underlying data.
        """
        if self._is_for_path_mode(table_ref.access_mode):
            self.logger.debug(
                f"Skipping catalog registration for read_only entity '{entity.entityid}' in storage mode"
            )
            return

        if not table_ref.table_name:
            return

        if self._check_catalog_table_exists(table_ref):
            if not table_ref.table_path:
                return

            registered_path = self._resolve_catalog_table_location(table_ref.table_name)
            expected_path = table_ref.table_path.rstrip("/")
            if registered_path and registered_path.rstrip("/") != expected_path:
                if self._read_only_on_path_conflict(entity) == "reregister":
                    self.logger.warning(
                        f"Re-registering read_only entity '{entity.entityid}': catalog path "
                        f"'{registered_path}' differs from configured path '{table_ref.table_path}'"
                    )
                    self.spark.sql(f"DROP TABLE IF EXISTS {table_ref.table_name}")
                    self.spark.sql(f"""
                        CREATE TABLE IF NOT EXISTS {table_ref.table_name}
                        USING DELTA
                        LOCATION '{table_ref.table_path}'
                    """)
                else:
                    raise EntityPathConflictError(
                        entity.entityid, registered_path, table_ref.table_path
                    )
            return

        if not table_ref.table_path:
            self.logger.debug(
                f"Skipping external registration for read_only entity '{entity.entityid}': path unavailable"
            )
            return

        self.logger.info(
            f"Registering read_only entity '{entity.entityid}' as external table "
            f"{table_ref.table_name} at {table_ref.table_path}"
        )
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {table_ref.table_name}
            USING DELTA
            LOCATION '{table_ref.table_path}'
        """)

    def _read_delta_table(
        self,
        table_ref: DeltaTableReference,
        since_version: Optional[int] = None,
        end_version: Optional[int] = None,
    ) -> DataFrame:
        """Read Delta table with optional change feed"""
        self.logger.debug(f"Reading Delta Table - {table_ref.table_name} version: {since_version}")

        if since_version is not None:
            self.logger.debug(
                f"Reading change feed for versions: {since_version}..{end_version or 'latest'}"
            )
            reader = (
                self.spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", since_version)
            )
            if end_version is not None:
                # Bound the slice so lazily-executed reads cover exactly the
                # versions the caller's watermark will record, even if more
                # commits land before an action runs the plan.
                reader = reader.option("endingVersion", end_version)
            if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
                # load() expects a filesystem path; catalog tables read by name.
                return reader.table(table_ref.table_name)
            return reader.load(table_ref.get_read_path())
        else:
            # Use spark.read.table for catalog-managed tables rather than DeltaTable.forName,
            # which can fail on Databricks UC for unqualified 1-part names due to catalog
            # resolution inconsistencies between the Delta client and the UC SQL engine.
            if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
                return self.spark.read.table(table_ref.table_name)
            dt = table_ref.get_delta_table()
            self.logger.debug(f"Reading full table for {table_ref.table_name}")
            return dt.toDF()

    def _write_to_delta_table(self, df: DataFrame, entity, table_ref: DeltaTableReference):
        """Write DataFrame to Delta table"""
        df_writer = (
            df.write.format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .option("mergeSchema", "true")
        )
        wrote_managed_by_name = False

        if self._should_partition_files(entity):
            df_writer = df_writer.partitionBy(*entity.partition_columns)

        # Keep catalog semantics table-oriented even when catalog location is known.
        if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
            self._ensure_configured_table_schema_exists()
            df_writer.mode("append").saveAsTable(table_ref.table_name)
            wrote_managed_by_name = True
            table_ref.table_path = self._resolve_catalog_table_location(table_ref.table_name)
        elif table_ref.table_path:
            df_writer = df_writer.option("path", table_ref.table_path)
            df_writer.mode("append").save()
        else:
            raise ValueError(
                f"Cannot write entity '{entity.entityid}' without table path in access mode '{table_ref.access_mode}'"
            )

        # Register table if using named access
        if (
            table_ref.table_path
            and self._is_for_name_mode(table_ref.access_mode)
            and table_ref.table_name
            and not wrote_managed_by_name
        ):
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {table_ref.table_name}
                USING DELTA
                LOCATION '{table_ref.table_path}'
            """)

    def _ensure_destination_for_write(self, entity, table_ref: DeltaTableReference) -> None:
        """Best-effort ensure before batch writes so entity metadata can prepare the table."""
        ensure_on_write = self.config.get("kindling.delta.ensure_on_write")
        if ensure_on_write is not None and str(ensure_on_write).strip().lower() in {
            "false",
            "0",
            "no",
            "off",
        }:
            self.logger.debug(
                "Skipping explicit ensure before write: kindling.delta.ensure_on_write is false"
            )
            return

        # Ensure only when there is a schema to ensure FROM. A schema-less
        # entity has nothing to pre-create with: catalog mode used to plant a
        # zero-column Delta table here (a trap — a crash before the data
        # write leaves it behind, and the retry's merge path then fails on
        # missing key columns), while storage mode already skipped. The
        # imminent write carries a schema; let it create the table.
        if not entity.schema:
            self.logger.debug(
                f"Skipping explicit ensure for entity '{entity.entityid}': no "
                "entity.schema is defined; falling back to write-driven creation."
            )
            return

        self._ensure_table_exists(entity, table_ref)
        self._ensure_surrogate_encoding(entity, table_ref)

    def _merge_to_delta_table(self, df: DataFrame, entity, table_ref: DeltaTableReference):
        """Merge DataFrame to existing Delta table"""
        self._enforce_schema_drift_policy(df, entity, table_ref)
        scd_config = scd_config_from_tags(entity)
        strategy_name = _resolve_merge_strategy_name(scd_config, entity)
        strategy = DeltaMergeStrategies.get(strategy_name)
        merge_condition = self._build_merge_condition("old", "new", entity.merge_columns)
        strategy.apply(table_ref.get_delta_table(), df, entity, merge_condition)

    def _augment_schema_for_scd2(self, schema: StructType, cfg: SCDConfig) -> StructType:
        """Add SCD2 temporal columns to a schema when SCD2 is enabled."""
        return augment_schema_for_scd2(schema, cfg)

    def _augment_entity_schema(self, entity) -> StructType:
        """The table schema to create (see ``entity_table_schema``)."""
        return entity_table_schema(entity)

    def _delta_sql_identifier(self, table_ref: DeltaTableReference) -> Optional[str]:
        if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
            return self._quote_table_identifier(table_ref.table_name)
        if table_ref.table_path:
            return f"delta.`{table_ref.table_path.replace('`', '``')}`"
        if table_ref.table_name:
            return self._quote_table_identifier(table_ref.table_name)
        return None

    def _ensure_surrogate_encoding(self, entity, table_ref: DeltaTableReference) -> None:
        """Record the surrogate key encoding as the table property
        ``kindling.surrogate.encoding``, so a future encoding is detected
        rather than silently mixed into a table of ``v1`` keys. A table that
        already records a different encoding fails."""
        cfg = surrogate_config_from_tags(entity)
        if not cfg.enabled or self._is_read_only(entity):
            return
        ident = self._delta_sql_identifier(table_ref)
        if ident is None:
            return
        try:
            rows = self.spark.sql(f"DESCRIBE DETAIL {ident}").select("properties").collect()
            properties = (rows[0]["properties"] if rows else None) or {}
        except Exception as e:
            # Best-effort, like the other table properties: an engine that
            # can't describe the table must not block the write.
            self.logger.warning(
                f"Unable to read table properties of {ident} to record the surrogate "
                f"key encoding: {e}"
            )
            return
        recorded = properties.get(_SURROGATE_ENCODING_PROPERTY)
        if recorded == cfg.encoding:
            return
        if recorded is not None:
            raise ValueError(
                f"Entity '{entity.entityid}': table {ident} records surrogate key "
                f"encoding '{recorded}' ({_SURROGATE_ENCODING_PROPERTY}), but the entity "
                f"declares '{cfg.encoding}'; one table must not mix key encodings"
            )
        try:
            self.spark.sql(
                f"ALTER TABLE {ident} SET TBLPROPERTIES "
                f"('{_SURROGATE_ENCODING_PROPERTY}' = '{cfg.encoding}')"
            )
        except Exception as e:
            self.logger.warning(f"Unable to set {_SURROGATE_ENCODING_PROPERTY} on {ident}: {e}")

    def _append_to_delta_table(self, df: DataFrame, entity, table_ref: DeltaTableReference):
        """Append DataFrame to existing Delta table"""
        self._enforce_schema_drift_policy(df, entity, table_ref)
        writer = df.write.format("delta").mode("append").option("mergeSchema", "true")

        if self._should_partition_files(entity):
            writer = writer.partitionBy(*entity.partition_columns)

        if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
            self._ensure_configured_table_schema_exists()
            writer.saveAsTable(table_ref.table_name)
            table_ref.table_path = self._resolve_catalog_table_location(table_ref.table_name)
        elif table_ref.table_path:
            writer.save(table_ref.table_path)
        else:
            raise ValueError(
                f"Cannot append entity '{entity.entityid}' without table path in access mode '{table_ref.access_mode}'"
            )

    def _enforce_schema_drift_policy(self, df: DataFrame, entity, table_ref) -> None:
        """Apply the entity's declared drift policy before touching the table.

        ``schema.drift`` values: ``evolve`` (default — additive evolution,
        no preflight, today's behavior), ``warn`` (log drift, proceed) and
        ``fail`` (raise SchemaDriftError before the write starts).

        Drift means columns the table does not have, or same-named columns
        whose types differ. Columns the table has but the DataFrame lacks
        are NOT drift: Delta fills them with NULL, and merge strategies add
        their own bookkeeping columns (SCD2 temporal columns) after this
        check runs.
        """
        policy = str((entity.tags or {}).get("schema.drift") or "").strip().lower() or "evolve"
        if policy == "evolve":
            return

        table_fields = {
            field.name: field.dataType.simpleString()
            for field in table_ref.get_delta_table().toDF().schema.fields
        }
        new_columns = []
        type_conflicts = []
        for field in df.schema.fields:
            table_type = table_fields.get(field.name)
            if table_type is None:
                new_columns.append(field.name)
            elif table_type != field.dataType.simpleString():
                type_conflicts.append((field.name, table_type, field.dataType.simpleString()))

        if not new_columns and not type_conflicts:
            return
        if policy == "fail":
            raise SchemaDriftError(entity.entityid, new_columns, type_conflicts)
        self.logger.warning(
            f"Schema drift writing entity '{entity.entityid}' "
            f"(schema.drift=warn): new columns {sorted(new_columns)}, type "
            f"conflicts {sorted(type_conflicts)}; proceeding with evolution"
        )

    def _get_table_version(self, table_ref: DeltaTableReference) -> int:
        """Get current version of Delta table"""
        if not self._check_table_exists(table_ref):
            return 0

        try:
            version = table_ref.get_delta_table().history(1).select("version").collect()[0][0]
            self.logger.debug(f"Retrieved table {table_ref.table_name} version: {version}")
            return version
        except Exception as e:
            # Version 0 doubles as "no table" upstream; an existing table
            # whose handle fails must be loud, not silently invisible.
            self.logger.warning(f"Version lookup failed for {table_ref.table_name}: {e}")
            return 0

    def _current_table_version(self, table_ref: DeltaTableReference) -> Optional[int]:
        """The table's latest version, or None when there is no table or the
        lookup fails (unlike ``_get_table_version``, never 0 as a stand-in)."""
        try:
            if not self._check_table_exists(table_ref):
                return None
            return int(table_ref.get_delta_table().history(1).select("version").collect()[0][0])
        except Exception as e:
            self.logger.warning(f"Version lookup failed for {table_ref.table_name}: {e}")
            return None

    def _build_merge_condition(self, alias1: str, alias2: str, cols: list[str]) -> str:
        """Build merge condition for Delta table operations"""
        return reduce(
            lambda expr, col: expr + f" and {alias1}.`{col}` = {alias2}.`{col}`",
            cols[1:],
            f"{alias1}.`{cols[0]}` = {alias2}.`{cols[0]}`",
        )

    def _transform_delta_feed_to_changes(
        self, change_feed_df: DataFrame, key_columns: list[str]
    ) -> DataFrame:
        """Transform change feed to latest changes per key.

        For append-only/keyless entities (``merge_columns=[]``), every
        non-delete row in the incremental CDF slice is a valid record --
        there is no business key to deduplicate by. ``Window.partitionBy()``
        with no columns collapses to a single global partition, so ranking
        would silently keep only one arbitrary row from the entire slice
        (and emit Spark's "No Partition Defined for Window operation"
        warning) -- so no window/row-number ranking is applied at all when
        ``key_columns`` is empty; every non-delete row passes through.
        """
        filtered_df = change_feed_df.filter(col("_change_type") != "delete").drop("_change_type")

        if not key_columns:
            return (
                filtered_df.transform(drop_if_exists, "SourceTimestamp")
                .withColumnRenamed("_commit_version", "SourceVersion")
                .withColumnRenamed("_commit_timestamp", "SourceTimestamp")
            )

        from pyspark.sql import Window
        from pyspark.sql.functions import row_number

        window_spec = Window.partitionBy(*key_columns).orderBy(
            col("_commit_version").desc(), col("_commit_timestamp").desc()
        )

        ranked_df = filtered_df.withColumn("row_num", row_number().over(window_spec))

        return (
            ranked_df.filter(col("row_num") == 1)
            .drop("row_num")
            .transform(drop_if_exists, "SourceTimestamp")
            .withColumnRenamed("_commit_version", "SourceVersion")
            .withColumnRenamed("_commit_timestamp", "SourceTimestamp")
        )

    # EntityProvider interface implementation with signals
    def ensure_entity_table(self, entity):
        """Ensure entity table exists"""
        start_time = time.time()
        config = self._get_provider_config(entity)

        self.emit(
            "entity.before_ensure_table",
            entity_id=entity.entityid,
            entity_name=entity.name,
            table_path=config.get("path"),
            table_name=config.get("table_name"),
        )

        try:
            table_ref = self._get_table_reference(entity)
            self._ensure_table_exists(entity, table_ref)
            self._ensure_surrogate_encoding(entity, table_ref)
            duration = time.time() - start_time

            self.emit(
                "entity.after_ensure_table",
                entity_id=entity.entityid,
                entity_name=entity.name,
                table_path=table_ref.table_path,
                table_name=table_ref.table_name,
                duration_seconds=duration,
            )
        except Exception as e:
            duration = time.time() - start_time
            self.emit(
                "entity.ensure_failed",
                entity_id=entity.entityid,
                entity_name=entity.name,
                table_path=config.get("path"),
                table_name=config.get("table_name"),
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=duration,
            )
            raise

    def ensure_destination(self, entity_metadata: EntityMetadata) -> None:
        # Surrogate key generator names resolve here: after bootstrap has
        # imported every module, before any data moves (a typo fails fast,
        # listing the registered generators).
        from kindling.surrogate_keys import resolve_surrogate_keys

        resolve_surrogate_keys(entity_metadata)
        # Delta destinations are tables/paths; reuse the existing ensure hook.
        # Schema-less writable entities skip here for the same reason as
        # _ensure_destination_for_write: there is nothing to pre-create with,
        # and the first (micro-)batch carries the schema that creates the
        # table. Read-only entities still ensure — that path only registers
        # an existing external table, never creates one.
        if not entity_metadata.schema and not self._is_read_only(entity_metadata):
            # Fail fast for merge-family sinks: a merge cannot create a
            # missing table, so a schema-less merge/insert stream would
            # otherwise die on its first micro-batch instead of at query
            # start.
            write_mode = str((entity_metadata.tags or {}).get("write.mode") or "").strip().lower()
            wants_merge = write_mode in ("merge", "insert") or (
                not write_mode and getattr(entity_metadata, "merge_columns", None)
            )
            if wants_merge and not self.check_entity_exists(entity_metadata):
                raise ValueError(
                    f"Entity '{entity_metadata.entityid}' is a schema-less merge sink "
                    "and its table does not exist — a merge cannot create it. "
                    "Provide entity.schema, or create the table once via an "
                    "append/write before streaming."
                )
            self.logger.debug(
                f"Skipping destination ensure for entity '{entity_metadata.entityid}': "
                "no entity.schema is defined; the first write creates the table."
            )
            return
        self.ensure_entity_table(entity_metadata)

    def check_entity_exists(self, entity) -> bool:
        """Check if entity table exists"""
        table_ref = self._get_table_reference(entity)
        return self._check_table_exists(table_ref)

    def append_as_stream(self, df, entity, checkpointLocation, format=None, options=None):
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)

        epl = GlobalInjector.get(EntityPathLocator)
        streamFormat = format or "delta"

        return (
            df.writeStream.outputMode("append")
            .format(streamFormat)
            .option("mergeSchema", "true")
            .option("checkpointLocation", checkpointLocation)
        )

    def merge_as_stream(self, df, entity, checkpoint_location, options=None):
        """Merge a streaming DataFrame into the entity via foreachBatch.

        Each micro-batch applies the same SCD1/SCD2 merge semantics as the
        batch path (``merge_to_entity``), but does *not* go through
        ``merge_to_entity`` itself, and does not emit its per-merge signals
        -- see ``DeltaBatchMerge`` for why. Micro-batch replay after a
        failure is safe because the merge is idempotent by business key.

        The merge contract is one row per business key per merge (Delta
        rejects multiple source rows matching one target row). A streaming
        micro-batch of change events can carry several rows per key, so
        when the entity declares ``scd.sequence_by`` each micro-batch is
        collapsed to the latest row per key by sequence — the same
        latest-change-per-key convention the batch incremental path applies
        (``_transform_delta_feed_to_changes``). Without ``sequence_by``
        there is no ordering authority, and the one-row-per-key contract is
        the source's to uphold.
        """
        options = options or {}
        # The private resolver, not the public (traced) one: this call is
        # already inside merge_as_stream's span.
        merge_batch = self._prepare_batch_merge(entity, stream_df=df)

        def _merge_batch(batch_df, batch_id):
            # Captures only `merge_batch`, a DeltaBatchMerge of plain,
            # picklable values. Must not reference `self`, `GlobalInjector`
            # or any DI-resolved provider/service (see DeltaBatchMerge).
            merge_batch(batch_df)

        # Spark Connect serializes the callback here; a custom generator must
        # travel by value (its module may not be importable in the worker).
        with merge_batch.pickled_by_value():
            writer = (
                df.writeStream.outputMode("update")
                .option("checkpointLocation", checkpoint_location)
                .foreachBatch(_merge_batch)
            )
        trigger = options.get("trigger")
        if trigger:
            writer = writer.trigger(**trigger)
        query_name = options.get("query_name")
        if query_name:
            writer = writer.queryName(query_name)
        return writer.start()

    def prepare_batch_merge(self, entity) -> DeltaBatchMerge:
        """Resolve a merge into ``entity`` and return the per-batch function.

        The returned ``DeltaBatchMerge`` is what ``merge_as_stream`` runs
        for every micro-batch. A pipe whose streaming sink writes several
        entities from one micro-batch prepares one per entity, calls them
        from its own ``foreachBatch`` callback, and wraps ``foreachBatch()``
        in each one's ``pickled_by_value()``. The destination table is
        created here when it does not exist yet.
        """
        return self._prepare_batch_merge(entity)

    def prepare_batch_read(self, entity) -> DeltaBatchRead:
        """Resolve a read of ``entity`` and return a DI-free handle.

        The handle reads through a session the caller passes in, optionally
        at a pinned version. The table must exist when the handle is used;
        this method does not create it.
        """
        table_ref = self._get_table_reference(entity)
        return DeltaBatchRead(
            table_name=table_ref.table_name,
            table_path=table_ref.table_path,
            access_mode=table_ref.access_mode,
        )

    def _prepare_batch_merge(self, entity, stream_df=None) -> DeltaBatchMerge:
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)
        if not entity.merge_columns:
            raise ValueError(
                f"Entity '{entity.entityid}': merge_as_stream requires merge_columns "
                f"(business keys) to build the merge condition"
            )

        cfg = scd_config_from_tags(entity)

        # An entity that explicitly declares its input as a change feed is
        # stating that batches carry change *events* — and a streaming
        # micro-batch may carry several events per business key. Without a
        # sequence column they can be neither collapsed nor ordered, and
        # the merge would fail mid-stream on Delta's multiple-source-rows
        # rule. Fail fast at query start instead. (An implicit/derived
        # change_feed default is not rejected: vanilla SCD2 entities keep
        # arrival-time ordering with the one-row-per-key-per-batch contract
        # on the source, exactly as in batch merges.)
        declared_source_kind = str((entity.tags or {}).get("scd.source_kind", "")).strip().lower()
        if cfg.enabled and declared_source_kind == "change_feed" and not cfg.sequence_by:
            raise ValueError(
                f"Entity '{entity.entityid}': streaming merge into a change-feed SCD2 "
                f"entity requires scd.sequence_by — a micro-batch may carry several "
                f"change events per business key, and without a sequence column they "
                f"cannot be collapsed or ordered"
            )

        # The declared sequence column must actually be in the stream: a
        # missing column would silently skip the per-batch collapse and the
        # query would die mid-stream on Delta's multiple-source-rows rule.
        # Fail fast at query start instead (micro-batch schema == stream
        # schema, so checking here covers every batch). Checked before the
        # destination is created, so a rejected query leaves nothing behind.
        if (
            stream_df is not None
            and cfg.enabled
            and cfg.sequence_by
            and cfg.sequence_by not in stream_df.columns
        ):
            raise ValueError(
                f"Entity '{entity.entityid}': scd.sequence_by column "
                f"'{cfg.sequence_by}' is missing from the streaming DataFrame — "
                f"the per-batch latest-row-per-key collapse cannot run"
            )

        # Everything the per-batch merge needs gets resolved *here*, on the
        # driver, while `self` and the DI container are available.
        # `_get_table_reference` reaches into `self.enm`/`self.epl`/
        # `self.config` (all DI-resolved); only plain data extracted from the
        # result -- never the `DeltaTableReference` object itself, which
        # binds its own live SparkSession at construction -- goes into the
        # DeltaBatchMerge.
        table_ref = self._get_table_reference(entity)
        if not self._check_table_exists(table_ref):
            # Mirrors merge_to_entity's own "create empty, then merge"
            # bootstrap: writing the raw dataframe would skip SCD
            # bookkeeping, and the isolated foreachBatch worker has no DI
            # to create a missing table with anyway. Doing this once here,
            # before the query starts, makes a genuinely missing table fail
            # fast at query start instead of on the first micro-batch.
            self.ensure_entity_table(entity)
            # ensure_entity_table() resolves its own table_ref internally,
            # so re-fetch to pick up anything it filled in (e.g. table_path
            # for a newly created managed/name-mode table).
            table_ref = self._get_table_reference(entity)

        # SCD2 surrogate keys are minted inside the per-batch merge; the plan
        # is resolved here, on the driver.
        key_plan = None
        if cfg.enabled:
            from kindling.surrogate_keys import resolve_surrogate_keys

            key_plan = resolve_surrogate_keys(entity)

        return DeltaBatchMerge(
            table_name=table_ref.table_name,
            table_path=table_ref.table_path,
            access_mode=table_ref.access_mode,
            entity=entity,
            cfg=cfg,
            strategy_name=_resolve_merge_strategy_name(cfg, entity),
            merge_condition=self._build_merge_condition("old", "new", entity.merge_columns),
            drift_policy=(
                str((entity.tags or {}).get("schema.drift") or "").strip().lower() or "evolve"
            ),
            key_plan=key_plan,
        )

    def merge_to_entity(self, df: DataFrame, entity):
        """Merge DataFrame to entity table with signal emissions."""
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)

        start_time = time.time()
        table_ref = self._get_table_reference(entity)

        self.emit(
            "entity.before_merge",
            entity_id=entity.entityid,
            entity_name=entity.name,
            merge_columns=entity.merge_columns,
        )

        try:
            if not self._check_table_exists(table_ref):
                # Create the table empty and still run the merge strategy:
                # writing the raw dataframe would skip SCD bookkeeping (an
                # SCD2 entity's first rows would land with NULL
                # is_current/effective columns, invisible to current views).
                # A schema-less SCD2 entity is created from the batch's
                # business columns.
                if not entity.schema and scd_config_from_tags(entity).enabled:
                    import copy

                    seeded = copy.copy(entity)
                    seeded.schema = scd2_batch_schema(entity, df.schema)
                    self.ensure_entity_table(seeded)
                else:
                    self.ensure_entity_table(entity)
            self._merge_to_delta_table(df, entity, table_ref)

            duration = time.time() - start_time
            self.emit(
                "entity.after_merge",
                entity_id=entity.entityid,
                entity_name=entity.name,
                duration_seconds=duration,
            )
        except Exception as e:
            duration = time.time() - start_time
            self.emit(
                "entity.merge_failed",
                entity_id=entity.entityid,
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=duration,
            )
            raise

    def append_to_entity(self, df: DataFrame, entity):
        """Append DataFrame to entity table with signal emissions."""
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)

        start_time = time.time()
        table_ref = self._get_table_reference(entity)

        self.emit("entity.before_append", entity_id=entity.entityid, entity_name=entity.name)

        try:
            if self._check_table_exists(table_ref):
                self._append_to_delta_table(df, entity, table_ref)
            else:
                self.write_to_entity(df, entity)

            duration = time.time() - start_time
            self.emit(
                "entity.after_append",
                entity_id=entity.entityid,
                entity_name=entity.name,
                duration_seconds=duration,
            )
        except Exception as e:
            duration = time.time() - start_time
            self.emit(
                "entity.append_failed",
                entity_id=entity.entityid,
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=duration,
            )
            raise

    def read_entity_since_version(
        self, entity, since_version: int, end_version: Optional[int] = None
    ) -> DataFrame:
        """Read entity changes since specific version (inclusive), optionally
        bounded to end_version (inclusive)."""
        table_ref = self._get_table_reference(entity)
        df = self._read_delta_table(table_ref, since_version, end_version)
        return self._transform_delta_feed_to_changes(df, entity.merge_columns)

    def read_entity_changes(self, entity, cursor: Optional[str]):
        """IncrementalReadableEntityProvider: Delta's cursor is a stringified
        table version. Returns (df, new_cursor); (None, None) = no new data.

        The read is bounded to the version encoded in the returned cursor
        (CDF endingVersion), so the lazily-executed slice matches what the
        watermark will record even if more commits land before an action.
        """
        watermark_version = int(cursor) if cursor is not None else None

        if watermark_version is None and not self.check_entity_exists(entity):
            # Source table does not exist yet. (Existence is checked
            # explicitly: version 0 is also a real, readable table whose
            # creation commit may already contain data.)
            return None, None

        current_version = self.get_entity_version(entity)

        if watermark_version is None:
            # Initial load: full read stamped with the version it covers,
            # pinned at that version so a commit landing before the plan
            # runs can't ride along uncovered. A failed lookup keeps the
            # plain read (never pin to the 0 stand-in).
            from kindling.common_transforms import drop_if_exists, remove_duplicates
            from pyspark.sql.functions import current_timestamp, date_format, lit
            from pyspark.sql.types import IntegerType, TimestampType

            table_ref = self._get_table_reference(entity)
            pinned_version = self._current_table_version(table_ref)
            if pinned_version is not None:
                current_version = pinned_version
                base = self._read_entity_at_version(entity, table_ref, pinned_version)
            else:
                base = self.read_entity(entity)
            df = remove_duplicates(
                base.withColumn("SourceVersion", lit(current_version).cast(IntegerType()))
                .transform(drop_if_exists, "SourceTimestamp")
                .withColumn(
                    "SourceTimestamp",
                    lit(date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss")).cast(
                        TimestampType()
                    ),
                ),
                entity.merge_columns,
            )
            return df, str(current_version)

        if current_version > watermark_version:
            df = self.read_entity_since_version(
                entity, watermark_version + 1, end_version=current_version
            )
            return df, str(current_version)

        return None, None

    def read_entity_as_of(self, entity, point_in_time) -> DataFrame:
        """Read entity state at a specific point in time."""
        scd_config = scd_config_from_tags(entity)
        table_ref = self._get_table_reference(entity)
        if not scd_config.enabled:
            return (
                self.spark.read.format("delta")
                .option("timestampAsOf", str(point_in_time))
                .load(table_ref.get_read_path())
            )

        pit = lit(point_in_time).cast("timestamp")
        return self.read_entity(entity).filter(
            (col(scd_config.effective_from_column) <= pit)
            & (
                col(scd_config.effective_to_column).isNull()
                | (col(scd_config.effective_to_column) > pit)
            )
        )

    def read_entity(self, entity) -> DataFrame:
        """Read full entity table with signal emissions."""
        start_time = time.time()
        table_ref = self._get_table_reference(entity)

        self.emit("entity.before_read", entity_id=entity.entityid, entity_name=entity.name)

        df = self._read_delta_table(table_ref)

        duration = time.time() - start_time
        self.emit(
            "entity.after_read",
            entity_id=entity.entityid,
            entity_name=entity.name,
            duration_seconds=duration,
        )

        return df

    def read_entity_versioned(self, entity) -> Tuple[DataFrame, Optional[str]]:
        """Read the full table at its current version, pinned with time
        travel, and return that version. A failed version lookup gives a
        plain read and None."""
        table_ref = self._get_table_reference(entity)
        version = self._current_table_version(table_ref)
        if version is None:
            return self.read_entity(entity), None
        return self._read_entity_at_version(entity, table_ref, version), str(version)

    def _read_entity_at_version(self, entity, table_ref, version: int) -> DataFrame:
        """The full table at ``version`` (time travel), with the read signals."""
        start_time = time.time()
        self.emit("entity.before_read", entity_id=entity.entityid, entity_name=entity.name)
        if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
            df = self.spark.read.option("versionAsOf", int(version)).table(table_ref.table_name)
        else:
            df = (
                self.spark.read.format("delta")
                .option("versionAsOf", int(version))
                .load(table_ref.get_read_path())
            )
        self.emit(
            "entity.after_read",
            entity_id=entity.entityid,
            entity_name=entity.name,
            duration_seconds=time.time() - start_time,
        )
        return df

    def read_entity_as_stream(self, entity, format=None, options=None) -> DataFrame:
        """Read entity as a streaming DataFrame.

        Args:
            entity: Entity metadata
            format: Ignored — DeltaEntityProvider always uses delta format
            options: Optional read stream options
        """
        table_ref = self._get_table_reference(entity)
        return table_ref.get_spark_read_stream(self.spark, options)

    def stream_options_after_cursor(self, entity, cursor: str) -> Optional[dict]:
        """StreamCursorEntityProvider: start a new stream after a batch cursor.

        A Delta cursor is the last table version a batch reader consumed, so
        the stream starts at the next version. Delta refuses a
        ``startingVersion`` that does not exist yet, and after a batch run
        the cursor is usually the latest version; then the stream starts at
        the cursor's own version and re-reads it (downstream merges absorb
        the repeat). ``startingVersion="latest"`` would avoid the re-read,
        but it resolves when the query starts, so a commit landing in
        between would be skipped. A cursor ahead of the table (the table was
        recreated) returns None: the stream reads the full snapshot.
        """
        cursor_version = int(cursor)
        latest = self._current_table_version(self._get_table_reference(entity))
        if latest is None or cursor_version > latest:
            return None
        start = cursor_version + 1 if cursor_version < latest else cursor_version
        return {"startingVersion": str(start)}

    def cursor_from_stream_offsets(self, entity, offsets) -> Optional[str]:
        """StreamCursorEntityProvider: the last table version a stopped stream
        fully consumed.

        The entity's offset is the one whose ``reservoirId`` is the table's
        id. A Delta offset (``reservoirVersion``, ``index``,
        ``isStartingVersion``) marks where the next batch would start: at
        the start of ``reservoirVersion`` (``index`` -1) or partway through
        it. Either way the last fully consumed version is
        ``reservoirVersion - 1``, and a batch reader re-reads a partly
        consumed version from its start. While ``isStartingVersion`` is true
        the stream is still in its initial snapshot, and no version is fully
        consumed: None, so the batch reader does a full initial load.
        """
        import json

        table_id = self._table_id(self._get_table_reference(entity))
        if table_id is None:
            return None
        for raw in offsets:
            if not raw:
                continue
            try:
                offset = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(offset, dict) or offset.get("reservoirId") != table_id:
                continue
            if offset.get("isStartingVersion"):
                return None
            consumed = int(offset["reservoirVersion"]) - 1
            return str(consumed) if consumed >= 0 else None
        return None

    def _table_id(self, table_ref: DeltaTableReference) -> Optional[str]:
        """The Delta table's id (``DESCRIBE DETAIL``), or None without a table."""
        if not self._check_table_exists(table_ref):
            return None
        if self._is_for_path_mode(table_ref.access_mode) and table_ref.table_path:
            escaped = table_ref.table_path.replace("`", "``")
            target = f"delta.`{escaped}`"
        elif table_ref.table_name:
            target = self._quote_table_identifier(table_ref.table_name)
        else:
            return None
        row = self.spark.sql(f"DESCRIBE DETAIL {target}").select("id").first()
        return str(row[0]) if row and row[0] is not None else None

    def write_to_entity(self, df: DataFrame, entity):
        """Write DataFrame to entity table with signal emissions."""
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)

        start_time = time.time()
        table_ref = self._get_table_reference(entity)

        self.emit("entity.before_write", entity_id=entity.entityid, entity_name=entity.name)

        try:
            self._ensure_destination_for_write(entity, table_ref)
            self._write_to_delta_table(df, entity, table_ref)

            duration = time.time() - start_time
            self.emit(
                "entity.after_write",
                entity_id=entity.entityid,
                entity_name=entity.name,
                duration_seconds=duration,
            )
        except Exception as e:
            duration = time.time() - start_time
            self.emit(
                "entity.write_failed",
                entity_id=entity.entityid,
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=duration,
            )
            raise

    def replace_entity(self, df: DataFrame, entity):
        """Atomically replace entity contents (derived-dataset materialization).

        Full replace (no ``derived.replace_keys``) is a Delta overwrite —
        one transaction-log commit dereferences the old files, so readers
        see the previous version until the swap lands and the cost is only
        the write of the new data. Keyed replace swaps exactly the slices
        present in the batch via ``replaceWhere`` computed from the batch's
        distinct key values: idempotent by construction, and rows the
        recomputation no longer produces disappear (which merge cannot do).
        """
        if self._is_read_only(entity):
            raise ReadOnlyEntityError(entity.entityid)

        start_time = time.time()
        table_ref = self._get_table_reference(entity)

        self.emit("entity.before_replace", entity_id=entity.entityid, entity_name=entity.name)

        try:
            if self._check_table_exists(table_ref):
                self._replace_delta_table(df, entity, table_ref)
            else:
                # First materialization: plain create — every slice is new.
                self._ensure_destination_for_write(entity, table_ref)
                self._write_to_delta_table(df, entity, table_ref)

            duration = time.time() - start_time
            self.emit(
                "entity.after_replace",
                entity_id=entity.entityid,
                entity_name=entity.name,
                duration_seconds=duration,
            )
        except Exception as e:
            duration = time.time() - start_time
            self.emit(
                "entity.replace_failed",
                entity_id=entity.entityid,
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=duration,
            )
            raise

    def _replace_delta_table(self, df: DataFrame, entity, table_ref: DeltaTableReference):
        """Overwrite the table, scoped by replaceWhere when keys are declared."""
        derived_config = derived_config_from_tags(entity)

        if derived_config.replace_keys:
            predicate = self._build_replace_predicate(df, derived_config.replace_keys)
            if predicate is None:
                self.logger.info(
                    f"Keyed replace of entity '{entity.entityid}': batch holds no "
                    "slices — nothing to swap"
                )
                return
            # overwriteSchema cannot combine with replaceWhere; keyed
            # replaces keep the additive mergeSchema policy instead.
            writer = (
                df.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", predicate)
                .option("mergeSchema", "true")
            )
        else:
            writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")

        if self._should_partition_files(entity):
            writer = writer.partitionBy(*entity.partition_columns)

        if self._is_for_name_mode(table_ref.access_mode) and table_ref.table_name:
            self._ensure_configured_table_schema_exists()
            writer.saveAsTable(table_ref.table_name)
            table_ref.table_path = self._resolve_catalog_table_location(table_ref.table_name)
        elif table_ref.table_path:
            writer.save(table_ref.table_path)
        else:
            raise ValueError(
                f"Cannot replace entity '{entity.entityid}' without table path "
                f"in access mode '{table_ref.access_mode}'"
            )

    def _build_replace_predicate(self, df: DataFrame, replace_keys: list[str]) -> Optional[str]:
        """Build a replaceWhere predicate covering the batch's distinct slices.

        Returns None for an empty batch — a keyed replace with no slices is
        a no-op, unlike a full replace where empty input means an empty
        table. Every incoming row matches the predicate by construction,
        which is exactly what Delta's replaceWhere requires.
        """
        slices = df.select(*replace_keys).distinct().collect()
        if not slices:
            return None
        if len(slices) > 100:
            self.logger.warning(
                f"Keyed replace covers {len(slices)} slices in one batch; "
                "derived.replace_keys should scope coarse slices (runs, days), "
                "not high-cardinality keys"
            )
        clauses = []
        for row in slices:
            parts = []
            for key in replace_keys:
                value = row[key]
                if value is None:
                    parts.append(f"`{key}` IS NULL")
                else:
                    parts.append(f"`{key}` = {self._sql_literal(value)}")
            clauses.append("(" + " AND ".join(parts) + ")")
        return " OR ".join(clauses)

    @staticmethod
    def _sql_literal(value) -> str:
        """Render a collected Python value as a SQL literal for replaceWhere."""
        from datetime import date, datetime
        from decimal import Decimal

        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, (int, float, Decimal)):
            return str(value)
        if isinstance(value, datetime):
            return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
        if isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
        escaped = str(value).replace("'", "''")
        return f"'{escaped}'"

    def get_entity_version(self, entity) -> int:
        """Get current version of entity table"""
        table_ref = self._get_table_reference(entity)
        return self._get_table_version(table_ref)
