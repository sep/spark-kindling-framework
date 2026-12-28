"""Runtime execution for temporal primitives."""

from functools import reduce
from typing import Optional

from .entities import episodes_schema, events_schema
from .validation import ActiveSparkSqlExpressionParser, TemporalConditionValidator


class ConditionEngineRunner:
    """Evaluate rules-as-data Conditions against temporal events."""

    def __init__(self, validator: Optional[TemporalConditionValidator] = None):
        self.validator = validator

    def execute(self, events_df, conditions_df):
        condition_rows = conditions_df.collect()
        validator = self.validator or TemporalConditionValidator(
            expression_parser=ActiveSparkSqlExpressionParser(events_df.sparkSession)
        )
        validation_report = validator.validate_or_raise(condition_rows)
        return self.execute_rules(events_df, validation_report.valid_rules)

    def execute_rules(self, events_df, valid_rules):
        """Run one boundary-emission pass over already-validated rules.

        The chain executor validates the conditions set once per run and
        drives this per generation stratum; ``execute`` keeps the
        validate-every-call behavior for independent pipe execution.

        A rule's ``enter_when``/``exit_when`` is either a table row's
        serialized Spark SQL string (already parsed at validation time) or a
        registry rule's ``Callable[[DataFrame], Column]`` predicate builder
        (see ``DataConditions.register``) -- ``_condition_column`` resolves
        either shape to a boolean ``Column``, so both sources execute
        side by side through the exact same loop below.
        """
        if not valid_rules:
            return events_df.sparkSession.createDataFrame([], events_schema())

        outputs = []
        for rule in valid_rules:
            scoped = self._scope_events(events_df, rule)
            outputs.append(
                self._boundary_events(
                    scoped.filter(self._condition_column(scoped, rule, "enter_when")),
                    rule,
                    boundary="entered",
                    event_type=rule.entered_event_type,
                )
            )
            outputs.append(
                self._boundary_events(
                    scoped.filter(self._condition_column(scoped, rule, "exit_when")),
                    rule,
                    boundary="exited",
                    event_type=rule.exited_event_type,
                )
            )

        return reduce(lambda left, right: left.unionByName(right), outputs)

    @staticmethod
    def _condition_column(scoped, rule, key: str):
        """Resolve ``rule.parameters[key]`` to a boolean Column.

        A table row's predicate is already a Spark SQL string (passed
        through unchanged -- ``DataFrame.filter`` accepts either a string or
        a ``Column``). A registry rule's predicate is a callable; it is
        invoked here, against the scoped events frame, so the builder is
        called at execution time, never at declaration time.
        """
        from pyspark.sql import Column

        predicate = rule.parameters[key]
        if not callable(predicate):
            return predicate

        condition_col = predicate(scoped)
        if not isinstance(condition_col, Column):
            raise TypeError(
                f"Condition '{rule.condition_id}' {key} builder returned "
                f"{type(condition_col).__name__}, expected a Column"
            )
        return condition_col

    @staticmethod
    def _scope_events(events_df, rule):
        from pyspark.sql import functions as F

        scoped = events_df.filter(F.col("subject_type") == F.lit(rule.subject_type)).filter(
            F.col("event_type").isin(rule.consumes_event_type)
        )
        if rule.valid_from is not None:
            scoped = scoped.filter(F.col("event_ts") >= F.lit(rule.valid_from).cast("timestamp"))
        if rule.valid_to is not None:
            scoped = scoped.filter(F.col("event_ts") < F.lit(rule.valid_to).cast("timestamp"))
        return scoped

    @staticmethod
    def _boundary_events(df, rule, *, boundary: str, event_type: str):
        from pyspark.sql import functions as F

        attributes = F.create_map(
            F.lit("condition_id"),
            F.lit(rule.condition_id),
            F.lit("boundary"),
            F.lit(boundary),
            F.lit("source_event_id"),
            F.col("event_id").cast("string"),
        )
        event_id = F.sha2(
            F.concat_ws(
                "||",
                F.lit(rule.condition_id),
                F.lit(boundary),
                F.col("event_id").cast("string"),
            ),
            256,
        )

        return df.select(
            event_id.alias("event_id"),
            F.lit(event_type).alias("event_type"),
            (F.col("generation") + F.lit(1)).cast("int").alias("generation"),
            F.lit("condition").alias("event_class"),
            F.col("subject_type"),
            F.col("subject_id"),
            F.col("event_ts"),
            F.lit("kindling-ext-temporal").alias("source_system"),
            F.lit(rule.condition_id).alias("correlation_id"),
            F.col("payload"),
            attributes.alias("attributes"),
            F.current_timestamp().alias("ingested_at"),
        )


class EpisodeRunner:
    """Form Episodes by pairing start Events with the earliest matching end Event."""

    def execute(self, events_df, episode, evaluation_time=None, existing_episodes_df=None):
        from pyspark.sql import functions as F

        paired = self._paired_boundaries(
            events_df,
            episode,
            evaluation_time=evaluation_time,
            existing_episodes_df=existing_episodes_df,
        )

        return paired.select(
            F.col("episode_id"),
            F.lit(episode.episodeid).alias("episode_type"),
            F.lit(episode.condition_id).alias("condition_id"),
            F.lit(None).cast("string").alias("parent_episode_id"),
            F.col("start.subject_type").alias("subject_type"),
            F.col("start.subject_id").alias("subject_id"),
            F.col("start.event_id").alias("start_event_id"),
            F.col("start.generation").cast("int").alias("start_generation"),
            F.col("end_event_id"),
            F.col("start.event_ts").alias("start_time"),
            F.col("end_time"),
            F.col("status"),
            F.col("close_reason"),
            F.col("end_event_synthetic"),
            F.col("duration_ms"),
            F.lit(None).cast("long").alias("event_count"),
            F.current_timestamp().alias("created_at"),
            F.current_timestamp().alias("updated_at"),
            self._episode_attributes(episode).alias("attributes"),
        )

    def execute_determination_events(
        self,
        events_df,
        episode,
        evaluation_time=None,
        existing_episodes_df=None,
        reconstruct_batch_closed=True,
    ):
        """Emit determination events for episodes this batch closes.

        ``reconstruct_batch_closed`` (default on) compensates for the
        per-declaration lowering, whose episode pipe runs first and revises
        persisted state: a late real end's episode is already closed
        (terminal) by the time this pipe runs, so episodes whose real end is
        in this batch are reconstructed and the corrective determination
        event still fires. The chain computes determination events before
        the episodes write, against pre-revision state, and turns it off:
        there it only adds a semi-join of every real-closed episode against
        the batch's end events.
        """
        from pyspark.sql import functions as F

        paired = self._paired_boundaries(
            events_df,
            episode,
            evaluation_time=evaluation_time,
            existing_episodes_df=existing_episodes_df,
            reconstruct_batch_closed=reconstruct_batch_closed,
            # For the same reason prior state can already hold the synthetic
            # closure this batch produces; it must still emit its event. An
            # earlier horizon only recomputes "open", which emits nothing, and
            # a repeat closure re-emits the same deterministic event_id.
            keep_synthetic_closures=True,
        ).filter(F.col("status").isin("closed", "expired", "invalidated"))
        determination_event = episode.determination_event or f"{episode.episodeid}.closed"
        expiration_event = episode.expiration_event or f"{episode.episodeid}.expired"
        invalidation_event = episode.invalidation_event or f"{episode.episodeid}.invalidated"
        emitted_event_type = (
            F.when(F.col("status") == F.lit("expired"), F.lit(expiration_event))
            .when(F.col("status") == F.lit("invalidated"), F.lit(invalidation_event))
            .otherwise(F.lit(determination_event))
        )
        event_id = F.sha2(
            F.concat_ws(
                "||",
                emitted_event_type,
                F.col("episode_id").cast("string"),
            ),
            256,
        )
        payload = F.create_map(
            F.lit("episode_id"),
            F.col("episode_id").cast("string"),
            F.lit("episode_type"),
            F.lit(episode.episodeid),
            F.lit("condition_id"),
            F.lit(episode.condition_id).cast("string"),
            F.lit("status"),
            F.col("status").cast("string"),
            F.lit("close_reason"),
            F.col("close_reason").cast("string"),
            F.lit("start_event_id"),
            F.col("start.event_id").cast("string"),
            F.lit("end_event_id"),
            F.col("end_event_id").cast("string"),
            F.lit("start_time"),
            F.col("start.event_ts").cast("string"),
            F.lit("end_time"),
            F.col("end_time").cast("string"),
            F.lit("duration_ms"),
            F.col("duration_ms").cast("string"),
        )
        attributes = F.create_map(
            F.lit("start_event_type"),
            F.lit(episode.start_event),
            F.lit("end_event_type"),
            F.lit(episode.end_event),
            F.lit("start_generation"),
            F.col("start.generation").cast("string"),
            F.lit("end_generation"),
            F.col("end.generation").cast("string"),
            F.lit("end_event_synthetic"),
            F.col("end_event_synthetic").cast("string"),
        )

        return paired.select(
            event_id.alias("event_id"),
            emitted_event_type.alias("event_type"),
            (
                F.greatest(
                    F.col("start.generation"),
                    F.coalesce(F.col("end.generation"), F.col("start.generation")),
                )
                + F.lit(1)
            )
            .cast("int")
            .alias("generation"),
            F.lit("episode").alias("event_class"),
            F.col("start.subject_type").alias("subject_type"),
            F.col("start.subject_id").alias("subject_id"),
            F.col("end_time").alias("event_ts"),
            F.lit("kindling-temporal").alias("source_system"),
            F.col("episode_id").alias("correlation_id"),
            payload.alias("payload"),
            attributes.alias("attributes"),
            F.current_timestamp().alias("ingested_at"),
        )

    @staticmethod
    def _paired_boundaries(
        events_df,
        episode,
        evaluation_time=None,
        existing_episodes_df=None,
        reconstruct_batch_closed=False,
        keep_synthetic_closures=False,
    ):
        from pyspark.sql import functions as F
        from pyspark.sql.window import Window

        starts = events_df.filter(F.col("event_type") == F.lit(episode.start_event))
        ends = events_df.filter(F.col("event_type") == F.lit(episode.end_event))
        if episode.subject_type:
            starts = starts.filter(F.col("subject_type") == F.lit(episode.subject_type))
            ends = ends.filter(F.col("subject_type") == F.lit(episode.subject_type))

        starts = starts.withColumns(
            {
                "__temporal_reconstructed_start": F.lit(False),
                "__temporal_synthetic_closure": F.lit(False),
            }
        )
        if evaluation_time is None:
            horizon = events_df.agg(F.max("event_ts").alias("__temporal_evaluation_time"))
        else:
            horizon = None
        if existing_episodes_df is not None:
            persisted = EpisodeRunner._reconstruct_start_boundaries(
                existing_episodes_df,
                episode,
                batch_events_df=events_df if reconstruct_batch_closed else None,
                late_ends_df=ends,
                horizon_df=horizon,
                evaluation_time=evaluation_time,
            ).dropDuplicates(["event_id"])
            if not keep_synthetic_closures:
                # A replayed start of a persisted synthetic closure (a re-run
                # slice) is replaced by its reconstructed row, which carries
                # the closure flag, so it cannot be recomputed against an
                # earlier horizon. An anti-join keeps the plan shallow: Spark
                # Connect rejects deeply nested plans.
                starts = starts.join(
                    persisted.filter(F.col("__temporal_synthetic_closure")).select("event_id"),
                    on="event_id",
                    how="left_anti",
                )
            reconstructed = persisted.join(
                starts.select("event_id"), on="event_id", how="left_anti"
            )
            # allowMissingColumns: the driving events frame can carry
            # incremental-read bookkeeping columns (SourceVersion,
            # SourceTimestamp) that reconstructed prior-state rows lack.
            starts = starts.unionByName(
                reconstructed.withColumn("__temporal_reconstructed_start", F.lit(True)),
                allowMissingColumns=True,
            )

        starts = starts.alias("start")
        ends = ends.alias("end")
        candidates = starts.join(
            ends,
            on=[
                F.col("start.subject_type") == F.col("end.subject_type"),
                F.col("start.subject_id") == F.col("end.subject_id"),
                F.col("end.event_ts") >= F.col("start.event_ts"),
            ],
            how="left",
        )
        window = Window.partitionBy(F.col("start.event_id")).orderBy(
            F.col("end.event_ts"), F.col("end.event_id")
        )
        paired = candidates.withColumn("__episode_pair_rank", F.row_number().over(window)).filter(
            F.col("__episode_pair_rank") == F.lit(1)
        )
        if evaluation_time is None:
            paired = paired.crossJoin(horizon)
        else:
            paired = paired.withColumn(
                "__temporal_evaluation_time",
                F.lit(evaluation_time).cast("timestamp"),
            )
        # A persisted start with no new end event carries no new information
        # when it was reconstructed and there is no evaluation time; emitting
        # it would recompute the episode as merely "open".
        no_new_information = (
            F.col("start.__temporal_reconstructed_start")
            & F.col("__temporal_evaluation_time").isNull()
        )
        if not keep_synthetic_closures:
            # Nor when the persisted episode already has a synthetic closure
            # (expired, or invalidated past max duration). The earliest
            # synthetic boundary is terminal until a real end supersedes it,
            # so recomputing it against this run's horizon could only repeat
            # it or, with a horizon before the synthetic end, regress the
            # episode row to "open" while its determination event stays in
            # the events table.
            no_new_information = no_new_information | F.col("start.__temporal_synthetic_closure")
        paired = paired.filter(~(F.col("end.event_id").isNull() & no_new_information))

        expiration_time = F.lit(None).cast("timestamp")
        if episode.expires_after_seconds is not None:
            expiration_time = F.timestamp_seconds(
                F.col("start.event_ts").cast("long") + F.lit(episode.expires_after_seconds)
            )
        max_duration_time = F.lit(None).cast("timestamp")
        if episode.max_duration_seconds is not None:
            max_duration_time = F.timestamp_seconds(
                F.col("start.event_ts").cast("long") + F.lit(episode.max_duration_seconds)
            )
        is_closed = F.col("end.event_id").isNotNull()
        is_expired = (
            F.lit(episode.expires_after_seconds is not None)
            & F.col("end.event_id").isNull()
            & F.col("__temporal_evaluation_time").isNotNull()
            & (F.col("__temporal_evaluation_time") >= expiration_time)
        )
        is_open_past_max_duration = (
            F.lit(episode.max_duration_seconds is not None)
            & F.col("end.event_id").isNull()
            & F.col("__temporal_evaluation_time").isNotNull()
            & (F.col("__temporal_evaluation_time") >= max_duration_time)
        )
        if episode.expires_after_seconds is not None and episode.max_duration_seconds is not None:
            # The earliest synthetic boundary is terminal: an episode that
            # expired before its max-duration horizon stays expired in later
            # batch views instead of being retroactively invalidated, and vice
            # versa. Both boundaries are fixed offsets from the start event, so
            # the configured offsets decide which comes first.
            if episode.expires_after_seconds <= episode.max_duration_seconds:
                is_open_past_max_duration = is_open_past_max_duration & ~is_expired
            else:
                is_expired = is_expired & ~is_open_past_max_duration
        expiration_end_event_id = F.sha2(
            F.concat_ws(
                "||",
                F.lit(episode.episodeid),
                F.lit("expired"),
                F.col("start.event_id").cast("string"),
                expiration_time.cast("string"),
            ),
            256,
        )
        max_duration_end_event_id = F.sha2(
            F.concat_ws(
                "||",
                F.lit(episode.episodeid),
                F.lit("max_duration"),
                F.col("start.event_id").cast("string"),
                max_duration_time.cast("string"),
            ),
            256,
        )
        end_event_id = (
            F.when(is_closed, F.col("end.event_id"))
            .when(is_open_past_max_duration, max_duration_end_event_id)
            .when(is_expired, expiration_end_event_id)
            .otherwise(F.lit(None).cast("string"))
        )
        end_time = (
            F.when(is_closed, F.col("end.event_ts"))
            .when(is_open_past_max_duration, max_duration_time)
            .when(is_expired, expiration_time)
            .otherwise(F.lit(None).cast("timestamp"))
        )
        duration_ms = F.when(
            end_time.isNotNull(),
            (end_time.cast("long") - F.col("start.event_ts").cast("long")) * F.lit(1000),
        ).otherwise(F.lit(None).cast("long"))
        is_too_short = F.lit(False)
        if episode.min_duration_seconds is not None:
            is_too_short = is_closed & (duration_ms < F.lit(episode.min_duration_seconds * 1000))
        is_too_long = F.lit(False)
        if episode.max_duration_seconds is not None:
            is_too_long = is_closed & (duration_ms > F.lit(episode.max_duration_seconds * 1000))
        is_max_duration_invalidated = is_too_long | is_open_past_max_duration
        is_invalidated = is_too_short | is_max_duration_invalidated
        status = (
            F.when(is_invalidated, F.lit("invalidated"))
            .when(is_closed, F.lit("closed"))
            .when(is_expired, F.lit("expired"))
            .otherwise(F.lit("open"))
        )
        close_reason = (
            F.when(is_too_short, F.lit("min_duration"))
            .when(is_max_duration_invalidated, F.lit("max_duration"))
            .when(is_closed, F.lit("end_event"))
            .when(is_expired, F.lit("expiration"))
            .otherwise(F.lit(None).cast("string"))
        )
        episode_id = F.sha2(
            F.concat_ws(
                "||",
                F.lit(episode.episodeid),
                F.col("start.event_id").cast("string"),
            ),
            256,
        )

        return (
            paired.withColumn("episode_id", episode_id)
            .withColumn("end_event_id", end_event_id)
            .withColumn("end_time", end_time)
            .withColumn("status", status)
            .withColumn("close_reason", close_reason)
            .withColumn("end_event_synthetic", is_expired | is_open_past_max_duration)
            .withColumn("duration_ms", duration_ms.cast("long"))
        )

    @staticmethod
    def _reconstruct_start_boundaries(
        episodes_df,
        episode,
        batch_events_df=None,
        *,
        late_ends_df=None,
        horizon_df=None,
        evaluation_time=None,
    ):
        """Rebuild start-boundary event rows for persisted revisable episodes.

        Revisable means the episode has no real end yet: open, expired, or
        invalidated with a synthetic end. Episodes ended by a real event are
        terminal and never revised. The reconstructed rows let an incremental
        batch that only contains a late real end event pair it against a start
        consumed by an earlier batch.

        When ``batch_events_df`` is given (the determination path), episodes
        already closed by a real end event WHOSE end event is part of this
        batch are reconstructed too: in sequential execution the episode pipe
        revises persisted state before the determination pipe runs, so a
        late-end revision would otherwise be terminal by the time its
        corrective determination event should be emitted. Deterministic
        determination event ids keep the re-emit idempotent.

        When the episode declares ``late_event_grace_seconds`` and
        ``late_ends_df`` (this batch's end events) is given, an episode
        already ended by a real end event is reconstructed too when the
        batch holds an EARLIER end for its subject, at or after its start,
        and its accepted end is within the grace period of the evaluation
        instant (``evaluation_time``, else the batch horizon in
        ``horizon_df``). Pairing then picks the earliest end at or after the
        start, so the episode is re-paired to the late end under the same
        ``episode_id``. Past the grace period a real end is final.

        Each row carries ``__temporal_synthetic_closure``: true for an episode
        already closed synthetically (expired, or invalidated past max
        duration), which only a real end may revise.
        """
        from pyspark.sql import functions as F

        scoped = episodes_df.filter(F.col("episode_type") == F.lit(episode.episodeid))
        revisable = scoped.filter(
            F.col("status").isin("open", "expired")
            | ((F.col("status") == F.lit("invalidated")) & F.col("end_event_synthetic"))
        )
        if batch_events_df is not None:
            batch_end_ids = (
                batch_events_df.filter(F.col("event_type") == F.lit(episode.end_event))
                .select(F.col("event_id").alias("end_event_id"))
                .distinct()
            )
            closed_in_batch = scoped.filter(
                (F.col("status") == F.lit("closed")) & ~F.col("end_event_synthetic")
            ).join(batch_end_ids, on="end_event_id", how="leftsemi")
            revisable = revisable.unionByName(closed_in_batch)
        grace = getattr(episode, "late_event_grace_seconds", None)
        if grace is not None and late_ends_df is not None:
            revisable = revisable.unionByName(
                EpisodeRunner._repairable_by_late_end(
                    scoped, late_ends_df, grace, horizon_df, evaluation_time
                )
            )
        if episode.subject_type:
            revisable = revisable.filter(F.col("subject_type") == F.lit(episode.subject_type))

        # Rows persisted before the schema carried start_generation (or with a
        # null value) reconstruct at generation 1.
        if "start_generation" in episodes_df.columns:
            start_generation = F.coalesce(F.col("start_generation").cast("int"), F.lit(1))
        else:
            start_generation = F.lit(1)

        synthetic_closure = (F.col("status") == F.lit("expired")) | (
            (F.col("status") == F.lit("invalidated"))
            & F.coalesce(F.col("end_event_synthetic"), F.lit(False))
        )
        string_map = "map<string,string>"
        return revisable.select(
            F.col("start_event_id").alias("event_id"),
            F.lit(episode.start_event).alias("event_type"),
            start_generation.alias("generation"),
            F.lit("condition").alias("event_class"),
            F.col("subject_type"),
            F.col("subject_id"),
            F.col("start_time").alias("event_ts"),
            F.lit("kindling-ext-temporal.revision").alias("source_system"),
            F.col("episode_id").alias("correlation_id"),
            F.lit(None).cast(string_map).alias("payload"),
            F.lit(None).cast(string_map).alias("attributes"),
            F.current_timestamp().alias("ingested_at"),
            synthetic_closure.alias("__temporal_synthetic_closure"),
        )

    @staticmethod
    def _repairable_by_late_end(scoped, late_ends_df, grace_seconds, horizon_df, evaluation_time):
        """Episodes ended by a real end that a late, earlier end re-pairs.

        Ended by a real end means closed, or invalidated by the duration
        bounds with ``end_event_synthetic = false``. Only those whose accepted
        end is within ``grace_seconds`` of the evaluation instant are
        candidates, so the scan stays proportional to recent closures rather
        than to all episode history; ``end_time`` is a plain column predicate
        Delta can prune files on.
        """
        from pyspark.sql import functions as F

        real_ended = scoped.filter(
            F.col("status").isin("closed", "invalidated")
            & ~F.coalesce(F.col("end_event_synthetic"), F.lit(False))
            & F.col("end_time").isNotNull()
        )
        if horizon_df is None:
            instant = F.lit(evaluation_time).cast("timestamp")
            recent = real_ended.filter(
                F.col("end_time").cast("long") >= instant.cast("long") - F.lit(int(grace_seconds))
            )
        else:
            recent = (
                real_ended.crossJoin(horizon_df)
                .filter(
                    F.col("end_time").cast("long")
                    >= F.col("__temporal_evaluation_time").cast("long") - F.lit(int(grace_seconds))
                )
                .drop("__temporal_evaluation_time")
            )
        late = late_ends_df.select(
            F.col("subject_type").alias("__late_subject_type"),
            F.col("subject_id").alias("__late_subject_id"),
            F.col("event_ts").alias("__late_end_ts"),
        )
        return recent.join(
            late,
            on=[
                F.col("subject_type") == F.col("__late_subject_type"),
                F.col("subject_id") == F.col("__late_subject_id"),
                F.col("__late_end_ts") >= F.col("start_time"),
                F.col("__late_end_ts") < F.col("end_time"),
            ],
            how="leftsemi",
        )

    @staticmethod
    def _episode_attributes(episode):
        from pyspark.sql import functions as F

        return F.create_map(
            F.lit("start_event_type"),
            F.lit(episode.start_event),
            F.lit("end_event_type"),
            F.lit(episode.end_event),
        )

    @staticmethod
    def empty(spark):
        return spark.createDataFrame([], episodes_schema())
