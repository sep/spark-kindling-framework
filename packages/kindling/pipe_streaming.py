from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Dict, List, Optional

from kindling.data_entities import *
from kindling.data_pipes import *
from kindling.entity_provider import (
    can_ensure_destination,
    is_stream_mergeable,
    is_stream_writable,
    is_streamable,
)
from kindling.entity_provider_registry import EntityProviderRegistry
from kindling.injection import *
from kindling.provenance import (
    MODE_STREAMING,
    build_provenance_stamp,
    current_execution_id,
    drop_provenance,
    stamp_provenance,
)
from kindling.spark_config import *
from kindling.spark_log_provider import *
from kindling.spark_trace import *


class PipeStreamStarter(ABC):
    @abstractmethod
    def start_pipe_stream(self, pipeid, options=None) -> object:
        pass


@GlobalInjector.singleton_autobind()
class SimplePipeStreamStarter(PipeStreamStarter):
    @inject
    def __init__(
        self,
        cs: ConfigService,
        dpr: DataPipesRegistry,
        provider_registry: EntityProviderRegistry,
        der: DataEntityRegistry,
        epl: EntityPathLocator,
        plp: PythonLoggerProvider,
    ):
        self.dpr = dpr
        self.provider_registry = provider_registry
        self.der = der
        self.epl = epl
        self.logger = plp.get_logger("SimplePipeStreamStarter")
        self.logger.debug("SimplePipeStreamStarter initialized")
        self.cs = cs

    def start_pipe_stream(self, pipeid, options=None) -> object:
        options = options or {}
        pipe = self.dpr.get_pipe_definition(pipeid)
        if not pipe.input_entity_ids:
            raise ValueError(f"Streaming pipe '{pipeid}' has no input entities")

        # Driving-source convention: a pipe declares its source-of-truth
        # inputs with ``driving_entity_ids``; this set is not inferred from
        # position. Omitting ``driving_entity_ids`` resolves to the first
        # declared input, preserving the single-driving default used by
        # existing streaming pipes. Driving inputs are read as
        # streams; every other input is reference data read in full
        # (stream-static joins). The pipe body receives one kwarg per input
        # in ``input_entity_ids`` order and composes them itself -- the
        # starter does not union. Streaming offsets live in Spark's
        # checkpoint, so selection here depends only on declared driving
        # inputs; see WatermarkAspect (kindling.watermarking) for the full
        # statement of the convention.
        #
        # Two operational consequences of several driving inputs in one
        # query, documented rather than solved here:
        # - The query advances at the pace of its slowest source: Spark's
        #   global event-time progress is the minimum across sources.
        # - Adding a driving input later changes the query's source list,
        #   which an existing checkpoint cannot absorb cleanly; the query
        #   needs a new checkpoint, and replay into the sink has to be
        #   reasoned about.
        # Where per-source independence matters more than a single query,
        # the `flows` shape (N contributor pipes, engine-native) is the
        # better lowering -- see docs/proposals/collector_driving_inputs.md.
        driving_entity_ids = set(resolve_driving_entity_ids(pipe))

        input_entities = {}
        input_providers = {}
        for entity_id in pipe.input_entity_ids:
            entity = self.der.get_entity_definition(entity_id)
            input_entities[entity_id] = entity
            input_providers[entity_id] = self.provider_registry.get_provider_for_entity(entity)

        output_entity = self.der.get_entity_definition(pipe.output_entity_id)
        output_provider = self.provider_registry.get_provider_for_entity(output_entity)

        # Check every driving provider before opening any stream: a pipe with
        # one undeliverable driving declaration must not leave a half-built
        # plan or an opened stream behind.
        for entity_id in pipe.input_entity_ids:
            if entity_id not in driving_entity_ids:
                continue
            entity = input_entities[entity_id]
            if not is_streamable(input_providers[entity_id]):
                raise TypeError(
                    f"Input provider for entity '{entity.entityid}' "
                    f"(type={entity.tags.get('provider_type')}) "
                    f"does not support streaming reads"
                )

        # A pipe may choose where each driving stream starts (a cursor
        # handoff from a batch reader). The builder runs once, here on the
        # driver, before any stream is opened.
        checkpoint_location = None
        read_options = {}
        if getattr(pipe, "stream_read_options_builder", None) is not None:
            checkpoint_location = self._checkpoint_location(pipe, options)
            read_options = (
                pipe.stream_read_options_builder(
                    pipe=pipe,
                    checkpoint_location=checkpoint_location,
                    driving_entity_ids=[
                        entity_id
                        for entity_id in pipe.input_entity_ids
                        if entity_id in driving_entity_ids
                    ],
                )
                or {}
            )
            unknown = sorted(set(read_options) - driving_entity_ids)
            if unknown:
                raise ValueError(
                    f"Streaming pipe '{pipeid}': stream_read_options_builder returned "
                    f"options for non-driving entities: {', '.join(unknown)}"
                )

        input_entity_frames = {}
        for entity_id in pipe.input_entity_ids:
            entity = input_entities[entity_id]
            provider = input_providers[entity_id]
            if entity_id in driving_entity_ids:
                entity_options = read_options.get(entity_id)
                if entity_options:
                    self.logger.info(
                        f"Streaming pipe '{pipeid}': reading '{entity_id}' with "
                        f"options {entity_options}"
                    )
                    frame = provider.read_entity_as_stream(entity, options=dict(entity_options))
                else:
                    frame = provider.read_entity_as_stream(entity)
            else:
                frame = provider.read_entity(entity)
            # As in the batch read: an input's provenance names its own
            # writer, so it is dropped unless the pipe keeps it.
            frame = drop_provenance(frame, entity, pipe)
            input_entity_frames[entity_id.replace(".", "_")] = frame

        # Transform
        # Prefer kwargs execution (consistent with batch pipe execution), but keep
        # backwards compatibility for single-input pipes declared as `def pipe(df): ...`.
        try:
            transformed_stream = pipe.execute(**input_entity_frames)
        except TypeError as kw_err:
            # Fall back to positional-only execution for legacy single-input pipes.
            if len(input_entity_frames) != 1:
                raise
            try:
                transformed_stream = pipe.execute(next(iter(input_entity_frames.values())))
            except TypeError:
                # Preserve the more-informative kwargs failure.
                raise kw_err

        # Write output as stream
        if checkpoint_location is None:
            checkpoint_location = self._checkpoint_location(pipe, options)
        # Derived datasets are recomputed wholesale from their inputs; a
        # continuous sink has no "recompute" moment, so a derived entity
        # cannot be a streaming target. Materialize it with a batch pipe
        # or a declarative engine (where it lowers to a materialized view).
        if derived_config_from_tags(output_entity).enabled:
            raise TypeError(
                f"Entity '{output_entity.entityid}' is a derived dataset "
                "(dataset.kind='derived') and cannot be a streaming sink"
            )

        if getattr(pipe, "stream_sink_builder", None) is not None:
            return self._start_custom_sink(
                pipe, transformed_stream, output_entity, checkpoint_location, options
            )

        # Sink write mode: merge (per micro-batch upsert honoring the
        # entity's SCD1/SCD2 semantics), insert (per micro-batch
        # insert-if-absent) vs append. Mirrors the batch persist
        # strategy, which merges whenever the provider supports it: entities
        # that declare merge/business keys default to merge when the sink
        # provider can stream-merge. The `write.mode` entity tag (shared
        # with the batch persist path) forces the mode.
        write_mode = str(output_entity.tags.get("write.mode") or "").strip().lower()
        if write_mode not in ("", "append", "merge", "insert"):
            raise ValueError(
                f"Entity '{output_entity.entityid}': invalid write.mode "
                f"'{write_mode}' (expected 'append', 'merge' or 'insert')"
            )
        if write_mode in ("merge", "insert") and not is_stream_mergeable(output_provider):
            raise TypeError(
                f"Output provider for entity '{output_entity.entityid}' "
                f"(type={output_entity.tags.get('provider_type')}) "
                f"does not support streaming merges"
            )
        if not write_mode:
            wants_merge = is_stream_mergeable(output_provider) and getattr(
                output_entity, "merge_columns", None
            )
            write_mode = "merge" if wants_merge else "append"

        # Make the resolved mode visible at query start: whether a streaming
        # pipe merges or appends is derived (tag > merge_columns + provider
        # capability), and the answer decides how replayed micro-batches
        # land in the sink.
        self.logger.info(
            f"Streaming pipe '{pipeid}' -> entity '{output_entity.entityid}': "
            f"resolved sink write mode '{write_mode}'"
        )

        if write_mode == "append" and (
            not is_stream_writable(output_provider)
            and not hasattr(output_provider, "append_as_stream")
        ):
            raise TypeError(
                f"Output provider for entity '{output_entity.entityid}' "
                f"(type={output_entity.tags.get('provider_type')}) "
                f"does not support streaming writes"
            )
        mode = str(
            output_entity.tags.get("provider.access_mode")
            or self.cs.get("kindling.delta.access_mode")
            or "catalog"
        ).lower()

        # Ensure destination up front when the provider supports it.
        # This is important for streaming because some sinks require the destination
        # (table/path/topic/etc.) to exist before the query can start.
        if can_ensure_destination(output_provider):
            output_provider.ensure_destination(output_entity)
        else:
            # Backward compatibility: older providers expose `ensure_entity_table()`.
            ensure_output_table = getattr(output_provider, "ensure_entity_table", None)
            if callable(ensure_output_table):
                ensure_output_table(output_entity)

        # Non-SCD2 surrogate keys: the streaming counterpart of the batch
        # persist step, which adds them after every persist.before_persist
        # transform (this path never emits that signal). Added here, on the
        # driver, after the pipe's transform and before the sink starts;
        # SCD2 keys are minted inside the per-batch merge.
        from kindling.surrogate_keys import apply_surrogate_keys

        transformed_stream = apply_surrogate_keys(transformed_stream, output_entity)
        # Provenance stamp, after the key step as in the batch persist. Its
        # values are fixed when the stream starts (the execution id is the
        # run that started it); processed_at is current_timestamp(), so per
        # micro-batch.
        transformed_stream = stamp_provenance(
            transformed_stream,
            output_entity,
            lambda: build_provenance_stamp(
                pipe,
                output_entity,
                mode=MODE_STREAMING,
                execution_id=current_execution_id(pipe.pipeid),
                config_service=self.cs,
            ),
        )

        if write_mode in ("merge", "insert"):
            # merge_as_stream starts the query itself (foreachBatch resolves
            # the target table internally), so no toTable()/start() step.
            # "insert" rides the same sink: each micro-batch runs the batch
            # merge, and the provider picks the insert-only strategy from
            # the entity's write.mode tag.
            # Recognized streaming options are forwarded so callers can set
            # the trigger and query name on merged sinks too.
            merge_options = {
                key: options[key] for key in ("trigger", "query_name") if key in options
            }
            return output_provider.merge_as_stream(
                transformed_stream,
                output_entity,
                checkpoint_location,
                options=merge_options,
            )

        stream_handle = output_provider.append_as_stream(
            transformed_stream, output_entity, checkpoint_location
        )
        output_table = output_entity.tags.get("provider.table_name")
        output_path = output_entity.tags.get("provider.path")

        if mode == "catalog":
            if not output_table:
                enm = GlobalInjector.get(EntityNameMapper)
                output_table = enm.get_table_name(output_entity)
            if hasattr(stream_handle, "toTable"):
                return stream_handle.toTable(output_table)
            raise TypeError(
                f"Streaming sink for entity '{output_entity.entityid}' does not support table writes via toTable()"
            )

        if hasattr(stream_handle, "start"):
            # Non-file sinks (e.g., Kafka) commonly use `start()` with no path.
            # Table/path sinks should supply `provider.path` or be resolvable via EntityPathLocator.
            if not output_path:
                try:
                    output_path = self.epl.get_table_path(output_entity)
                except Exception:
                    output_path = None
            return stream_handle.start(output_path) if output_path else stream_handle.start()

        # Providers may choose to start the stream internally and return a StreamingQuery.
        return stream_handle

    def _checkpoint_location(self, pipe, options) -> str:
        base_chkpt_path = options.get("base_checkpoint_path") or self.cs.get(
            "kindling.storage.checkpoint_root"
        )
        if not base_chkpt_path:
            raise ValueError(
                "Missing streaming checkpoint root. "
                "Set kindling.storage.checkpoint_root or pass streaming_options['base_checkpoint_path']."
            )
        return f"{base_chkpt_path}/{pipe.pipeid}"

    def _start_custom_sink(
        self, pipe, transformed_stream, output_entity, checkpoint_location, options
    ) -> object:
        """Start a pipe whose ``stream_sink_builder`` owns the sink.

        The builder runs here, on the driver, with the DI container
        available. It receives the pipe, its output entity, the checkpoint
        location and the recognized streaming options, and returns the
        ``foreachBatch`` callback. That callback must be picklable and must
        not touch DI: under Spark Connect it runs in an isolated worker that
        never bootstrapped the framework (see ``DeltaBatchMerge``). If the
        callback has a ``pickled_by_value()`` method, ``foreachBatch()`` is
        called inside the context manager it returns, because Spark Connect
        serializes the callback there.

        The builder owns everything about the write: destination creation,
        write mode, surrogate keys and provenance. None of the provider
        sink steps below apply to it. Driving and reference reads, the
        provenance drop on inputs and the derived-sink guard have already
        run.
        """
        from contextlib import nullcontext

        sink_options = {key: options[key] for key in ("trigger", "query_name") if key in options}
        batch_fn = pipe.stream_sink_builder(
            pipe=pipe,
            output_entity=output_entity,
            checkpoint_location=checkpoint_location,
            options=sink_options,
        )
        if not callable(batch_fn):
            raise TypeError(
                f"Streaming pipe '{pipe.pipeid}': stream_sink_builder must return "
                f"a foreachBatch callable, got {type(batch_fn).__name__}"
            )
        self.logger.info(f"Streaming pipe '{pipe.pipeid}' -> custom sink from stream_sink_builder")

        pickled_by_value = getattr(batch_fn, "pickled_by_value", None)
        pickling = pickled_by_value() if callable(pickled_by_value) else nullcontext()
        with pickling:
            writer = (
                transformed_stream.writeStream.outputMode("update")
                .option("checkpointLocation", checkpoint_location)
                .foreachBatch(batch_fn)
            )
        trigger = sink_options.get("trigger")
        if trigger:
            writer = writer.trigger(**trigger)
        query_name = sink_options.get("query_name")
        if query_name:
            writer = writer.queryName(query_name)
        return writer.start()


@dataclass(frozen=True)
class CheckpointOffsets:
    """A streaming checkpoint's offset log, as far as a cursor handoff needs it.

    ``planned_batch_id`` is the newest micro-batch Spark wrote offsets for,
    and ``committed_batch_id`` the newest one it committed; both are None
    for a query that never planned a batch. ``source_offsets`` holds the
    committed batch's end offsets, one JSON string per source in the
    query's source order (None for a source with no offset yet).
    """

    planned_batch_id: Optional[int]
    committed_batch_id: Optional[int]
    source_offsets: List[Optional[str]]

    @property
    def is_new_query(self) -> bool:
        """No batch was ever planned: the next start is a fresh query, so
        starting options such as Delta's ``startingVersion`` apply."""
        return self.planned_batch_id is None

    @property
    def has_uncommitted_batch(self) -> bool:
        """A micro-batch was planned but not committed: its sink may have
        written part of its output, and a restart replays it."""
        if self.planned_batch_id is None:
            return False
        return self.committed_batch_id is None or self.planned_batch_id > self.committed_batch_id


def _checkpoint_log_files(spark, path: str) -> Dict[int, str]:
    """The batch files of one checkpoint log directory, by batch id.

    Read through Spark, so it works on every platform and under Spark
    Connect. Spark skips hidden files (``.0.crc``, temp files); only names
    that are batch ids are kept.
    """
    from pyspark.errors import AnalysisException
    from pyspark.sql import functions as F

    try:
        # wholetext goes to text() itself: its default would override an
        # option set on the reader.
        rows = (
            spark.read.text(path, wholetext=True)
            .select("value", F.col("_metadata.file_name").alias("file_name"))
            .collect()
        )
    except AnalysisException:
        return {}
    return {int(row.file_name): row.value for row in rows if str(row.file_name).isdigit()}


def read_checkpoint_offsets(spark, checkpoint_location: str) -> CheckpointOffsets:
    """Read the offset and commit logs of a streaming checkpoint.

    Call it on the driver, with the query stopped or not yet started. The
    offset file format is Spark's: a version line, a metadata line, then
    one line per source (``-`` for a source with no offset).
    """
    offsets = _checkpoint_log_files(spark, f"{checkpoint_location}/offsets")
    commits = _checkpoint_log_files(spark, f"{checkpoint_location}/commits")
    planned = max(offsets) if offsets else None
    committed = max(commits) if commits else None
    source_offsets: List[Optional[str]] = []
    if committed is not None and committed in offsets:
        lines = offsets[committed].splitlines()
        source_offsets = [None if line.strip() == "-" else line for line in lines[2:]]
    return CheckpointOffsets(
        planned_batch_id=planned,
        committed_batch_id=committed,
        source_offsets=source_offsets,
    )
