import dataclasses
import logging
import time
import uuid
from abc import ABC, abstractmethod
from contextlib import nullcontext
from dataclasses import dataclass, fields
from typing import Any, Callable, Dict, List, Optional

from delta.tables import DeltaTable
from injector import Binder, Injector, inject, singleton
from kindling.config_patterns import ConfigPatternMatcher, TagRuleMatcher
from kindling.declaration_derivations import (
    DerivationError,
    PipeDerivation,
    apply_pipe_derivation,
    derivation_entries,
    strip_derivation_keys,
)
from kindling.injection import *
from kindling.sentinels import UNSET
from kindling.signaling import SignalEmitter, SignalProvider
from kindling.spark_config import ConfigService
from kindling.spark_log_provider import *
from kindling.spark_trace import *
from kindling.trace_ops import COMPONENT_PIPES, tracing_gates
from pyspark.sql import DataFrame

from .data_entities import *
from .data_entities import _raise_if_not_initialized


@dataclass
class PipeMetadata:
    pipeid: str
    name: str
    execute: Callable
    tags: Dict[str, str]
    input_entity_ids: List[str]
    output_entity_id: str
    output_type: str
    use_watermark: bool = False
    driving_entity_ids: Optional[List[str]] = None
    # Streaming only. When set, the streaming starter hands the pipe's
    # transformed stream to a foreachBatch callback this builder returns,
    # instead of merging or appending it into ``output_entity_id``. For sinks
    # that are not one provider's merge or append (fan-out writes, sinks
    # needing a per-batch transaction). See SimplePipeStreamStarter.
    stream_sink_builder: Optional[Callable[..., Callable[[Any, int], None]]] = None
    # Streaming only. When set, the streaming starter calls it before opening
    # the driving streams and passes each returned entity's options to that
    # entity's ``read_entity_as_stream``. It receives the pipe, the checkpoint
    # location and the driving entity ids, and returns ``{entity_id:
    # options}``; entities it leaves out are read with no options. For pipes
    # that choose a stream's starting position (a cursor handoff from a
    # batch reader). See SimplePipeStreamStarter.
    stream_read_options_builder: Optional[Callable[..., Dict[str, Dict[str, Any]]]] = None

    def __post_init__(self):
        _validate_driving_entity_ids(
            self.pipeid,
            self.input_entity_ids,
            self.driving_entity_ids,
        )


def _validate_driving_entity_ids(
    pipeid: str,
    input_entity_ids: Optional[List[str]],
    driving_entity_ids: Optional[List[str]],
) -> None:
    if driving_entity_ids is None:
        return
    if not isinstance(driving_entity_ids, list) or not all(
        isinstance(entity_id, str) for entity_id in driving_entity_ids
    ):
        raise ValueError(f"Pipe '{pipeid}': driving_entity_ids must be a list of entity ids")
    if not driving_entity_ids:
        raise ValueError(f"Pipe '{pipeid}': driving_entity_ids cannot be empty when provided")

    declared_input_ids = set(input_entity_ids or [])
    missing = [entity_id for entity_id in driving_entity_ids if entity_id not in declared_input_ids]
    if missing:
        raise ValueError(
            f"Pipe '{pipeid}': driving_entity_ids contains ids not present "
            f"in input_entity_ids: {missing}"
        )


def resolve_driving_entity_ids(pipe) -> List[str]:
    """Return the inputs read incrementally by ``pipe``."""
    declared = getattr(pipe, "driving_entity_ids", None)
    if isinstance(declared, (list, tuple)) and declared:
        return list(declared)
    input_ids = getattr(pipe, "input_entity_ids", None) or []
    return list(input_ids[:1])


def is_driving_input(pipe, entity_id: str) -> bool:
    """Whether ``entity_id`` is one of ``pipe``'s driving inputs."""
    return entity_id in set(resolve_driving_entity_ids(pipe))


def driving_reads_all_empty(pipe, input_entities: Dict[str, Any]) -> bool:
    """Whether every present driving read returned no data."""
    # Only keys present in input_entities are considered. If every driving key
    # is absent, this returns False and the pipe executes with incomplete kwargs.
    frames = [
        input_entities[key]
        for key in (eid.replace(".", "_") for eid in resolve_driving_entity_ids(pipe))
        if key in input_entities
    ]
    return bool(frames) and all(frame is None for frame in frames)


class EntityReadPersistStrategy(ABC):
    """Abstract base for entity read/persist strategies.

    Implementations MUST emit these signals:
        - persist.before_persist: Before persisting pipe output
        - persist.after_persist: After successful persist
        - persist.persist_failed: When persist fails

    (persist.watermark_saved is emitted by WatermarkAspect, which listens
    to persist.after_persist — see kindling.watermarking.)
    """

    EMITS = [
        "persist.before_persist",
        "persist.after_persist",
        "persist.persist_failed",
    ]

    @abstractmethod
    def create_pipe_entity_reader(self, pipe: "PipeMetadata"):
        pass

    @abstractmethod
    def create_pipe_persist_activator(self, pipe: PipeMetadata):
        pass


class _PipeIds:
    """Auto-populated namespace of pipe ID string constants.

    Each registered pipe gets an attribute whose name is the pipeid
    with dots and hyphens replaced by underscores, and whose value is
    the pipeid string.

    Example::

        @DataPipes.pipe(pipeid="bronze_to_silver_orders", ...)
        def transform(df): ...

        # DataPipes.ids.bronze_to_silver_orders == "bronze_to_silver_orders"
    """


_PIPE_EXTENSION_KEYWORDS = ("tags", "add_inputs", "transform")


def _pipe_derivation(clone_of, **changes) -> PipeDerivation:
    additive = {key: changes.pop(key) for key in _PIPE_EXTENSION_KEYWORDS if key in changes}
    return PipeDerivation(
        clone_of=clone_of,
        tags=additive.get("tags"),
        add_inputs=tuple(additive.get("add_inputs") or ()),
        transform=additive.get("transform"),
        overrides=dict(changes),
    )


class DataPipes:
    dpregistry = None
    ids = _PipeIds()

    # [implementer] expose public test reset API — TASK-20260430-001
    @classmethod
    def reset(cls) -> None:
        """Reset the pipe registry. Use between tests to prevent state pollution."""
        cls.dpregistry = None
        cls.ids = _PipeIds()

    @classmethod
    def view(
        cls,
        *,
        pipeid: str,
        name: str = None,
        input_entity_ids: List[str],
        output_entity_id: str,
        sql: str = None,
        sql_file: str = None,
        tags: Dict[str, str] = None,
    ):
        """Register a SQL-driven view pipe backed by the memory entity provider.

        Pure SQL form (no decorator needed):
            DataPipes.view(
                pipeid="view.enriched",
                input_entity_ids=["bronze.orders", "bronze.customers"],
                output_entity_id="view.enriched",
                sql_file="views/enriched.sql",
            )

        With post-processing (decorator form):
            @DataPipes.view(
                pipeid="view.enriched",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.enriched",
                sql_file="views/enriched.sql",
            )
            def enriched(df):
                return df.filter(df.amount > 0)

        Input entities are registered as Spark temp views named by replacing dots
        with underscores (e.g. ``bronze.orders`` → ``bronze_orders``). The SQL
        (from ``sql_file`` or ``sql=``) references those view names. ``sql_file``
        is resolved relative to the calling module's directory.
        """
        import inspect
        from pathlib import Path as _Path

        if sql is None and sql_file is None:
            raise ValueError("DataPipes.view() requires either 'sql' or 'sql_file'")

        sql_file_abs = None
        if sql_file is not None:
            caller_file = inspect.stack()[1][1]
            sql_file_abs = str(_Path(caller_file).parent / sql_file)

        resolved_name = name or pipeid
        resolved_tags = {"pipe_type": "view", "provider_type": "memory", **(tags or {})}

        def _build_execute(post_fn=None):
            _sql = sql
            _sf = sql_file_abs
            _ids = list(input_entity_ids)

            def execute(**entity_dfs):
                from kindling.spark_config import get_or_create_spark_session

                spark = get_or_create_spark_session()
                for eid, df in zip(_ids, entity_dfs.values()):
                    df.createOrReplaceTempView(eid.replace(".", "_"))
                query = _Path(_sf).read_text() if _sf else _sql
                result = spark.sql(query)
                return post_fn(result) if post_fn is not None else result

            return execute

        def _do_register(execute_fn):
            if cls.dpregistry is None:
                try:
                    _raise_if_not_initialized("DataPipes.view", "view")
                    cls.dpregistry = GlobalInjector.get(DataPipesRegistry)
                except Exception as exc:
                    if isinstance(exc, KindlingNotInitializedError):
                        raise
                    raise KindlingNotInitializedError(
                        "A DataPipes.view() call fired before initialize() was called. "
                        "Call initialize() before importing view modules. "
                        "See your app.py register_all() for the correct order."
                    ) from exc
            cls.dpregistry.register_pipe(
                pipeid,
                name=resolved_name,
                input_entity_ids=input_entity_ids,
                output_entity_id=output_entity_id,
                output_type="memory",
                tags=resolved_tags,
                execute=execute_fn,
            )
            setattr(cls.ids, pipeid.replace(".", "_").replace("-", "_"), pipeid)

        _do_register(_build_execute())

        def decorator(func):
            _do_register(_build_execute(post_fn=func))
            return func

        return decorator

    @classmethod
    def clone(cls, pipeid, from_pipe, **changes):
        """Declare ``pipeid`` from ``from_pipe``'s raw declaration as a
        template, optionally extended in the same call.

        ``changes`` accepts the extension keywords (``tags``, ``add_inputs``,
        ``transform``) plus clone-only replacements (``name``,
        ``output_entity_id``, ``output_type``, ``use_watermark``,
        ``driving_entity_ids``). A cloned pipe keeps its own watermark state,
        keyed by the new id. Resolved when the source is registered, in any
        import order.
        """
        cls._registry_for("DataPipes.clone").derive_pipe(
            pipeid, _pipe_derivation(clone_of=from_pipe, **changes)
        )
        setattr(cls.ids, pipeid.replace(".", "_").replace("-", "_"), pipeid)
        return lambda x: x

    @classmethod
    def extend(cls, pipeid, **changes):
        """Additively extend a pipe in place: ``tags`` (later value wins),
        ``add_inputs``, and ``transform(previous_output, **added_inputs)``,
        which wraps the pipe's execute. Extensions stack in registration
        order, the last one outermost; config overlays apply on top."""
        cls._registry_for("DataPipes.extend").derive_pipe(
            pipeid, _pipe_derivation(clone_of=None, **changes)
        )
        return lambda x: x

    @classmethod
    def _registry_for(cls, operation):
        if cls.dpregistry is None:
            try:
                _raise_if_not_initialized(operation, "pipe")
                cls.dpregistry = GlobalInjector.get(DataPipesRegistry)
            except Exception as exc:
                if isinstance(exc, KindlingNotInitializedError):
                    raise
                raise KindlingNotInitializedError(
                    f"{operation} was called before initialize(). Call initialize() first."
                ) from exc
        return cls.dpregistry

    @classmethod
    def pipe(cls, **decorator_params):
        def decorator(func):
            if cls.dpregistry is None:
                try:
                    _raise_if_not_initialized("DataPipes.pipe", "pipe")
                    cls.dpregistry = GlobalInjector.get(DataPipesRegistry)
                except Exception as exc:
                    if isinstance(exc, KindlingNotInitializedError):
                        raise
                    raise KindlingNotInitializedError(
                        "A @DataPipes.pipe decorator fired before initialize() was called. "
                        "Call initialize() before importing pipe modules. "
                        "See your app.py register_all() for the correct order."
                    ) from exc
            decorator_params["execute"] = func
            required_fields = {
                field.name
                for field in fields(PipeMetadata)
                if field.default is dataclasses.MISSING
                and field.default_factory is dataclasses.MISSING
            }
            missing_fields = required_fields - decorator_params.keys()

            if missing_fields:
                raise ValueError(f"Missing required fields in pipe decorator: {missing_fields}")

            pipeid = decorator_params["pipeid"]
            del decorator_params["pipeid"]
            cls.dpregistry.register_pipe(pipeid, **decorator_params)
            setattr(cls.ids, pipeid.replace(".", "_").replace("-", "_"), pipeid)
            return func

        return decorator


class DataPipesRegistry(ABC):
    @abstractmethod
    def register_pipe(self, pipeid, **decorator_params):
        pass

    def derive_pipe(self, pipeid, derivation) -> None:
        """Apply a clone/extend derivation (see kindling.declaration_derivations)."""
        raise NotImplementedError("This registry does not support declaration derivations")

    def pending_derivations(self) -> Dict[str, str]:
        """Derivations whose source is not registered yet, by target id."""
        return {}

    @abstractmethod
    def unregister_pipe(self, pipeid):
        pass

    @abstractmethod
    def get_pipe_ids(self) -> List[str]:
        """Every registered pipe id, as a plain list.

        Implementations must return a real ``list``, never a live view
        (e.g. ``dict.keys()``) over internal state -- callers routinely
        pass this straight into ``run_datapipes``/``run_datapipes_dag``,
        which pass it on to signal handlers that mutate it in place.
        """
        pass

    @abstractmethod
    def get_pipe_definition(self, name):
        pass


class DataPipesExecution(ABC):
    """Abstract base for data pipe execution.

    Implementations MUST emit these signals:
        - datapipes.before_run: Before run_datapipes() starts
        - datapipes.after_run: After successful completion
        - datapipes.run_failed: When run_datapipes() fails
        - datapipes.before_pipe: Before each individual pipe
        - datapipes.after_pipe: After each pipe completes
        - datapipes.pipe_failed: When a pipe fails
        - datapipes.pipe_skipped: When a pipe is skipped (no data)
    """

    EMITS = [
        "datapipes.before_run",
        "datapipes.after_run",
        "datapipes.run_failed",
        "datapipes.before_pipe",
        "datapipes.after_pipe",
        "datapipes.pipe_failed",
        "datapipes.pipe_skipped",
    ]

    @abstractmethod
    def run_datapipes(self, pipes):
        pass

    @abstractmethod
    def run_datapipes_dag(self, pipes, strategy=None, **kwargs):
        pass


@GlobalInjector.singleton_autobind()
class DataPipesManager(DataPipesRegistry):
    # Identity and the execute callable are never config-overridable; every
    # other PipeMetadata field is, so new fields become overridable without
    # code changes here.
    _NON_OVERRIDABLE_FIELDS = (
        "pipeid",
        "execute",
        "stream_sink_builder",
        "stream_read_options_builder",
    )

    @inject
    def __init__(self, lp: PythonLoggerProvider):
        self.registry = {}
        # Original decorator params per pipe (shallow copies). Config overlay
        # always re-resolves from these, never from overlaid metadata, so
        # re-applying is idempotent and never accumulates.
        self._raw_params = {}
        # Compiled datapipes: config section; persisted so pipes registered
        # after bootstrap's overlay pass (workspace packages, app
        # register_all, notebook cells) are overlaid at registration.
        self._matcher = None
        # Compiled datapipes-bytag: config section -- same persistence
        # rationale as _matcher, but matches by the pipe's own declared
        # tag value instead of its id.
        self._tag_matcher = None
        # Declaration derivations by target id (see DataEntityManager).
        self._derivations = {}
        self._pending = {}
        self.logger = lp.get_logger("data_pipes_manager")
        self.logger.debug("Data pipes manager initialized ...")

    def register_pipe(self, pipeid, **decorator_params):
        if any(d.is_clone for d in self._derivations.get(pipeid, [])):
            raise DerivationError(
                f"Pipe '{pipeid}' is declared as a clone and cannot also be registered "
                "directly; drop one of the two declarations."
            )
        previous = self._raw_params.get(pipeid)
        self._raw_params[pipeid] = dict(decorator_params)
        try:
            self._rebuild(pipeid)
        except Exception:
            # Roll back to the prior valid declaration (or to none) so later
            # rebuilds of clones still see what the registry actually holds.
            if previous is None:
                del self._raw_params[pipeid]
            else:
                self._raw_params[pipeid] = previous
            raise
        self.logger.debug(f"Pipe registered: {pipeid}")

    def derive_pipe(self, pipeid, derivation) -> None:
        if derivation.is_clone:
            if derivation.clone_of == pipeid:
                raise DerivationError(f"Pipe '{pipeid}' cannot be cloned from itself.")
            if pipeid in self._raw_params:
                raise DerivationError(
                    f"Pipe '{pipeid}' is registered directly and cannot also be a clone; "
                    "use DataPipes.extend to change it in place."
                )
            if any(d.is_clone for d in self._derivations.get(pipeid, [])):
                raise DerivationError(f"Pipe '{pipeid}' already has a clone_of source.")
        # Transactional: a derivation that cannot be applied is not kept, so
        # it never poisons later rebuilds of the same declaration.
        bucket = self._derivations.setdefault(pipeid, [])
        bucket.append(derivation)
        try:
            self._rebuild(pipeid)
        except Exception:
            bucket.remove(derivation)
            if not bucket:
                del self._derivations[pipeid]
            raise

    def derivations_for(self, pipeid) -> List[Any]:
        """The derivation chain applied to ``pipeid``, in order."""
        return list(self._derivations.get(pipeid, []))

    def pending_derivations(self) -> Dict[str, str]:
        return dict(self._pending)

    def unregister_pipe(self, pipeid):
        self.registry.pop(pipeid, None)
        self._raw_params.pop(pipeid, None)
        self._derivations.pop(pipeid, None)
        self._pending.pop(pipeid, None)
        self._invalidate_clones_of(pipeid)
        self.logger.debug(f"Pipe unregistered: {pipeid}")

    def _invalidate_clones_of(self, pipeid) -> None:
        """A clone whose template disappears becomes unresolved again rather
        than running on its last built execute; transitively."""
        for target, derivations in list(self._derivations.items()):
            if any(d.clone_of == pipeid for d in derivations) and target in self.registry:
                del self.registry[target]
                self._pending[target] = self._pending_reason(target)
                self._invalidate_clones_of(target)

    def _declared_ids(self) -> List[str]:
        ids = list(self._raw_params)
        for target, derivations in self._derivations.items():
            if target not in self._raw_params and any(d.is_clone for d in derivations):
                ids.append(target)
        return ids

    def _effective_raw_params(self, pipeid, _visiting=None):
        visiting = set(_visiting or ())
        if pipeid in visiting:
            raise DerivationError(f"Pipe derivations form a cycle through '{pipeid}'.")
        visiting.add(pipeid)
        derivations = list(self._derivations.get(pipeid, []))
        clones = [d for d in derivations if d.is_clone]
        owner = f"pipe '{pipeid}'"
        if clones:
            source_params = self._effective_raw_params(clones[0].clone_of, visiting)
            if source_params is None:
                return None
            params = apply_pipe_derivation(source_params, clones[0], owner)
            rest = [d for d in derivations if not d.is_clone]
        else:
            if pipeid not in self._raw_params:
                return None
            params = dict(self._raw_params[pipeid])
            rest = derivations
        for derivation in rest:
            params = apply_pipe_derivation(params, derivation, owner)
        return params

    def _rebuild(self, pipeid) -> None:
        """Rebuild ``pipeid`` and every clone derived from it atomically (see
        DataEntityManager._rebuild)."""
        staged: Dict[str, Any] = {}
        self._stage(pipeid, staged)
        for target, metadata in staged.items():
            if metadata is None:
                # Pending again (source removed or retargeted by a reload):
                # stale metadata must not keep the id alive.
                self.registry.pop(target, None)
                self._pending[target] = self._pending_reason(target)
                continue
            self._pending.pop(target, None)
            self.registry[target] = metadata

    def _stage(self, pipeid, staged: Dict[str, Any]) -> None:
        params = self._effective_raw_params(pipeid)
        staged[pipeid] = None if params is None else self._build_validated_metadata(pipeid, params)
        for target, derivations in list(self._derivations.items()):
            if target != pipeid and target not in staged:
                if any(d.clone_of == pipeid for d in derivations):
                    self._stage(target, staged)

    def _pending_reason(self, pipeid) -> str:
        missing = next(
            (d.clone_of for d in self._derivations.get(pipeid, []) if d.is_clone), pipeid
        )
        if missing != pipeid:
            return f"waiting for '{missing}' to be registered"
        return "extension declared before the pipe itself"

    def _apply_config_derivations(self, section) -> None:
        for target in list(self._derivations):
            self._derivations[target] = [
                d for d in self._derivations[target] if d.source != "config"
            ]
            if not self._derivations[target]:
                del self._derivations[target]
        for pipeid, entry in derivation_entries(section).items():
            if "add_columns" in entry:
                raise DerivationError(
                    f"datapipes entry '{pipeid}': add_columns applies to entities, not pipes."
                )
            derivation = PipeDerivation(
                clone_of=entry.get("clone_of"),
                add_inputs=tuple(entry.get("add_inputs") or ()),
                source="config",
            )
            if derivation.is_clone and pipeid in self._raw_params:
                raise DerivationError(
                    f"Config declares pipe '{pipeid}' as clone_of '{derivation.clone_of}', "
                    "but it is also registered in code."
                )
            if derivation.is_clone and any(d.is_clone for d in self._derivations.get(pipeid, [])):
                raise DerivationError(
                    f"Config declares pipe '{pipeid}' as clone_of '{derivation.clone_of}', "
                    "but code already clones it from another source."
                )
            self._derivations.setdefault(pipeid, []).append(derivation)

    def apply_config_overrides(self, config_service: ConfigService) -> None:
        """Overlay the ``datapipes:``/``datapipes-bytag:`` config sections
        onto registered pipes.

        Rebuilds every registered pipe from its original decorator params
        through ``datapipes-bytag:``'s tag-value rules first, then
        ``datapipes:``'s id-glob patterns (``ConfigPatternMatcher``/
        ``TagRuleMatcher`` semantics: mappings deep-merge, scalars and lists
        replace, exact > single-wildcard > multi-wildcard for id/tag-value
        patterns). Tag rules apply first so a specific ``datapipes:`` entry
        can still override a broader tag-based default for one pipe. A
        missing or empty section compiles to a matcher with zero
        rules/patterns, making that pass a structural no-op. Both matchers
        persist on the manager so later registrations self-overlay.

        Idempotent and safely re-callable (hot reload: ``reload()`` config,
        then call again). Not synchronized with running DAGs — a concurrent
        run may observe a mix of old and new metadata across pipes.
        """
        section = config_service.get("datapipes")
        self._apply_config_derivations(section)
        self._matcher = ConfigPatternMatcher(strip_derivation_keys(section))
        self._tag_matcher = TagRuleMatcher(config_service.get("datapipes-bytag"))
        declared = set(self._declared_ids())
        for stale in [pipeid for pipeid in self.registry if pipeid not in declared]:
            del self.registry[stale]
        for target in list(self._pending):
            if target not in self._derivations:
                del self._pending[target]
        for pipeid in declared:
            self._rebuild(pipeid)
        self.logger.debug(f"Config overrides applied to {len(self._raw_params)} pipe(s)")

    def resolve_secret_tags(self, secret_provider) -> List[str]:
        """Resolve ``@secret:``/``@secret `` references embedded directly in
        a pipe's own ``tags=`` registration param. See
        ``DataEntityManager.resolve_secret_tags`` for the full rationale --
        these never pass through Dynaconf's config tree, so they need a
        separate resolution pass distinct from ``dataentities:``/
        ``datapipes:`` config-overlay-sourced secrets.

        Mutates ``self._raw_params`` in place so a subsequent
        ``apply_config_overrides()`` call re-derives metadata with the
        resolved values. Returns ``"<pipeid>.tags.<key>"`` paths that failed
        to resolve (never values).
        """
        from kindling.config_loaders import (
            _is_unresolved_secret_reference,
            resolve_secret_value,
        )

        failures: List[str] = []
        for pipeid, raw_params in self._raw_params.items():
            tags = raw_params.get("tags")
            if not isinstance(tags, dict):
                continue
            for key, value in list(tags.items()):
                if not _is_unresolved_secret_reference(value):
                    continue
                try:
                    tags[key] = resolve_secret_value(value, secret_provider)
                except Exception:
                    failures.append(f"{pipeid}.tags.{key}")
        touched = []
        for pipeid, derivations in self._derivations.items():
            for index, derivation in enumerate(derivations):
                if not derivation.tags:
                    continue
                resolved = dict(derivation.tags)
                changed = False
                for key, value in resolved.items():
                    if not _is_unresolved_secret_reference(value):
                        continue
                    try:
                        resolved[key] = resolve_secret_value(value, secret_provider)
                        changed = True
                    except Exception:
                        failures.append(f"{pipeid}.tags.{key}")
                if changed:
                    derivations[index] = dataclasses.replace(derivation, tags=resolved)
                    touched.append(pipeid)
        for pipeid in touched:
            if pipeid not in self._pending:
                self._rebuild(pipeid)
        return failures

    def _build_metadata(self, pipeid, raw_params):
        """Construct PipeMetadata from raw decorator params plus any config
        overrides matching the pipe's own tags (``datapipes-bytag:``) or its
        id (``datapipes:``). Tag rules apply first, id-glob patterns apply
        on top (no matchers yet -> raw as-is)."""
        if self._matcher is None and self._tag_matcher is None:
            return PipeMetadata(pipeid, **raw_params)

        base = {
            key: value
            for key, value in raw_params.items()
            if key not in self._NON_OVERRIDABLE_FIELDS
        }
        if self._tag_matcher is not None:
            pipe_tags = raw_params.get("tags") or {}
            base = self._tag_matcher.resolve_overrides(pipe_tags, base)
        resolved = self._matcher.resolve_overrides(pipeid, base) if self._matcher else base
        overridable = {field.name for field in fields(PipeMetadata)} - set(
            self._NON_OVERRIDABLE_FIELDS
        )
        params = {}
        dropped = []
        for key, value in resolved.items():
            if key in self._NON_OVERRIDABLE_FIELDS:
                dropped.append(key)
            elif key in overridable or key in raw_params:
                params[key] = value
            else:
                # Underscore keys (_enabled, _remove_tags, ...) ride along
                # inertly until tag management interprets them; anything else
                # is an unknown config key. Neither reaches the dataclass.
                dropped.append(key)
        if dropped:
            self.logger.debug(
                f"Pipe {pipeid}: config override keys not applied to metadata: {sorted(dropped)}"
            )
        for key in self._NON_OVERRIDABLE_FIELDS:
            if key in raw_params:
                params[key] = raw_params[key]
        return PipeMetadata(pipeid, **params)

    def _build_validated_metadata(self, pipeid, raw_params):
        try:
            return self._build_metadata(pipeid, raw_params)
        except ValueError as error:
            if self._has_matching_config_override(pipeid, raw_params):
                raise ValueError(
                    f"Config overrides applied to pipe '{pipeid}' "
                    f"produced invalid metadata: {error}"
                ) from error
            raise

    def _has_matching_config_override(self, pipeid, raw_params):
        id_override = self._matcher is not None and self._matcher.get_matching_overrides(pipeid)
        tag_override = self._tag_matcher is not None and self._tag_matcher.get_matching_overrides(
            raw_params.get("tags") or {}
        )
        return bool(id_override or tag_override)

    def get_pipe_ids(self) -> List[str]:
        return list(self.registry.keys())

    def get_pipe_definition(self, name):
        if name in self._pending:
            raise DerivationError(f"Pipe '{name}' is not available: {self._pending[name]}.")
        return self.registry.get(name)


@GlobalInjector.singleton_autobind()
class DataPipesExecuter(DataPipesExecution, SignalEmitter):
    """Executes registered data pipes with signal emissions."""

    @inject
    def __init__(
        self,
        lp: PythonLoggerProvider,
        dpe: DataEntityRegistry,
        dpr: DataPipesRegistry,
        erps: EntityReadPersistStrategy,
        tp: SparkTraceProvider,
        signal_provider: SignalProvider = None,
        config: ConfigService = None,
    ):
        self._init_signal_emitter(signal_provider)
        self.erps = erps
        self.dpr = dpr
        self.dpe = dpe
        self.logger = lp.get_logger("data_pipes_executer")
        self.tp = tp
        self._trace_gates = tracing_gates(config)

    def run_datapipes(
        self,
        pipes: List[str],
        use_dag: bool = False,
        dag_strategy: Optional[Any] = None,
        no_watermark: bool = False,
        entity_tags: Optional[Dict[str, Dict[str, str]]] = None,
        **dag_kwargs,
    ):
        """Execute a list of pipes with signal emissions.

        Args:
            pipes: List of pipe IDs to execute
            use_dag: If True, delegate execution to DAG orchestrator mode
            dag_strategy: Optional DAG execution strategy override
            no_watermark: If True, disable watermark reads/writes for this run
            entity_tags: Optional per-run entity tag overrides
                (entity id -> partial tag dict), applied for this run only —
                the JIT-parameter channel for values like a provider read
                window during a backfill loop. Overrides win over declared
                tags and config-level set_entity_tags for the duration of
                the call, then restore.
            **dag_kwargs: Additional DAG execution options
        """
        # Enforce the List[str] contract the signature promises: callers
        # routinely pass registry.get_pipe_ids() directly (a dict_keys view,
        # not a list), which downstream code -- signal handlers mutating
        # pipe_ids in place, index-based access -- cannot assume.
        pipes = list(pipes)
        if use_dag:
            return self.run_datapipes_dag(
                pipes,
                strategy=dag_strategy,
                no_watermark=no_watermark,
                entity_tags=entity_tags,
                **dag_kwargs,
            )

        if entity_tags:
            with self.dpe.tag_overrides(entity_tags):
                return self._run_datapipes_sequential(pipes, no_watermark)
        return self._run_datapipes_sequential(pipes, no_watermark)

    def _run_datapipes_sequential(self, pipes: List[str], no_watermark: bool = False):

        run_id = str(uuid.uuid4())
        start_time = time.time()
        success_count = 0
        failed_pipes = []
        skipped_pipes = []

        # Emit before_run signal
        self.emit("datapipes.before_run", pipe_ids=pipes, pipe_count=len(pipes), run_id=run_id)

        pipe_entity_reader = self.erps.create_pipe_entity_reader
        pipe_activator = self.erps.create_pipe_persist_activator

        try:
            # reraise=True: a swallowed span exception would leave the failed
            # run looking successful to the caller.
            run_span = (
                self.tp.span(
                    component=COMPONENT_PIPES,
                    operation="run",
                    details={"run_id": run_id, "pipe_count": len(pipes)},
                    reraise=True,
                )
                if self._trace_gates.minimal
                else nullcontext()
            )
            with run_span:
                for index, pipeid in enumerate(pipes):
                    pipe = self.dpr.get_pipe_definition(pipeid)
                    if no_watermark and pipe.use_watermark:
                        pipe = dataclasses.replace(pipe, use_watermark=False)
                    pipe_start = time.time()

                    # Emit before_pipe signal
                    self.emit(
                        "datapipes.before_pipe",
                        pipe_id=pipeid,
                        pipe_name=pipe.name,
                        pipe_index=index,
                        run_id=run_id,
                    )

                    try:
                        # Whitelisted attributes only — pipe.tags may carry
                        # credential references and must never be exported
                        # wholesale as span attributes.
                        pipe_span = (
                            self.tp.span(
                                operation="pipe.run",
                                component=COMPONENT_PIPES,
                                details={
                                    "pipe_id": pipeid,
                                    "pipe_name": pipe.name,
                                    "run_id": run_id,
                                },
                                reraise=True,
                            )
                            if self._trace_gates.minimal
                            else nullcontext()
                        )
                        with pipe_span:
                            was_skipped = self._execute_datapipe(
                                pipe_entity_reader(pipe), pipe_activator(pipe), pipe
                            )

                        pipe_duration = time.time() - pipe_start

                        if was_skipped:
                            skipped_pipes.append(pipeid)
                            self.emit(
                                "datapipes.pipe_skipped",
                                pipe_id=pipeid,
                                pipe_name=pipe.name,
                                skip_reason="no_data",
                                run_id=run_id,
                            )
                        else:
                            success_count += 1
                            # Emit after_pipe signal
                            self.emit(
                                "datapipes.after_pipe",
                                pipe_id=pipeid,
                                pipe_name=pipe.name,
                                duration_seconds=pipe_duration,
                                run_id=run_id,
                            )

                    except Exception as e:
                        pipe_duration = time.time() - pipe_start
                        failed_pipes.append(pipeid)

                        # Emit pipe_failed signal
                        self.emit(
                            "datapipes.pipe_failed",
                            pipe_id=pipeid,
                            pipe_name=pipe.name,
                            error=str(e),
                            error_type=type(e).__name__,
                            duration_seconds=pipe_duration,
                            run_id=run_id,
                        )
                        raise

            total_duration = time.time() - start_time

            # Emit after_run signal
            self.emit(
                "datapipes.after_run",
                pipe_ids=pipes,
                success_count=success_count,
                skipped_count=len(skipped_pipes),
                failed_count=len(failed_pipes),
                duration_seconds=total_duration,
                run_id=run_id,
            )

        except Exception as e:
            total_duration = time.time() - start_time

            # Emit run_failed signal
            self.emit(
                "datapipes.run_failed",
                pipe_ids=pipes,
                failed_pipe=failed_pipes[-1] if failed_pipes else None,
                success_count=success_count,
                error=str(e),
                error_type=type(e).__name__,
                duration_seconds=total_duration,
                run_id=run_id,
            )
            raise

    def run_datapipes_dag(
        self,
        pipes: List[str],
        strategy: Optional[Any] = None,
        parallel: Any = UNSET,  # bool | UNSET
        max_workers: Any = UNSET,  # int | UNSET
        error_strategy: Any = UNSET,  # ErrorStrategy | UNSET
        pipe_timeout: Any = UNSET,  # float | None (no timeout) | UNSET
        streaming_options: Optional[Dict[str, Any]] = None,
        auto_cache: Any = UNSET,  # bool | UNSET
        no_watermark: bool = False,
        retry_attempts: Any = UNSET,  # int | UNSET
        retry_interval_seconds: Any = UNSET,  # float | UNSET
        entity_tags: Optional[Dict[str, Dict[str, str]]] = None,
    ):
        """Execute pipes via DAG planning/generation execution facade.

        Options left UNSET resolve from `kindling.execution.*` config;
        passed values override config just-in-time (an explicit
        ``pipe_timeout=None`` disables the timeout even when config sets one).
        ``entity_tags`` applies run-scoped entity tag overrides (see
        ``run_datapipes``).
        """
        from contextlib import nullcontext

        from kindling.execution_orchestrator import ExecutionOrchestrator

        # Enforce the List[str] contract the signature promises: this is a
        # public entry point callers invoke directly (not only via
        # run_datapipes(use_dag=True)), and registry.get_pipe_ids() -- a
        # dict_keys view, not a list -- is a common way to build the pipe
        # list. before_run subscribers that mutate pipe_ids in place (e.g.
        # the temporal extension's autocollapse hook) require a real list.
        pipes = list(pipes)

        orchestrator = GlobalInjector.get(ExecutionOrchestrator)
        overrides = self.dpe.tag_overrides(entity_tags) if entity_tags else nullcontext()
        with overrides:
            # Mirrors the emission in _run_datapipes_sequential: DAG-mode runs
            # never reach that method, so without this, before_run subscribers
            # (e.g. the temporal extension's autocollapse hook) would never see
            # a DAG-mode run at all. Emitted inside the tag_overrides context
            # (like the sequential path emits inside run_datapipes' override)
            # so before_run subscribers observe the same overridden entity
            # tags regardless of run mode.
            # delegated_to_orchestrator: the run's executor id is the one
            # ExecutionOrchestrator's orchestrator.execution_started carries,
            # not this run_id (the runtime manifest records only that one).
            self.emit(
                "datapipes.before_run",
                pipe_ids=pipes,
                pipe_count=len(pipes),
                run_id=str(uuid.uuid4()),
                delegated_to_orchestrator=True,
            )

            return orchestrator.execute(
                pipe_ids=pipes,
                strategy=strategy,
                parallel=parallel,
                max_workers=max_workers,
                error_strategy=error_strategy,
                pipe_timeout=pipe_timeout,
                streaming_options=streaming_options,
                auto_cache=auto_cache,
                no_watermark=no_watermark,
                retry_attempts=retry_attempts,
                retry_interval_seconds=retry_interval_seconds,
            )

    def _execute_datapipe(
        self,
        entity_reader: Callable[[str], DataFrame],
        activator: Callable[[DataFrame], None],
        pipe: PipeMetadata,
    ) -> bool:
        """Execute a single data pipe.

        Args:
            entity_reader: Function to read source entities
            activator: Function to persist the result
            pipe: Pipe metadata

        Returns:
            True if pipe was skipped (no data), False otherwise
        """
        input_entities = self._populate_source_dict(entity_reader, pipe)
        self.logger.debug(f"Prepping data pipe: {pipe.pipeid}")
        if not driving_reads_all_empty(pipe, input_entities):
            self.logger.debug(f"Executing data pipe: {pipe.pipeid}")
            processedDf = pipe.execute(**input_entities)
            activator(processedDf)
            return False  # Not skipped
        else:
            self.logger.debug(f"Skipping data pipe: {pipe.pipeid}")
            return True  # Skipped

    def _populate_source_dict(
        self, entity_reader: Callable[[str], DataFrame], pipe
    ) -> dict[str, DataFrame]:
        result = {}
        driving = set(resolve_driving_entity_ids(pipe))
        for entity_id in pipe.input_entity_ids:
            # Driving-source convention: driving_entity_ids declares the
            # source-of-truth inputs instead of inferring them from position.
            # When omitted, the driving set resolves to [input_entity_ids[0]],
            # preserving the current single-driving default. Pipes skip only
            # when all driving reads are empty, not when input 0 is empty. See
            # WatermarkAspect (kindling.watermarking) for the write side.
            key = entity_id.replace(".", "_")
            result[key] = entity_reader(
                self.dpe.get_entity_definition(entity_id),
                pipe.use_watermark and entity_id in driving,
            )
        return result


class StageProcessingService(ABC):
    @abstractmethod
    def execute(
        self,
        stage: str,
        stage_description: str,
        stage_details: Dict,
        layer: str,
        preprocessor: Callable,
    ):
        pass
