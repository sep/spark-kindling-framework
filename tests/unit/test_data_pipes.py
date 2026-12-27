"""Unit tests for kindling.data_pipes module.

Tests the pipe registration system, metadata handling, and the DataPipesManager.
"""

from dataclasses import fields
from types import SimpleNamespace
from typing import Callable, Dict, List, Optional
from unittest.mock import MagicMock, Mock, call, patch

import pytest
from kindling.data_entities import KindlingNotInitializedError
from kindling.data_pipes import (
    DataPipes,
    DataPipesExecuter,
    DataPipesExecution,
    DataPipesManager,
    DataPipesRegistry,
    EntityReadPersistStrategy,
    PipeMetadata,
    StageProcessingService,
    resolve_driving_entity_ids,
)
from kindling.injection import GlobalInjector

from tests.unit.driving_entity_execution_matrix import (
    DRIVING_ENTITY_EXECUTION_CASES,
    assert_driving_entity_execution_case,
    build_entity_reader_for_case,
    build_execution_result,
    build_pipe_for_case,
    driving_entity_case_id,
)


class TestPipeMetadata:
    """Tests for PipeMetadata dataclass"""

    def test_pipe_metadata_has_required_fields(self):
        """Test that PipeMetadata has all required fields"""
        metadata_fields = {field.name for field in fields(PipeMetadata)}
        expected_fields = {
            "pipeid",
            "name",
            "execute",
            "tags",
            "input_entity_ids",
            "output_entity_id",
            "output_type",
            "use_watermark",
            "driving_entity_ids",
            "stream_sink_builder",
            "stream_read_options_builder",
        }

        assert (
            metadata_fields == expected_fields
        ), f"PipeMetadata fields mismatch. Expected: {expected_fields}, Got: {metadata_fields}"

    def test_pipe_metadata_field_types(self):
        """Test that PipeMetadata fields have correct type annotations"""
        field_annotations = PipeMetadata.__annotations__

        assert "pipeid" in field_annotations
        assert "name" in field_annotations
        assert "execute" in field_annotations
        assert "tags" in field_annotations
        assert "input_entity_ids" in field_annotations
        assert "output_entity_id" in field_annotations
        assert "output_type" in field_annotations
        assert "driving_entity_ids" in field_annotations

        # Check collection types
        assert field_annotations["execute"] == Callable
        assert field_annotations["tags"] == Dict[str, str]
        assert field_annotations["input_entity_ids"] == List[str]
        assert field_annotations["driving_entity_ids"] == Optional[List[str]]

    def test_pipe_metadata_creation(self):
        """Test creating a PipeMetadata instance with all fields"""

        def sample_func(df1, df2):
            return df1

        metadata = PipeMetadata(
            pipeid="test_pipe",
            name="Test Pipe",
            execute=sample_func,
            tags={"env": "test", "version": "1.0"},
            input_entity_ids=["entity1", "entity2"],
            output_entity_id="output_entity",
            output_type="delta",
        )

        assert metadata.pipeid == "test_pipe"
        assert metadata.name == "Test Pipe"
        assert metadata.execute == sample_func
        assert metadata.tags == {"env": "test", "version": "1.0"}
        assert metadata.input_entity_ids == ["entity1", "entity2"]
        assert metadata.driving_entity_ids is None
        assert metadata.output_entity_id == "output_entity"
        assert metadata.output_type == "delta"

    def test_pipe_metadata_accepts_declared_driving_entities(self):
        def sample_func(df1, df2):
            return df1

        metadata = PipeMetadata(
            pipeid="test_pipe",
            name="Test Pipe",
            execute=sample_func,
            tags={},
            input_entity_ids=["entity1", "entity2"],
            output_entity_id="output_entity",
            output_type="delta",
            driving_entity_ids=["entity2", "entity1"],
        )

        assert metadata.driving_entity_ids == ["entity2", "entity1"]

    def test_pipe_metadata_with_lambda(self):
        """Test PipeMetadata with lambda function"""

        def lambda_func(x):
            return x

        metadata = PipeMetadata(
            pipeid="lambda_pipe",
            name="Lambda Pipe",
            execute=lambda_func,
            tags={},
            input_entity_ids=["input"],
            output_entity_id="output",
            output_type="parquet",
        )

        assert callable(metadata.execute)
        assert metadata.execute(5) == 5

    def test_pipe_metadata_empty_collections(self):
        """Test PipeMetadata with empty lists and dicts"""

        def empty_func():
            pass

        metadata = PipeMetadata(
            pipeid="minimal_pipe",
            name="Minimal Pipe",
            execute=empty_func,
            tags={},
            input_entity_ids=[],
            output_entity_id="",
            output_type="",
        )

        assert metadata.tags == {}
        assert metadata.input_entity_ids == []


class TestDrivingEntityResolution:
    """Tests for resolving pipe driving entity ids."""

    def test_omitted_driving_entity_ids_default_to_first_input(self):
        pipe = SimpleNamespace(input_entity_ids=["entity1", "entity2"])

        assert resolve_driving_entity_ids(pipe) == ["entity1"]

    def test_none_driving_entity_ids_default_to_first_input(self):
        pipe = SimpleNamespace(
            input_entity_ids=["entity1", "entity2"],
            driving_entity_ids=None,
        )

        assert resolve_driving_entity_ids(pipe) == ["entity1"]

    def test_declared_driving_entity_ids_preserve_order(self):
        pipe = SimpleNamespace(
            input_entity_ids=["entity1", "entity2", "entity3"],
            driving_entity_ids=["entity3", "entity1"],
        )

        assert resolve_driving_entity_ids(pipe) == ["entity3", "entity1"]

    def test_zero_inputs_resolve_to_empty_list(self):
        pipe = SimpleNamespace(input_entity_ids=[])

        assert resolve_driving_entity_ids(pipe) == []

    def test_mock_driving_entity_ids_attribute_resolves_to_default(self):
        pipe = Mock()
        pipe.input_entity_ids = ["entity1", "entity2"]
        pipe.driving_entity_ids = Mock()

        assert resolve_driving_entity_ids(pipe) == ["entity1"]

    def test_string_driving_entity_ids_does_not_resolve_to_characters(self):
        pipe = SimpleNamespace(
            input_entity_ids=["entity1", "entity2"],
            driving_entity_ids="entity2",
        )

        assert resolve_driving_entity_ids(pipe) == ["entity1"]


class TestDataPipesManager:
    """Tests for DataPipesManager class"""

    def test_initialization(self):
        """Test DataPipesManager initialization"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        assert hasattr(manager, "registry")
        assert isinstance(manager.registry, dict)
        assert len(manager.registry) == 0
        assert hasattr(manager, "logger")
        mock_logger_provider.get_logger.assert_called_once_with("data_pipes_manager")
        mock_logger.debug.assert_called()

    def test_register_pipe(self):
        """Test registering a pipe"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        def test_func(df):
            return df

        manager.register_pipe(
            "test_pipe",
            name="Test Pipe",
            execute=test_func,
            tags={"env": "test"},
            input_entity_ids=["input1"],
            output_entity_id="output1",
            output_type="delta",
        )

        assert "test_pipe" in manager.registry
        pipe = manager.registry["test_pipe"]
        assert isinstance(pipe, PipeMetadata)
        assert pipe.pipeid == "test_pipe"
        assert pipe.name == "Test Pipe"
        assert pipe.execute == test_func
        mock_logger.debug.assert_any_call("Pipe registered: test_pipe")

    def test_register_multiple_pipes(self):
        """Test registering multiple pipes"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        for i in range(3):
            manager.register_pipe(
                f"pipe{i}",
                name=f"Pipe {i}",
                execute=lambda x: x,
                tags={},
                input_entity_ids=[],
                output_entity_id=f"output{i}",
                output_type="delta",
            )

        assert len(manager.registry) == 3
        assert "pipe0" in manager.registry
        assert "pipe1" in manager.registry
        assert "pipe2" in manager.registry

    def test_register_pipe_overwrites_existing(self):
        """Test that registering a pipe with same ID overwrites the previous one"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        # Register first version
        manager.register_pipe(
            "test_pipe",
            name="First Version",
            execute=lambda: 1,
            tags={"version": "1"},
            input_entity_ids=["input1"],
            output_entity_id="output1",
            output_type="delta",
        )

        # Register second version
        manager.register_pipe(
            "test_pipe",
            name="Second Version",
            execute=lambda: 2,
            tags={"version": "2"},
            input_entity_ids=["input2"],
            output_entity_id="output2",
            output_type="parquet",
        )

        assert len(manager.registry) == 1
        pipe = manager.registry["test_pipe"]
        assert pipe.name == "Second Version"
        assert pipe.tags == {"version": "2"}

    def test_register_pipe_rejects_empty_driving_entity_ids(self):
        """Test registration rejects present-but-empty driving_entity_ids."""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        with pytest.raises(ValueError) as exc_info:
            manager.register_pipe(
                "test_pipe",
                name="Test Pipe",
                execute=lambda: None,
                tags={},
                input_entity_ids=["entity1"],
                output_entity_id="output",
                output_type="delta",
                driving_entity_ids=[],
            )

        message = str(exc_info.value)
        assert "test_pipe" in message
        assert "driving_entity_ids" in message

    def test_register_pipe_rejects_driving_entity_ids_outside_inputs(self):
        """Test registration rejects driving ids absent from input_entity_ids."""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        with pytest.raises(ValueError) as exc_info:
            manager.register_pipe(
                "test_pipe",
                name="Test Pipe",
                execute=lambda: None,
                tags={},
                input_entity_ids=["entity1", "entity2"],
                output_entity_id="output",
                output_type="delta",
                driving_entity_ids=["entity2", "missing.entity"],
            )

        message = str(exc_info.value)
        assert "test_pipe" in message
        assert "missing.entity" in message

    def test_get_pipe_ids_empty(self):
        """Test getting pipe IDs from empty registry"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        pipe_ids = manager.get_pipe_ids()
        assert len(list(pipe_ids)) == 0

    def test_get_pipe_ids(self):
        """Test getting pipe IDs"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        for i in range(3):
            manager.register_pipe(
                f"pipe{i}",
                name=f"Pipe {i}",
                execute=lambda: None,
                tags={},
                input_entity_ids=[],
                output_entity_id="",
                output_type="",
            )

        pipe_ids = list(manager.get_pipe_ids())
        assert len(pipe_ids) == 3
        assert "pipe0" in pipe_ids
        assert "pipe1" in pipe_ids
        assert "pipe2" in pipe_ids

    def test_get_pipe_definition_nonexistent(self):
        """Test getting definition for non-existent pipe"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        result = manager.get_pipe_definition("nonexistent")
        assert result is None

    def test_get_pipe_definition_existing(self):
        """Test getting definition for existing pipe"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        def test_func():
            return "test"

        manager.register_pipe(
            "test_pipe",
            name="Test Pipe",
            execute=test_func,
            tags={"env": "test"},
            input_entity_ids=["input"],
            output_entity_id="output",
            output_type="delta",
        )

        pipe = manager.get_pipe_definition("test_pipe")
        assert pipe is not None
        assert isinstance(pipe, PipeMetadata)
        assert pipe.pipeid == "test_pipe"
        assert pipe.name == "Test Pipe"
        assert pipe.execute == test_func

    def test_implements_data_pipes_registry_interface(self):
        """Test that DataPipesManager implements DataPipesRegistry interface"""
        assert issubclass(DataPipesManager, DataPipesRegistry)

        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)
        assert callable(manager.register_pipe)
        assert callable(manager.get_pipe_ids)
        assert callable(manager.get_pipe_definition)


class TestDataPipesDecorator:
    """Tests for DataPipes.pipe decorator"""

    def setup_method(self):
        """Reset DataPipes.dpregistry before each test"""
        DataPipes.dpregistry = None

    def test_reset_clears_pipe_registry_reference(self):
        """Test that reset clears cached pipe registry state."""
        DataPipes.dpregistry = MagicMock()

        DataPipes.reset()

        assert DataPipes.dpregistry is None

    def test_pipe_before_initialize_raises_kindling_error(self):
        """Test pipe decorator raises clear error before framework initialization."""
        injector = MagicMock()
        injector.get.return_value.get_service.return_value = None

        with (
            patch.object(GlobalInjector, "get_injector", return_value=injector),
            pytest.raises(KindlingNotInitializedError) as exc_info,
        ):

            @DataPipes.pipe(
                pipeid="test_pipe",
                name="Test Pipe",
                tags={},
                input_entity_ids=[],
                output_entity_id="output",
                output_type="delta",
            )
            def test_func():
                pass

        message = str(exc_info.value)
        assert "initialize()" in message
        assert "register_all()" in message

    def test_pipe_before_initialize_does_not_double_wrap_kindling_error(self):
        """Test pipe decorator does not chain duplicate initialization errors."""
        injector = MagicMock()
        injector.get.return_value.get_service.return_value = None

        with (
            patch.object(GlobalInjector, "get_injector", return_value=injector),
            pytest.raises(KindlingNotInitializedError) as exc_info,
        ):

            @DataPipes.pipe(
                pipeid="test_pipe",
                name="Test Pipe",
                tags={},
                input_entity_ids=[],
                output_entity_id="output",
                output_type="delta",
            )
            def test_func():
                pass

        assert not isinstance(exc_info.value.__cause__, KindlingNotInitializedError)

    def test_decorator_validates_required_fields(self):
        """Test that decorator validates all required fields are present"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        # Missing all fields except pipeid
        with pytest.raises(ValueError) as exc_info:

            @DataPipes.pipe(pipeid="test_pipe")
            def test_func():
                pass

        error_message = str(exc_info.value)
        assert "Missing required fields" in error_message
        assert "name" in error_message
        assert "tags" in error_message
        assert "input_entity_ids" in error_message
        assert "output_entity_id" in error_message
        assert "output_type" in error_message
        assert "driving_entity_ids" not in error_message

    def test_decorator_validates_partial_missing_fields(self):
        """Test that decorator validates when some fields are missing"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        with pytest.raises(ValueError) as exc_info:

            @DataPipes.pipe(pipeid="test_pipe", name="Test Pipe", tags={})
            def test_func():
                pass

        error_message = str(exc_info.value)
        assert "Missing required fields" in error_message
        assert "input_entity_ids" in error_message
        assert "output_entity_id" in error_message

    def test_decorator_successful_registration(self):
        """Test successful pipe registration with all required fields"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        @DataPipes.pipe(
            pipeid="test_pipe",
            name="Test Pipe",
            tags={"env": "test"},
            input_entity_ids=["entity1", "entity2"],
            output_entity_id="output_entity",
            output_type="delta",
        )
        def test_func(entity1, entity2):
            return entity1

        # Should call register_pipe on the registry
        mock_registry.register_pipe.assert_called_once()
        call_args = mock_registry.register_pipe.call_args
        assert call_args[0][0] == "test_pipe"
        assert call_args[1]["name"] == "Test Pipe"
        assert call_args[1]["execute"] == test_func

    def test_decorator_accepts_driving_entity_ids(self):
        """Test pipe decorator passes through declared driving_entity_ids."""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        @DataPipes.pipe(
            pipeid="test_pipe",
            name="Test Pipe",
            tags={"env": "test"},
            input_entity_ids=["entity1", "entity2"],
            output_entity_id="output_entity",
            output_type="delta",
            driving_entity_ids=["entity2"],
        )
        def test_func(entity1, entity2):
            return entity1

        call_args = mock_registry.register_pipe.call_args
        assert call_args[1]["driving_entity_ids"] == ["entity2"]

    def test_decorator_returns_original_function(self):
        """Test that decorator returns the original function"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        @DataPipes.pipe(
            pipeid="test_pipe",
            name="Test Pipe",
            tags={},
            input_entity_ids=[],
            output_entity_id="output",
            output_type="delta",
        )
        def test_func(x):
            return x * 2

        # Function should still be callable
        assert callable(test_func)
        assert test_func(5) == 10

    def test_decorator_adds_execute_parameter(self):
        """Test that decorator adds execute parameter with the decorated function"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        def my_function():
            return "result"

        decorated = DataPipes.pipe(
            pipeid="test_pipe",
            name="Test Pipe",
            tags={},
            input_entity_ids=[],
            output_entity_id="output",
            output_type="delta",
        )(my_function)

        call_kwargs = mock_registry.register_pipe.call_args[1]
        assert "execute" in call_kwargs
        assert call_kwargs["execute"] == my_function

    def test_decorator_removes_pipeid_from_params(self):
        """Test that decorator removes pipeid before passing to register_pipe"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        @DataPipes.pipe(
            pipeid="test_pipe",
            name="Test Pipe",
            tags={},
            input_entity_ids=[],
            output_entity_id="output",
            output_type="delta",
        )
        def test_func():
            pass

        call_args = mock_registry.register_pipe.call_args
        assert call_args[0][0] == "test_pipe"
        assert "pipeid" not in call_args[1]

    def test_decorator_lazy_initializes_registry(self):
        """Test that decorator lazily initializes registry from GlobalInjector"""
        DataPipes.dpregistry = None

        mock_registry = MagicMock()
        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):

            @DataPipes.pipe(
                pipeid="test_pipe",
                name="Test Pipe",
                tags={},
                input_entity_ids=[],
                output_entity_id="output",
                output_type="delta",
            )
            def test_func():
                pass

            assert DataPipes.dpregistry == mock_registry

    def test_decorator_reuses_existing_registry(self):
        """Test that decorator reuses registry if already initialized"""
        mock_registry = MagicMock()
        DataPipes.dpregistry = mock_registry

        with patch.object(GlobalInjector, "get") as mock_get:

            @DataPipes.pipe(
                pipeid="test_pipe",
                name="Test Pipe",
                tags={},
                input_entity_ids=[],
                output_entity_id="output",
                output_type="delta",
            )
            def test_func():
                pass

            mock_get.assert_not_called()
            mock_registry.register_pipe.assert_called_once()


class TestDataPipesExecuter:
    """Tests for DataPipesExecuter class"""

    def setup_method(self):
        """Set up common mocks for each test"""
        self.mock_logger_provider = Mock()
        self.mock_logger = Mock()
        self.mock_logger_provider.get_logger.return_value = self.mock_logger

        self.mock_entity_registry = Mock()
        self.mock_pipes_registry = Mock()
        self.mock_erps = Mock()
        self.mock_trace_provider = Mock()
        self.mock_trace_provider.span.return_value.__enter__ = Mock()
        self.mock_trace_provider.span.return_value.__exit__ = Mock(return_value=False)

    def test_initialization(self):
        """Test DataPipesExecuter initialization"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        assert executer.erps == self.mock_erps
        assert executer.dpr == self.mock_pipes_registry
        assert executer.dpe == self.mock_entity_registry
        assert executer.tp == self.mock_trace_provider
        assert hasattr(executer, "logger")
        self.mock_logger_provider.get_logger.assert_called_once_with("data_pipes_executer")

    def test_run_datapipes_single_pipe(self):
        """Test running a single data pipe"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe metadata
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "test_pipe"
        mock_pipe.name = "Test Pipe"
        mock_pipe.tags = {"env": "test"}
        mock_pipe.input_entity_ids = ["entity1"]
        mock_pipe.execute = Mock(return_value=Mock())

        self.mock_pipes_registry.get_pipe_definition.return_value = mock_pipe

        # Mock entity reader and activator
        mock_reader = Mock(return_value=Mock())
        mock_activator = Mock()
        self.mock_erps.create_pipe_entity_reader.return_value = mock_reader
        self.mock_erps.create_pipe_persist_activator.return_value = mock_activator

        # Mock entity definition
        mock_entity = Mock()
        self.mock_entity_registry.get_entity_definition.return_value = mock_entity

        # Run the pipe
        executer.run_datapipes(["test_pipe"])

        # Verify pipe was retrieved
        self.mock_pipes_registry.get_pipe_definition.assert_called_once_with("test_pipe")

        # Verify trace spans were created
        assert self.mock_trace_provider.span.call_count >= 2

    def test_run_datapipes_disabled_tracing_emits_no_spans(self):
        """kindling.telemetry.tracing.enabled=false suppresses run/pipe.run spans."""
        config = Mock()
        config.get.side_effect = lambda key, default=None: (
            "false" if key == "kindling.telemetry.tracing.enabled" else default
        )
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
            config=config,
        )

        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "test_pipe"
        mock_pipe.name = "Test Pipe"
        mock_pipe.tags = {"env": "test"}
        mock_pipe.input_entity_ids = ["entity1"]
        mock_pipe.execute = Mock(return_value=Mock())
        self.mock_pipes_registry.get_pipe_definition.return_value = mock_pipe
        self.mock_erps.create_pipe_entity_reader.return_value = Mock(return_value=Mock())
        self.mock_erps.create_pipe_persist_activator.return_value = Mock()

        executer.run_datapipes(["test_pipe"])

        self.mock_trace_provider.span.assert_not_called()

    def test_run_datapipes_multiple_pipes(self):
        """Test running multiple data pipes"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe metadata - create properly named pipes
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "pipe0"
        mock_pipe.name = "Test Pipe"
        mock_pipe.tags = {}
        mock_pipe.input_entity_ids = ["entity1"]
        mock_pipe.execute = Mock(return_value=Mock())

        self.mock_pipes_registry.get_pipe_definition.return_value = mock_pipe

        # Mock entity reader and activator
        mock_reader = Mock(return_value=Mock())
        mock_activator = Mock()
        self.mock_erps.create_pipe_entity_reader.return_value = mock_reader
        self.mock_erps.create_pipe_persist_activator.return_value = mock_activator

        # Mock entity definition
        self.mock_entity_registry.get_entity_definition.return_value = Mock()

        # Run the pipes
        executer.run_datapipes(["pipe0", "pipe1", "pipe2"])

        # Verify all pipes were retrieved
        assert self.mock_pipes_registry.get_pipe_definition.call_count == 3

    def test_run_datapipes_no_watermark_uses_per_run_pipe_override(self):
        """no_watermark=True disables watermarking without mutating registry metadata."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        mock_df = Mock()
        registered_pipe = PipeMetadata(
            pipeid="test_pipe",
            name="Test Pipe",
            execute=Mock(return_value=mock_df),
            tags={},
            input_entity_ids=["source.entity"],
            output_entity_id="target.entity",
            output_type="delta",
            use_watermark=True,
        )
        self.mock_pipes_registry.get_pipe_definition.return_value = registered_pipe
        self.mock_entity_registry.get_entity_definition.return_value = Mock()
        mock_reader = Mock(return_value=mock_df)
        mock_activator = Mock()
        self.mock_erps.create_pipe_entity_reader.return_value = mock_reader
        self.mock_erps.create_pipe_persist_activator.return_value = mock_activator

        executer.run_datapipes(["test_pipe"], no_watermark=True)

        effective_pipe = self.mock_erps.create_pipe_entity_reader.call_args.args[0]
        assert effective_pipe.use_watermark is False
        assert effective_pipe is not registered_pipe
        assert registered_pipe.use_watermark is True
        mock_reader.assert_called_once()
        assert mock_reader.call_args.args[1] is False
        self.mock_erps.create_pipe_persist_activator.assert_called_once_with(effective_pipe)

    def test_run_datapipes_no_watermark_reads_all_declared_driving_inputs_in_full(self):
        """Sequential no_watermark=True reads every driving input without watermarking."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        mock_df = Mock()
        registered_pipe = PipeMetadata(
            pipeid="test_pipe",
            name="Test Pipe",
            execute=Mock(return_value=mock_df),
            tags={},
            input_entity_ids=["source.a", "source.b", "source.ref"],
            output_entity_id="target.entity",
            output_type="delta",
            use_watermark=True,
            driving_entity_ids=["source.a", "source.b"],
        )
        self.mock_pipes_registry.get_pipe_definition.return_value = registered_pipe
        self.mock_entity_registry.get_entity_definition.side_effect = lambda entity_id: Mock(
            entityid=entity_id
        )
        mock_reader = Mock(return_value=mock_df)
        self.mock_erps.create_pipe_entity_reader.return_value = mock_reader
        self.mock_erps.create_pipe_persist_activator.return_value = Mock()

        executer.run_datapipes(["test_pipe"], no_watermark=True)

        effective_pipe = self.mock_erps.create_pipe_entity_reader.call_args.args[0]
        assert effective_pipe.use_watermark is False
        assert effective_pipe.driving_entity_ids == ["source.a", "source.b"]
        assert registered_pipe.use_watermark is True
        assert [call.args[1] for call in mock_reader.call_args_list] == [
            False,
            False,
            False,
        ]

    def test_execute_datapipe_with_single_input(self):
        """Test _execute_datapipe with single input entity"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe
        mock_df = Mock()
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "test_pipe"
        mock_pipe.input_entity_ids = ["entity1"]
        mock_pipe.execute = Mock(return_value=mock_df)

        # Mock entity reader and activator
        mock_entity_reader = Mock(return_value=mock_df)
        mock_activator = Mock()

        # Mock entity definition
        mock_entity = Mock()
        self.mock_entity_registry.get_entity_definition.return_value = mock_entity

        # Execute
        result = executer._execute_datapipe(mock_entity_reader, mock_activator, mock_pipe)

        # Verify execute was called
        mock_pipe.execute.assert_called_once()
        mock_activator.assert_called_once_with(mock_df)

    def test_execute_datapipe_with_multiple_inputs(self):
        """Test _execute_datapipe with multiple input entities"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe
        mock_df1 = Mock()
        mock_df2 = Mock()
        mock_result = Mock()
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "test_pipe"
        mock_pipe.input_entity_ids = ["entity1", "entity2"]
        mock_pipe.execute = Mock(return_value=mock_result)

        # Mock entity reader
        mock_entity_reader = Mock(side_effect=[mock_df1, mock_df2])
        mock_activator = Mock()

        # Mock entity definitions
        self.mock_entity_registry.get_entity_definition.side_effect = [Mock(), Mock()]

        # Execute
        result = executer._execute_datapipe(mock_entity_reader, mock_activator, mock_pipe)

        # Verify execute was called with both entities
        mock_pipe.execute.assert_called_once()
        call_kwargs = mock_pipe.execute.call_args[1]
        assert "entity1" in call_kwargs
        assert "entity2" in call_kwargs

    def test_execute_datapipe_skips_when_single_driving_source_is_none(self):
        """Test _execute_datapipe skips when the only driving read is None"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.pipeid = "test_pipe"
        mock_pipe.input_entity_ids = ["entity1"]
        mock_pipe.execute = Mock()

        # Mock entity reader returning None
        mock_entity_reader = Mock(return_value=None)
        mock_activator = Mock()

        # Mock entity definition
        self.mock_entity_registry.get_entity_definition.return_value = Mock()

        # Execute
        executer._execute_datapipe(mock_entity_reader, mock_activator, mock_pipe)

        # Verify execute was NOT called
        mock_pipe.execute.assert_not_called()
        mock_activator.assert_not_called()
        self.mock_logger.debug.assert_any_call("Skipping data pipe: test_pipe")

    def test_populate_source_dict(self):
        """Test _populate_source_dict creates correct dictionary"""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        # Mock pipe
        mock_pipe = Mock(spec=PipeMetadata)
        mock_pipe.input_entity_ids = ["entity.one", "entity.two", "entity.three"]

        # Mock DataFrames
        mock_df1 = Mock()
        mock_df2 = Mock()
        mock_df3 = Mock()

        # Mock entity reader
        mock_entity_reader = Mock(side_effect=[mock_df1, mock_df2, mock_df3])

        # Mock entity definitions
        mock_entities = [Mock(), Mock(), Mock()]
        self.mock_entity_registry.get_entity_definition.side_effect = mock_entities

        # Execute
        result = executer._populate_source_dict(mock_entity_reader, mock_pipe)

        # Verify result
        assert len(result) == 3
        assert "entity_one" in result
        assert "entity_two" in result
        assert "entity_three" in result
        assert result["entity_one"] == mock_df1
        assert result["entity_two"] == mock_df2
        assert result["entity_three"] == mock_df3

        # Verify entity_reader was called with correct parameters
        calls = mock_entity_reader.call_args_list
        assert len(calls) == 3
        assert calls[0][0][1] == True  # Default driving entity is input 0.
        assert calls[1][0][1] == False  # Non-driving reference input.
        assert calls[2][0][1] == False  # Non-driving reference input.

    @pytest.mark.parametrize(
        "case",
        DRIVING_ENTITY_EXECUTION_CASES,
        ids=driving_entity_case_id,
    )
    def test_driving_entity_read_skip_matrix(self, case):
        """Sequential execution matches the shared driving-input matrix."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        pipe, execute, output_frame = build_pipe_for_case(case)
        read_calls = []
        entity_reader = build_entity_reader_for_case(case, read_calls)
        activator = Mock()
        self.mock_entity_registry.get_entity_definition.side_effect = lambda eid: Mock(entityid=eid)

        skipped = executer._execute_datapipe(entity_reader, activator, pipe)

        status = "skipped" if skipped else "success"
        result = build_execution_result(status, read_calls, execute, activator)
        assert_driving_entity_execution_case(case, result)
        if status == "success":
            activator.assert_called_once_with(output_frame)
        else:
            activator.assert_not_called()

    def test_implements_data_pipes_execution_interface(self):
        """Test that DataPipesExecuter implements DataPipesExecution interface"""
        assert issubclass(DataPipesExecuter, DataPipesExecution)

        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        assert callable(executer.run_datapipes)
        assert callable(executer.run_datapipes_dag)

    def test_run_datapipes_delegates_to_dag_when_enabled(self):
        """Test use_dag=True delegates to run_datapipes_dag."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        executer.run_datapipes_dag = Mock(return_value="dag-result")

        result = executer.run_datapipes(
            ["pipe_a"],
            use_dag=True,
            dag_strategy="batch",
            parallel=True,
            max_workers=2,
        )

        assert result == "dag-result"
        executer.run_datapipes_dag.assert_called_once_with(
            ["pipe_a"],
            strategy="batch",
            no_watermark=False,
            entity_tags=None,
            parallel=True,
            max_workers=2,
        )

    def test_run_datapipes_dag_resolves_orchestrator_and_executes(self):
        """Test run_datapipes_dag delegates to ExecutionOrchestrator."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        mock_orchestrator = Mock()
        mock_orchestrator.execute.return_value = "ok"

        with patch.object(GlobalInjector, "get", return_value=mock_orchestrator) as mock_get:
            result = executer.run_datapipes_dag(
                ["pipe1", "pipe2"],
                strategy="streaming",
                parallel=False,
                max_workers=3,
                pipe_timeout=12.5,
                streaming_options={"pipe1": {"checkpoint": "/tmp/checkpoints"}},
                auto_cache=True,
                no_watermark=True,
            )

        assert result == "ok"
        mock_get.assert_called_once()
        kwargs = mock_orchestrator.execute.call_args.kwargs
        assert kwargs["pipe_ids"] == ["pipe1", "pipe2"]
        assert kwargs["strategy"] == "streaming"
        assert kwargs["parallel"] is False
        assert kwargs["max_workers"] == 3
        assert kwargs["pipe_timeout"] == 12.5
        assert kwargs["streaming_options"] == {"pipe1": {"checkpoint": "/tmp/checkpoints"}}
        assert kwargs["auto_cache"] is True
        assert kwargs["no_watermark"] is True
        assert kwargs["error_strategy"] is not None

    def test_run_datapipes_dag_emits_before_run_signal(self):
        """DAG-mode runs must emit datapipes.before_run too.

        run_datapipes_dag never reaches _run_datapipes_sequential (the only
        other emitter of this signal), so before_run subscribers -- e.g. the
        temporal extension's autocollapse hook -- would otherwise never see
        a DAG-mode run at all.
        """
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        executer.emit = Mock(return_value=[])

        with patch.object(
            GlobalInjector, "get", return_value=Mock(execute=Mock(return_value="ok"))
        ):
            executer.run_datapipes_dag(["pipe1", "pipe2"])

        executer.emit.assert_called_once()
        args, kwargs = executer.emit.call_args
        assert args[0] == "datapipes.before_run"
        assert kwargs["pipe_ids"] == ["pipe1", "pipe2"]
        assert kwargs["pipe_count"] == 2
        assert "run_id" in kwargs
        # The orchestrator's execution_started carries the run's executor id.
        assert kwargs["delegated_to_orchestrator"] is True

    def test_run_datapipes_dag_accepts_dict_keys_view(self):
        """Production bug: callers routinely build the pipe list from
        registry.get_pipe_ids() directly (a dict_keys view), not
        list(registry.get_pipe_ids()) -- e.g. `orchestrator.run_datapipes_dag
        (registry.get_pipe_ids())`. A before_run subscriber that mutates
        pipe_ids in place via slice assignment (pipe_ids[:] = ...) then
        crashes with 'dict_keys object does not support item assignment'.
        run_datapipes_dag must coerce to a real list itself rather than
        trusting the type hint."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )

        def _mutate_in_place(sender, *, pipe_ids=None, **kwargs):
            pipe_ids[:] = list(pipe_ids) + ["extra"]

        executer.emit = Mock(side_effect=_mutate_in_place)
        mock_orchestrator = Mock()
        mock_orchestrator.execute.return_value = "ok"

        pipe_ids_view = {"pipe1": None, "pipe2": None}.keys()
        with patch.object(GlobalInjector, "get", return_value=mock_orchestrator):
            result = executer.run_datapipes_dag(pipe_ids_view)

        assert result == "ok"
        kwargs = mock_orchestrator.execute.call_args.kwargs
        assert kwargs["pipe_ids"] == ["pipe1", "pipe2", "extra"]

    def test_run_datapipes_accepts_dict_keys_view_sequential_and_dag(self):
        """Same coercion, through the run_datapipes(use_dag=...) facade for
        both the sequential and DAG paths."""
        executer = DataPipesExecuter(
            self.mock_logger_provider,
            self.mock_entity_registry,
            self.mock_pipes_registry,
            self.mock_erps,
            self.mock_trace_provider,
        )
        executer.run_datapipes_dag = Mock(return_value="dag-result")
        pipe_ids_view = {"pipe1": None}.keys()

        executer.run_datapipes(pipe_ids_view, use_dag=True)
        called_with = executer.run_datapipes_dag.call_args.args[0]
        assert called_with == ["pipe1"]
        assert isinstance(called_with, list)

        executer._run_datapipes_sequential = Mock(return_value=None)
        executer.run_datapipes(pipe_ids_view, use_dag=False)
        called_with = executer._run_datapipes_sequential.call_args.args[0]
        assert called_with == ["pipe1"]
        assert isinstance(called_with, list)


class TestAbstractBaseClasses:
    """Tests for abstract base classes to ensure they define expected interfaces"""

    def test_entity_read_persist_strategy_interface(self):
        """Test EntityReadPersistStrategy has required abstract methods"""
        from abc import ABC

        assert issubclass(EntityReadPersistStrategy, ABC)

        with pytest.raises(TypeError, match=".*abstract.*"):
            EntityReadPersistStrategy()

        # Check required methods exist
        assert hasattr(EntityReadPersistStrategy, "create_pipe_entity_reader")
        assert hasattr(EntityReadPersistStrategy, "create_pipe_persist_activator")

    def test_entity_read_persist_strategy_complete_implementation(self):
        """Test that a complete EntityReadPersistStrategy implementation can be instantiated"""

        class CompleteStrategy(EntityReadPersistStrategy):
            def create_pipe_entity_reader(self, pipe: str):
                return lambda entity, is_first: None

            def create_pipe_persist_activator(self, pipe: PipeMetadata):
                return lambda df: None

        strategy = CompleteStrategy()
        assert strategy is not None
        assert callable(strategy.create_pipe_entity_reader)
        assert callable(strategy.create_pipe_persist_activator)

    def test_data_pipes_registry_interface(self):
        """Test DataPipesRegistry has required abstract methods"""
        from abc import ABC

        assert issubclass(DataPipesRegistry, ABC)

        with pytest.raises(TypeError, match=".*abstract.*"):
            DataPipesRegistry()

        assert hasattr(DataPipesRegistry, "register_pipe")
        assert hasattr(DataPipesRegistry, "get_pipe_ids")
        assert hasattr(DataPipesRegistry, "get_pipe_definition")

    def test_data_pipes_execution_interface(self):
        """Test DataPipesExecution has required abstract methods"""
        from abc import ABC

        assert issubclass(DataPipesExecution, ABC)

        with pytest.raises(TypeError, match=".*abstract.*"):
            DataPipesExecution()

        assert hasattr(DataPipesExecution, "run_datapipes")
        assert hasattr(DataPipesExecution, "run_datapipes_dag")

    def test_stage_processing_service_interface(self):
        """Test StageProcessingService has required abstract methods"""
        from abc import ABC

        assert issubclass(StageProcessingService, ABC)

        with pytest.raises(TypeError, match=".*abstract.*"):
            StageProcessingService()

        assert hasattr(StageProcessingService, "execute")


class TestPipeMetadataEdgeCases:
    """Test edge cases for PipeMetadata"""

    def test_pipe_metadata_is_dataclass(self):
        """Test that PipeMetadata is properly defined as a dataclass"""
        from dataclasses import is_dataclass

        assert is_dataclass(PipeMetadata)

    def test_pipe_metadata_equality(self):
        """Test that PipeMetadata instances can be compared for equality"""

        def func1():
            pass

        def func2():
            pass

        metadata1 = PipeMetadata(
            pipeid="test",
            name="Test",
            execute=func1,
            tags={"key": "value"},
            input_entity_ids=["input1"],
            output_entity_id="output",
            output_type="delta",
        )

        metadata2 = PipeMetadata(
            pipeid="test",
            name="Test",
            execute=func1,
            tags={"key": "value"},
            input_entity_ids=["input1"],
            output_entity_id="output",
            output_type="delta",
        )

        metadata3 = PipeMetadata(
            pipeid="different",
            name="Different",
            execute=func2,
            tags={},
            input_entity_ids=[],
            output_entity_id="other",
            output_type="parquet",
        )

        assert metadata1 == metadata2
        assert metadata1 != metadata3

    def test_pipe_metadata_repr(self):
        """Test that PipeMetadata has a useful string representation"""
        metadata = PipeMetadata(
            pipeid="test_pipe",
            name="Test Pipe",
            execute=lambda: None,
            tags={"env": "test"},
            input_entity_ids=["input"],
            output_entity_id="output",
            output_type="delta",
        )

        repr_str = repr(metadata)
        assert "PipeMetadata" in repr_str
        assert "test_pipe" in repr_str


class TestDataPipesIntegration:
    """Integration tests for DataPipes"""

    def test_full_pipe_registration_workflow(self):
        """Test complete workflow of registering and retrieving pipes"""
        mock_logger_provider = Mock()
        mock_logger = Mock()
        mock_logger_provider.get_logger.return_value = mock_logger

        manager = DataPipesManager(mock_logger_provider)

        # Define multiple pipes with different configurations
        def transform1(input1):
            return input1

        def transform2(input1, input2):
            return input1

        def transform3(data):
            return data

        pipes_to_register = [
            {
                "pipeid": "bronze_to_silver",
                "name": "Bronze to Silver Transform",
                "execute": transform1,
                "tags": {"layer": "silver", "domain": "sales"},
                "input_entity_ids": ["bronze.sales"],
                "output_entity_id": "silver.sales",
                "output_type": "delta",
            },
            {
                "pipeid": "silver_to_gold",
                "name": "Silver to Gold Aggregation",
                "execute": transform2,
                "tags": {"layer": "gold", "domain": "sales"},
                "input_entity_ids": ["silver.sales", "silver.customers"],
                "output_entity_id": "gold.sales_summary",
                "output_type": "delta",
            },
            {
                "pipeid": "incremental_load",
                "name": "Incremental Data Load",
                "execute": transform3,
                "tags": {"layer": "bronze", "type": "incremental"},
                "input_entity_ids": ["raw.data"],
                "output_entity_id": "bronze.data",
                "output_type": "delta",
            },
        ]

        # Register all pipes
        for pipe_data in pipes_to_register:
            manager.register_pipe(**pipe_data)

        # Verify all were registered
        assert len(list(manager.get_pipe_ids())) == 3

        # Verify each pipe can be retrieved correctly
        for pipe_data in pipes_to_register:
            pipe = manager.get_pipe_definition(pipe_data["pipeid"])
            assert pipe is not None
            assert pipe.pipeid == pipe_data["pipeid"]
            assert pipe.name == pipe_data["name"]
            assert pipe.execute == pipe_data["execute"]
            assert pipe.tags == pipe_data["tags"]
            assert pipe.input_entity_ids == pipe_data["input_entity_ids"]
            assert pipe.output_entity_id == pipe_data["output_entity_id"]
            assert pipe.output_type == pipe_data["output_type"]

    def test_decorator_with_real_function(self):
        """Test decorator with a real function implementation"""
        DataPipes.dpregistry = None

        mock_registry = MagicMock()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):

            @DataPipes.pipe(
                pipeid="real_pipe",
                name="Real Pipe",
                tags={"version": "1.0"},
                input_entity_ids=["input"],
                output_entity_id="output",
                output_type="delta",
            )
            def real_transform(input):
                """Actual transformation logic"""
                return input.select("*").filter("id > 0")

            # Function should still work
            mock_df = Mock()
            mock_df.select.return_value.filter.return_value = "filtered_df"

            result = real_transform(mock_df)
            assert result == "filtered_df"

            # Should be registered
            mock_registry.register_pipe.assert_called_once()


class TestDataPipesView:
    """Tests for DataPipes.view()"""

    def setup_method(self):
        DataPipes.reset()

    def _mock_registry(self):
        mock_registry = MagicMock()
        return mock_registry

    def test_view_registers_pipe_with_memory_output_type(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):
            DataPipes.view(
                pipeid="view.orders",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.orders",
                sql="SELECT * FROM bronze_orders",
            )

        mock_registry.register_pipe.assert_called_once()
        call_kwargs = mock_registry.register_pipe.call_args
        assert call_kwargs.args[0] == "view.orders"
        assert call_kwargs.kwargs["output_type"] == "memory"

    def test_view_tags_include_pipe_type_and_provider_type(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):
            DataPipes.view(
                pipeid="view.orders",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.orders",
                sql="SELECT * FROM bronze_orders",
            )

        tags = mock_registry.register_pipe.call_args.kwargs["tags"]
        assert tags["pipe_type"] == "view"
        assert tags["provider_type"] == "memory"

    def test_view_requires_sql_or_sql_file(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):
            with pytest.raises(ValueError, match="sql.*sql_file"):
                DataPipes.view(
                    pipeid="view.orders",
                    input_entity_ids=["bronze.orders"],
                    output_entity_id="view.orders",
                )

    def test_view_execute_registers_temp_views_and_runs_sql(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):
            DataPipes.view(
                pipeid="view.orders",
                input_entity_ids=["bronze.orders", "bronze.customers"],
                output_entity_id="view.orders",
                sql="SELECT * FROM bronze_orders",
            )

        execute_fn = mock_registry.register_pipe.call_args.kwargs["execute"]

        mock_df1 = MagicMock()
        mock_df2 = MagicMock()
        mock_spark = MagicMock()
        mock_spark.sql.return_value = MagicMock()

        with patch("kindling.spark_config.get_or_create_spark_session", return_value=mock_spark):
            result = execute_fn(bronze_orders=mock_df1, bronze_customers=mock_df2)

        mock_df1.createOrReplaceTempView.assert_called_once_with("bronze_orders")
        mock_df2.createOrReplaceTempView.assert_called_once_with("bronze_customers")
        mock_spark.sql.assert_called_once_with("SELECT * FROM bronze_orders")
        assert result == mock_spark.sql.return_value

    def test_view_decorator_form_applies_post_fn(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):

            @DataPipes.view(
                pipeid="view.filtered",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.filtered",
                sql="SELECT * FROM bronze_orders",
            )
            def filtered_orders(df):
                return "post_processed_" + str(df)

        # Decorator form registers twice (plain + with post_fn); last call has post_fn
        last_call = mock_registry.register_pipe.call_args
        execute_fn = last_call.kwargs["execute"]

        mock_df = MagicMock()
        mock_spark = MagicMock()
        mock_spark.sql.return_value = "sql_result"

        with patch("kindling.spark_config.get_or_create_spark_session", return_value=mock_spark):
            result = execute_fn(bronze_orders=mock_df)

        assert result == "post_processed_sql_result"

    def test_view_sets_pipeid_in_ids_namespace(self):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
        ):
            DataPipes.view(
                pipeid="view.enriched_orders",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.enriched_orders",
                sql="SELECT * FROM bronze_orders",
            )

        assert DataPipes.ids.view_enriched_orders == "view.enriched_orders"

    def test_view_sql_file_resolved_relative_to_caller(self, tmp_path):
        DataPipes.dpregistry = None
        mock_registry = self._mock_registry()

        sql_file = tmp_path / "query.sql"
        sql_file.write_text("SELECT * FROM bronze_orders WHERE amount > 0")

        with (
            patch("kindling.data_pipes._raise_if_not_initialized"),
            patch.object(GlobalInjector, "get", return_value=mock_registry),
            patch("inspect.stack") as mock_stack,
        ):
            mock_stack.return_value = [None, [None, str(tmp_path / "my_views.py")]]
            DataPipes.view(
                pipeid="view.filtered",
                input_entity_ids=["bronze.orders"],
                output_entity_id="view.filtered",
                sql_file="query.sql",
            )

        execute_fn = mock_registry.register_pipe.call_args.kwargs["execute"]

        mock_df = MagicMock()
        mock_spark = MagicMock()
        mock_spark.sql.return_value = MagicMock()

        with patch("kindling.spark_config.get_or_create_spark_session", return_value=mock_spark):
            execute_fn(bronze_orders=mock_df)

        mock_spark.sql.assert_called_once_with("SELECT * FROM bronze_orders WHERE amount > 0")

    def test_view_raises_kindling_not_initialized_error_before_init(self):
        DataPipes.reset()

        with (
            patch(
                "kindling.data_pipes._raise_if_not_initialized",
                side_effect=KindlingNotInitializedError("not init"),
            ),
        ):
            with pytest.raises(KindlingNotInitializedError):
                DataPipes.view(
                    pipeid="view.orders",
                    input_entity_ids=["bronze.orders"],
                    output_entity_id="view.orders",
                    sql="SELECT * FROM bronze_orders",
                )
