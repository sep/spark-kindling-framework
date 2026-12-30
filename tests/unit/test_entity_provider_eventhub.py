"""Unit tests for the Event Hubs provider's config, transport and dispatch.

The preprocessing transforms and AMQP header-decoding UDF need a real
SparkSession to verify, so they live in
tests/integration/test_entity_provider_eventhub_preprocessing.py. Everything
here runs against a mocked session and needs no JVM.
"""

from dataclasses import asdict
from unittest.mock import MagicMock, patch

import pytest
from kindling.entity_provider import (
    DECLARATIVE_SOURCE_OPTION,
    is_declarable_streaming_source,
)
from kindling.entity_provider_eventhub import (
    EventHubEntityProvider,
    _decode_amqp_primitive,
)
from kindling.entity_provider_eventhub_declaration import DECLARABLE_SUPPORTED_TAGS
from pyspark import SparkContext

from tests.eventhub_test_helpers import _connection_string, _entity


@pytest.fixture
def provider():
    logger_provider = MagicMock()
    logger_provider.get_logger.return_value = MagicMock()
    config_service = MagicMock()
    config_service.get.return_value = "fabric"

    with patch(
        "kindling.entity_provider_eventhub.get_or_create_spark_session", return_value=MagicMock()
    ):
        return EventHubEntityProvider(logger_provider, config_service)


def test_check_entity_exists_true_for_valid_config(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": (
                "Endpoint=sb://example.servicebus.windows.net/;"
                "SharedAccessKeyName=test;"
                "SharedAccessKey=abc123;"
                "EntityPath=my-hub"
            ),
            "provider.eventhub.name": "my-hub",
        }
    )

    assert provider.check_entity_exists(entity) is True
    provider.spark.read.format.assert_not_called()


def test_check_entity_exists_false_when_connection_string_missing_required_segments(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": "Endpoint=sb://example.servicebus.windows.net/;",
            "provider.eventhub.name": "my-hub",
        }
    )

    assert provider.check_entity_exists(entity) is False
    provider.spark.read.format.assert_not_called()


def test_check_entity_exists_false_when_eventhub_name_missing(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": (
                "Endpoint=sb://example.servicebus.windows.net/;"
                "SharedAccessKeyName=test;"
                "SharedAccessKey=abc123;"
            ),
        }
    )

    assert provider.check_entity_exists(entity) is False
    provider.spark.read.format.assert_not_called()


def test_build_eventhub_config_encrypts_connection_string(provider):
    provider.spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt.return_value = (
        "encrypted_conn"
    )

    config = {
        "eventhub.connectionString": (
            "Endpoint=sb://example.servicebus.windows.net/;"
            "SharedAccessKeyName=test;"
            "SharedAccessKey=abc123;"
            "EntityPath=my-hub"
        ),
        "eventhub.name": "my-hub",
    }

    eh_config = provider._build_eventhub_config(config)

    assert eh_config["eventhubs.connectionString"] == "encrypted_conn"
    provider.spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt.assert_called_once()


def test_build_eventhub_config_falls_back_to_raw_connection_string_when_encrypt_unavailable(
    provider,
):
    provider.spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt.side_effect = Exception(
        "encrypt unavailable"
    )
    raw_connection = (
        "Endpoint=sb://example.servicebus.windows.net/;"
        "SharedAccessKeyName=test;"
        "SharedAccessKey=abc123;"
        "EntityPath=my-hub"
    )

    config = {
        "eventhub.connectionString": raw_connection,
        "eventhub.name": "my-hub",
    }

    eh_config = provider._build_eventhub_config(config)

    assert eh_config["eventhubs.connectionString"] == raw_connection


@pytest.mark.parametrize("platform", ["fabric", "synapse", "databricks"])
def test_auto_transport_resolves_to_kafka_on_every_platform(platform):
    provider = _provider_on(platform)
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": _connection_string(),
            "provider.eventhub.name": "my-hub",
        }
    )

    assert provider.resolve_transport(entity) == "kafka"


@pytest.mark.parametrize("platform", ["fabric", "synapse", "databricks"])
def test_explicit_eventhubs_transport_still_selects_the_legacy_connector(platform):
    provider = _provider_on(platform)
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.transport": "eventhubs",
            "provider.eventhub.connectionString": _connection_string(),
            "provider.eventhub.name": "my-hub",
        }
    )

    assert provider.resolve_transport(entity) == "eventhubs"


def test_build_kafka_config_maps_eventhub_settings(provider):
    raw_connection = (
        "Endpoint=sb://example.servicebus.windows.net/;"
        "SharedAccessKeyName=test;"
        "SharedAccessKey=abc123;"
    )
    config = {
        "eventhub.connectionString": raw_connection,
        "eventhub.name": "my-hub",
        "eventhub.consumerGroup": "$Default",
        "startingPosition": "earliest",
        "maxEventsPerTrigger": 500,
        "operationTimeout": 45000,
    }

    kafka_config = provider._build_kafka_config(config, streaming=True)

    assert kafka_config["kafka.bootstrap.servers"] == "example.servicebus.windows.net:9093"
    assert kafka_config["subscribe"] == "my-hub"
    assert "kafka.group.id" not in kafka_config
    assert kafka_config["startingOffsets"] == "earliest"
    assert kafka_config["maxOffsetsPerTrigger"] == "500"
    assert kafka_config["kafka.request.timeout.ms"] == "45000"
    assert kafka_config["kafka.session.timeout.ms"] == "45000"
    assert 'username="$ConnectionString"' in kafka_config["kafka.sasl.jaas.config"]
    assert "EntityPath" not in kafka_config["kafka.sasl.jaas.config"]


def test_build_kafka_config_passes_through_kafka_prefixed_options(provider):
    config = {
        "eventhub.connectionString": (
            "Endpoint=sb://example.servicebus.windows.net/;"
            "SharedAccessKeyName=test;"
            "SharedAccessKey=abc123;"
        ),
        "eventhub.name": "my-hub",
        "kafka.includeHeaders": True,
        "kafka.minPartitions": 10,
    }

    kafka_config = provider._build_kafka_config(config, streaming=True)

    assert kafka_config["includeHeaders"] == "true"
    assert kafka_config["minPartitions"] == "10"


def test_build_kafka_config_omits_include_headers_when_unset(provider):
    config = {
        "eventhub.connectionString": (
            "Endpoint=sb://example.servicebus.windows.net/;"
            "SharedAccessKeyName=test;"
            "SharedAccessKey=abc123;"
        ),
        "eventhub.name": "my-hub",
    }

    kafka_config = provider._build_kafka_config(config, streaming=True)

    assert "includeHeaders" not in kafka_config


def test_build_kafka_config_rejects_custom_json_offsets(provider):
    config = {
        "eventhub.connectionString": (
            "Endpoint=sb://example.servicebus.windows.net/;"
            "SharedAccessKeyName=test;"
            "SharedAccessKey=abc123;"
        ),
        "eventhub.name": "my-hub",
        "startingPosition": '{"offset":"@123"}',
    }

    with pytest.raises(ValueError, match="supports only 'earliest' and 'latest'"):
        provider._build_kafka_config(config, streaming=True)


def _provider_on(platform):
    logger_provider = MagicMock()
    logger_provider.get_logger.return_value = MagicMock()
    config_service = MagicMock()
    config_service.get.return_value = platform
    with patch(
        "kindling.entity_provider_eventhub.get_or_create_spark_session", return_value=MagicMock()
    ):
        return EventHubEntityProvider(logger_provider, config_service)


def _kafka_config(**overrides):
    config = {
        "eventhub.connectionString": _connection_string("s3cr3t-key"),
        "eventhub.name": "my-hub",
    }
    config.update(overrides)
    return config


class TestKafkaDataLoss:
    def test_fails_on_data_loss_by_default(self, provider):
        assert provider._build_kafka_config(_kafka_config(), streaming=True)["failOnDataLoss"] == (
            "true"
        )

    def test_data_loss_tolerance_is_an_explicit_opt_out(self, provider):
        config = _kafka_config(**{"kafka.failOnDataLoss": False})

        assert provider._build_kafka_config(config, streaming=True)["failOnDataLoss"] == "false"


class TestKafkaBatchOffsets:
    @pytest.mark.parametrize("starting_position", [None, "latest"])
    def test_batch_read_rejects_latest_start(self, provider, starting_position):
        config = _kafka_config()
        if starting_position:
            config["startingPosition"] = starting_position

        with pytest.raises(ValueError, match="batch read cannot start at 'latest'") as exc:
            provider._build_kafka_config(config, streaming=False)
        assert "s3cr3t-key" not in str(exc.value)

    def test_batch_read_from_earliest_is_bounded_at_latest(self, provider):
        kafka_config = provider._build_kafka_config(
            _kafka_config(startingPosition="earliest"), streaming=False
        )

        assert kafka_config["startingOffsets"] == "earliest"
        assert kafka_config["endingOffsets"] == "latest"

    def test_batch_read_accepts_explicit_partition_offsets(self, provider):
        offsets = '{"my-hub":{"0":42,"1":-2}}'
        kafka_config = provider._build_kafka_config(
            _kafka_config(**{"kafka.startingOffsets": offsets}), streaming=False
        )

        assert kafka_config["startingOffsets"] == offsets

    def test_batch_read_rejects_latest_from_passthrough(self, provider):
        config = _kafka_config(startingPosition="earliest", **{"kafka.startingOffsets": "latest"})

        with pytest.raises(ValueError, match="batch read cannot start at 'latest'"):
            provider._build_kafka_config(config, streaming=False)

    def test_streaming_read_may_start_at_latest(self, provider):
        kafka_config = provider._build_kafka_config(_kafka_config(), streaming=True)

        assert kafka_config["startingOffsets"] == "latest"
        assert "endingOffsets" not in kafka_config

    def test_read_entity_rejects_latest_before_loading(self):
        provider = _provider_on("databricks")
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
            }
        )

        with pytest.raises(ValueError, match="batch read cannot start at 'latest'"):
            provider.read_entity(entity)
        provider.spark.read.format.assert_not_called()


class TestKafkaConsumerGroup:
    @pytest.mark.parametrize("consumer_group", [None, "", "$Default", "$default"])
    def test_default_consumer_group_is_not_mapped_to_group_id(self, provider, consumer_group):
        config = _kafka_config()
        if consumer_group is not None:
            config["eventhub.consumerGroup"] = consumer_group

        assert "kafka.group.id" not in provider._build_kafka_config(config, streaming=True)

    def test_named_consumer_group_passes_through_with_a_warning(self, provider):
        config = _kafka_config(**{"eventhub.consumerGroup": "analytics"})

        kafka_config = provider._build_kafka_config(config, streaming=True)

        assert kafka_config["kafka.group.id"] == "analytics"
        warning = provider.logger.warning.call_args.args[0]
        assert "analytics" in warning and "must not share" in warning

    def test_group_id_prefix_passes_through(self, provider):
        config = _kafka_config(**{"kafka.groupIdPrefix": "kindling-orders"})

        kafka_config = provider._build_kafka_config(config, streaming=True)

        assert kafka_config["groupIdPrefix"] == "kindling-orders"
        assert "kafka.group.id" not in kafka_config


class TestKafkaLoginModule:
    @pytest.mark.parametrize(
        "platform, login_module",
        [
            ("databricks", "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"),
            ("synapse", "org.apache.kafka.common.security.plain.PlainLoginModule"),
            ("fabric", "org.apache.kafka.common.security.plain.PlainLoginModule"),
            ("standalone", "org.apache.kafka.common.security.plain.PlainLoginModule"),
        ],
    )
    def test_login_module_follows_the_runtime(self, platform, login_module):
        kafka_config = _provider_on(platform)._build_kafka_config(_kafka_config(), streaming=True)

        assert kafka_config["kafka.sasl.jaas.config"].startswith(f"{login_module} required ")

    def test_login_module_override_is_consumed_not_forwarded(self):
        config = _kafka_config(**{"kafka.loginModule": "com.example.PlainLoginModule"})

        kafka_config = _provider_on("databricks")._build_kafka_config(config, streaming=True)

        assert kafka_config["kafka.sasl.jaas.config"].startswith(
            "com.example.PlainLoginModule required "
        )
        assert "loginModule" not in kafka_config


class TestKafkaConnectionString:
    def test_namespace_connection_string_is_used_as_supplied(self, provider):
        connection = _connection_string("s3cr3t-key")

        kafka_config = provider._build_kafka_config(_kafka_config(), streaming=True)

        assert f'password="{connection}";' in kafka_config["kafka.sasl.jaas.config"]

    def test_event_hub_scoped_connection_string_keeps_its_entity_path(self, provider):
        connection = _connection_string("s3cr3t-key") + "EntityPath=my-hub"

        kafka_config = provider._build_kafka_config(
            _kafka_config(**{"eventhub.connectionString": connection}), streaming=True
        )

        assert f'password="{connection}";' in kafka_config["kafka.sasl.jaas.config"]
        assert kafka_config["subscribe"] == "my-hub"

    def test_entity_path_names_the_topic_when_the_name_is_unset(self, provider):
        config = {"eventhub.connectionString": _connection_string() + "EntityPath=orders"}

        assert provider._build_kafka_config(config, streaming=True)["subscribe"] == "orders"

    def test_name_and_entity_path_must_agree(self, provider):
        config = _kafka_config(
            **{"eventhub.connectionString": _connection_string("s3cr3t-key") + "EntityPath=other"}
        )

        with pytest.raises(ValueError, match="does not match") as exc:
            provider._build_kafka_config(config, streaming=True)
        assert "s3cr3t-key" not in str(exc.value)

    def test_missing_name_and_entity_path_is_rejected(self, provider):
        with pytest.raises(ValueError, match="eventhub.name"):
            provider._build_kafka_config(
                {"eventhub.connectionString": _connection_string()}, streaming=True
            )

    def test_eventhubs_transport_takes_the_name_from_entity_path(self, provider):
        config = {"eventhub.connectionString": _connection_string() + "EntityPath=orders"}

        assert provider._build_eventhub_config(config)["eventhubs.eventHubName"] == "orders"


class TestKafkaEntityCheck:
    def test_stream_only_entity_starting_at_latest_is_valid(self):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "latest",
            }
        )

        assert _provider_on("databricks").check_entity_exists(entity) is True

    def test_entity_path_alone_names_a_valid_entity(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string() + "EntityPath=orders",
            }
        )

        assert provider.check_entity_exists(entity) is True

    def test_mismatched_name_is_invalid(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string() + "EntityPath=orders",
                "provider.eventhub.name": "my-hub",
            }
        )

        assert provider.check_entity_exists(entity) is False


def test_read_entity_uses_kafka_transport_by_default_on_fabric(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": _connection_string(),
            "provider.eventhub.name": "my-hub",
            "provider.startingPosition": "earliest",
        }
    )
    provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

    provider.read_entity(entity)

    provider.spark.read.format.assert_called_once_with("kafka")
    provider.logger.warning.assert_not_called()


def test_explicit_eventhubs_transport_reads_with_a_deprecation_warning(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.transport": "eventhubs",
            "provider.eventhub.connectionString": _connection_string(),
            "provider.eventhub.name": "my-hub",
            "provider.startingPosition": "earliest",
        }
    )
    provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

    provider.read_entity(entity)

    provider.spark.read.format.assert_called_once_with("eventhubs")
    warnings = [call.args[0] for call in provider.logger.warning.call_args_list]
    assert any("'my-hub'" in w and "legacy" in w and "'kafka'" in w for w in warnings)
    assert not any("abc123" in w for w in warnings)


def test_read_entity_uses_kafka_transport_for_databricks():
    logger_provider = MagicMock()
    logger_provider.get_logger.return_value = MagicMock()
    config_service = MagicMock()
    config_service.get.return_value = "databricks"

    with patch(
        "kindling.entity_provider_eventhub.get_or_create_spark_session", return_value=MagicMock()
    ):
        provider = EventHubEntityProvider(logger_provider, config_service)

    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": (
                "Endpoint=sb://example.servicebus.windows.net/;"
                "SharedAccessKeyName=test;"
                "SharedAccessKey=abc123;"
            ),
            "provider.eventhub.name": "my-hub",
            "provider.startingPosition": "earliest",
        }
    )
    kafka_df = MagicMock()
    kafka_df.withColumnRenamed.return_value = kafka_df
    kafka_df.withColumn.return_value = kafka_df
    provider.spark.read.format.return_value.options.return_value.load.return_value = kafka_df

    provider.read_entity(entity)

    provider.spark.read.format.assert_called_once_with("kafka")


def test_read_entity_as_stream_uses_eventhubs_transport_when_overridden(provider):
    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.transport": "eventhubs",
            "provider.eventhub.connectionString": (
                "Endpoint=sb://example.servicebus.windows.net/;"
                "SharedAccessKeyName=test;"
                "SharedAccessKey=abc123;"
                "EntityPath=my-hub"
            ),
            "provider.eventhub.name": "my-hub",
        }
    )
    provider.spark._jvm.org.apache.spark.eventhubs.EventHubsUtils.encrypt.return_value = (
        "encrypted_conn"
    )
    stream_df = MagicMock()
    provider.spark.readStream.format.return_value.options.return_value.load.return_value = stream_df

    provider.read_entity_as_stream(entity)


class TestEventHubPreprocessing:
    """provider.preprocess opt-in DataFrame preprocessing (see
    _PREPROCESS_MODES in kindling.entity_provider_eventhub: "kafka"/"avro")."""

    @pytest.fixture(autouse=True)
    def _no_active_spark_context(self, monkeypatch):
        # These reads use the Kafka transport, whose column normalization runs
        # only with an active SparkContext; another test in the same worker
        # may have left one. Keep the loaded DataFrame unchanged so these
        # tests see preprocessing alone.
        monkeypatch.setattr(SparkContext, "_active_spark_context", None)

    def test_read_entity_default_no_preprocess_is_noop(self, provider):
        """Entities that never set provider.preprocess get exactly today's
        output -- no-op, not even a wrapper call."""
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "earliest",
            }
        )
        eventhub_df = MagicMock()
        provider.spark.read.format.return_value.options.return_value.load.return_value = eventhub_df

        result = provider.read_entity(entity)

        assert result is eventhub_df
        eventhub_df.withColumn.assert_not_called()

    def test_read_entity_as_stream_default_no_preprocess_is_noop(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
            }
        )
        stream_df = MagicMock()
        provider.spark.readStream.format.return_value.options.return_value.load.return_value = (
            stream_df
        )

        result = provider.read_entity_as_stream(entity)

        assert result is stream_df
        stream_df.withColumn.assert_not_called()

    def test_unknown_preprocess_mode_raises_clear_entity_scoped_error(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "earliest",
                "provider.preprocess": "does_not_exist",
            }
        )
        provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

        with pytest.raises(ValueError, match="stream.eventhub.test") as exc_info:
            provider.read_entity(entity)
        message = str(exc_info.value)
        assert "does_not_exist" in message
        assert "kafka" in message
        assert "avro" in message

    def test_read_entity_dispatches_to_kafka_mode_batch(self, provider, monkeypatch):
        import kindling.entity_provider_eventhub as eventhub_module

        calls = []
        transformed_df = MagicMock()
        transformed_df.columns = ["body", "headers"]
        monkeypatch.setitem(
            eventhub_module._PREPROCESS_MODES,
            "kafka",
            lambda df, amqp_headers=False: (calls.append(df), transformed_df)[1],
        )

        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "earliest",
                "provider.preprocess": "kafka",
            }
        )
        eventhub_df = MagicMock()
        provider.spark.read.format.return_value.options.return_value.load.return_value = eventhub_df

        result = provider.read_entity(entity)

        assert result is transformed_df
        assert calls == [eventhub_df]

    def test_read_entity_as_stream_dispatches_to_avro_mode(self, provider, monkeypatch):
        """Same tag, works identically for streaming -- no separate
        configuration needed for batch vs. streaming reads."""
        import kindling.entity_provider_eventhub as eventhub_module

        calls = []
        transformed_df = MagicMock()
        transformed_df.columns = ["body", "avro_schema_fingerprint"]
        monkeypatch.setitem(
            eventhub_module._PREPROCESS_MODES,
            "avro",
            lambda df, amqp_headers=False: (calls.append(df), transformed_df)[1],
        )

        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.preprocess": "avro",
            }
        )
        stream_df = MagicMock()
        provider.spark.readStream.format.return_value.options.return_value.load.return_value = (
            stream_df
        )

        result = provider.read_entity_as_stream(entity)

        assert result is transformed_df
        assert calls == [stream_df]

    def test_preprocessing_failure_raises_entity_scoped_error_without_leaking_secret(
        self, provider, monkeypatch
    ):
        import kindling.entity_provider_eventhub as eventhub_module

        def _boom(df):
            raise RuntimeError("boom")

        monkeypatch.setitem(eventhub_module._PREPROCESS_MODES, "kafka", _boom)

        secret_value = "super-secret-shared-access-key"
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(secret_value),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "earliest",
                "provider.preprocess": "kafka",
            }
        )
        provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

        with pytest.raises(RuntimeError) as exc_info:
            provider.read_entity(entity)

        message = str(exc_info.value)
        assert "stream.eventhub.test" in message
        assert "kafka" in message
        assert secret_value not in message

    def test_config_and_secret_resolution_completes_before_preprocess_is_evaluated(
        self, monkeypatch
    ):
        """provider.preprocess must be read from the SAME fully-resolved
        entity tags that carry the resolved @secret: connection string --
        both sourced from a dataentities-bytag: config overlay, both must
        reach the provider only after bootstrap's config-overlay ->
        secret-resolution -> resolved-config-overlay sequence completes.
        Regression coverage tying this feature to the ordering bug fixed
        in kindling.bootstrap (see test_config_override_overlay.py)."""
        import kindling.bootstrap as bootstrap
        from kindling.data_entities import DataEntityManager, DataEntityRegistry
        from kindling.data_pipes import DataPipesRegistry
        from kindling.injection import GlobalInjector
        from kindling.platform_provider import SecretProvider
        from kindling.spark_config import ConfigService

        resolved_connection = _connection_string("resolved-from-secret-provider")

        class FakeSecretProvider(SecretProvider):
            def get_secret(self, secret_name, default=None):
                if secret_name == "myscope:eh_conn":
                    return resolved_connection
                raise KeyError(secret_name)

        class _DynaconfBackedConfigService:
            def __init__(self, dynaconf):
                self.dynaconf = dynaconf

            def get(self, key, default=None):
                return self.dynaconf.get(key, default)

            def get_entity_tags(self, entityid):
                return {}

        GlobalInjector.reset()
        try:
            GlobalInjector.bind(SecretProvider, FakeSecretProvider())

            from dynaconf import Dynaconf

            dynaconf = Dynaconf(environments=False, envvar_prefix="KINDLING")
            dynaconf.set(
                "dataentities",
                {
                    "stream.eventhub.test": {
                        "tags": {
                            "provider.eventhub.connectionString": "@secret:myscope:eh_conn",
                            "provider.preprocess": "kafka",
                        }
                    }
                },
            )
            config_service = _DynaconfBackedConfigService(dynaconf)

            signal_provider = MagicMock()
            entity_manager = DataEntityManager(signal_provider, config_service)
            entity_manager.register_entity(
                "stream.eventhub.test",
                name="eventhub_test",
                merge_columns=[],
                tags={
                    "provider_type": "eventhub",
                    "provider.eventhub.name": "my-hub",
                    "provider.startingPosition": "earliest",
                },
                schema=None,
            )

            pipes_registry = MagicMock(spec=["apply_config_overrides", "get_pipe_ids"])
            pipes_registry.get_pipe_ids.return_value = []
            services = {
                ConfigService: config_service,
                DataEntityRegistry: entity_manager,
                DataPipesRegistry: pipes_registry,
            }
            monkeypatch.setattr(bootstrap, "get_kindling_service", lambda iface: services[iface])

            calls = []
            transformed_df = MagicMock()
            transformed_df.columns = ["body"]

            logger = MagicMock()
            bootstrap.apply_config_overrides()
            bootstrap._resolve_and_validate_secrets(config_service, logger)
            bootstrap.apply_config_overrides()

            entity = entity_manager.get_entity_definition("stream.eventhub.test")
            assert entity.tags["provider.eventhub.connectionString"] == resolved_connection
            assert entity.tags["provider.preprocess"] == "kafka"

            import kindling.entity_provider_eventhub as eventhub_module

            monkeypatch.setitem(
                eventhub_module._PREPROCESS_MODES,
                "kafka",
                lambda df, amqp_headers=False: (calls.append(df), transformed_df)[1],
            )

            logger_provider = MagicMock()
            logger_provider.get_logger.return_value = MagicMock()
            eventhub_config_service = MagicMock()
            eventhub_config_service.get.return_value = "databricks"
            with patch(
                "kindling.entity_provider_eventhub.get_or_create_spark_session",
                return_value=MagicMock(),
            ):
                event_hub_provider = EventHubEntityProvider(
                    logger_provider, eventhub_config_service
                )
            raw_df = MagicMock()
            event_hub_provider.spark.read.format.return_value.options.return_value.load.return_value = (
                raw_df
            )

            # _normalize_dataframe's kafka-rename branch only fires when a
            # real (JVM-backed) Spark context is active in-process --
            # explicitly force it off so this assertion doesn't depend on
            # whether some other test already started a real SparkSession
            # in the same test run.
            with patch.object(SparkContext, "_active_spark_context", None):
                result = event_hub_provider.read_entity(entity)

            assert result is transformed_df
            assert calls == [raw_df]

            # The Kafka connection secret must already be resolved by the
            # time the provider builds its transport config -- proving
            # preprocessing evaluation and secret resolution share the same
            # fully-overlaid entity, not a stale pre-resolution snapshot.
            built_kafka_config = event_hub_provider._build_kafka_config(
                {
                    "eventhub.connectionString": entity.tags["provider.eventhub.connectionString"],
                    "eventhub.name": "my-hub",
                    "startingPosition": "earliest",
                },
                streaming=False,
            )
            assert "@secret" not in built_kafka_config["kafka.sasl.jaas.config"]
            assert "resolved-from-secret-provider" in built_kafka_config["kafka.sasl.jaas.config"]
        finally:
            GlobalInjector.reset()


class TestDecodeAmqpPrimitiveFunction:
    """Pure-Python unit coverage for _decode_amqp_primitive, independent of
    Spark, for fast edge-case checks."""

    def test_empty_or_none_returns_none(self):
        assert _decode_amqp_primitive(None) is None
        assert _decode_amqp_primitive(b"") is None

    def test_null_constructor_returns_none(self):
        assert _decode_amqp_primitive(bytes([0x40])) is None

    def test_true_false_constructors(self):
        assert _decode_amqp_primitive(bytes([0x41])) == "true"
        assert _decode_amqp_primitive(bytes([0x42])) == "false"

    def test_uint0_ulong0_constructors(self):
        assert _decode_amqp_primitive(bytes([0x43])) == "0"
        assert _decode_amqp_primitive(bytes([0x44])) == "0"

    def test_smallint_family_signed(self):
        import struct as _struct

        assert _decode_amqp_primitive(bytes([0x54]) + _struct.pack(">b", -5)) == "-5"

    def test_truncated_payload_falls_back_without_raising(self):
        # 0x81 (long) claims 8 bytes follow but only 2 are given.
        result = _decode_amqp_primitive(bytes([0x81, 0x00, 0x01]))
        assert result is not None  # falls back to a lossy decode, doesn't raise


class TestAmqpHeadersUdfWorkerSafety:
    """The exact regression this guards: the header-decoding UDF must be
    unpicklable and callable in a process where `kindling` is not
    importable -- the condition on every Spark executor, by design (see
    _build_decode_amqp_headers_udf's docstring). No existing in-process
    test can catch a violation of this, because kindling is already
    imported in the test process itself; this spawns a real subprocess
    with kindling's path removed instead."""

    def test_udf_function_unpickles_and_runs_without_kindling_importable(self):
        import subprocess
        import sys

        import pyspark.cloudpickle as cloudpickle
        from kindling.entity_provider_eventhub import _build_decode_amqp_headers_udf

        pickled = cloudpickle.dumps(_build_decode_amqp_headers_udf().func)

        script = """
import sys

# Simulate a Spark executor that never had kindling installed: strip the
# editable-install path this repo's own venv adds for `packages/`, which
# is the ONLY reason `import kindling` would succeed in this interpreter.
sys.path = [p for p in sys.path if "workspaces/kindling/packages" not in p]
assert "kindling" not in sys.modules

import pyspark.cloudpickle as cloudpickle

data = sys.stdin.buffer.read()
fn = cloudpickle.loads(data)
assert "kindling" not in sys.modules, (
    "unpickling imported kindling -- the function is not self-contained"
)

headers = [{"key": "x-opt-seq", "value": bytes([0x70, 0, 0, 0, 42])}]
result = fn(headers)
assert result == {"x-opt-seq": "42"}, result
print("OK")
"""
        proc = subprocess.run(
            [sys.executable, "-c", script],
            input=pickled,
            capture_output=True,
        )
        assert (
            proc.returncode == 0
        ), f"stdout={proc.stdout.decode()!r} stderr={proc.stderr.decode()!r}"
        assert proc.stdout.strip() == b"OK"


def test_read_entity_passes_amqp_headers_flag_to_preprocessor(provider, monkeypatch):
    import kindling.entity_provider_eventhub as eventhub_module

    received_kwargs = {}

    def _spy(df, amqp_headers=False):
        received_kwargs["amqp_headers"] = amqp_headers
        return df

    monkeypatch.setitem(eventhub_module._PREPROCESS_MODES, "kafka", _spy)

    entity = _entity(
        {
            "provider_type": "eventhub",
            "provider.eventhub.connectionString": _connection_string(),
            "provider.eventhub.name": "my-hub",
            "provider.startingPosition": "earliest",
            "provider.preprocess": "kafka",
            "provider.amqp_headers": "true",
        }
    )
    provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

    provider.read_entity(entity)

    assert received_kwargs["amqp_headers"] is True


class TestEventHubDeclarableStreamingSourceSpec:
    def test_provider_implements_declarable_streaming_source_capability(self, provider):
        assert is_declarable_streaming_source(provider) is True

    def test_valid_kafka_config_produces_secret_safe_spec(self, provider):
        secret = "super-secret-shared-access-key"
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.transport": "kafka",
                "provider.eventhub.connectionString": _connection_string(secret),
                "provider.eventhub.name": "my-hub",
                "provider.eventhub.consumerGroup": "$Default",
                "provider.startingPosition": "earliest",
                "provider.maxEventsPerTrigger": "500",
                "provider.operationTimeout": "45000",
                "provider.kafka.includeHeaders": "true",
                "provider.preprocess": "kafka",
                "provider.amqp_headers": "true",
            }
        )

        spec = provider.streaming_source_spec(entity)

        assert spec.is_valid is True
        provider.spark.read.format.assert_not_called()
        provider.spark.readStream.format.assert_not_called()
        assert spec.provider_type == "eventhub"
        assert spec.source_format == "kafka"
        assert spec.source_identity == "my-hub@example.servicebus.windows.net"
        assert spec.supported_option_names == DECLARABLE_SUPPORTED_TAGS
        assert "provider.eventhub.connectionString" in spec.applied_option_names
        assert "provider.kafka.includeHeaders" in spec.applied_option_names
        assert spec.preprocessing.mode == "kafka"
        assert spec.preprocessing.amqp_headers is True
        assert spec.preprocessing.kafka_headers_included is True
        rendered = f"{spec!r} {spec} {asdict(spec)}"
        assert secret not in rendered
        assert "SharedAccessKey" not in rendered

    def test_entity_path_names_the_declared_source(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.transport": "kafka",
                "provider.eventhub.connectionString": _connection_string() + "EntityPath=orders",
            }
        )

        spec = provider.streaming_source_spec(entity)

        assert spec.is_valid is True
        assert spec.source_identity == "orders@example.servicebus.windows.net"

    @pytest.mark.parametrize(
        "tag, tags",
        [
            (
                "provider.eventhub.connectionString",
                {"provider.eventhub.name": "my-hub", "provider.transport": "kafka"},
            ),
            (
                "provider.eventhub.connectionString",
                {
                    "provider.eventhub.connectionString": "Endpoint=sb://example.servicebus.windows.net/;",
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                },
            ),
            (
                "provider.eventhub.name",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.transport": "kafka",
                },
            ),
            (
                "provider.eventhub.name",
                {
                    "provider.eventhub.connectionString": _connection_string()
                    + "EntityPath=other-hub",
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                },
            ),
            (
                "provider.transport",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "nats",
                },
            ),
            (
                "provider.transport",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "eventhubs",
                },
            ),
            (
                "provider.startingPosition",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                    "provider.startingPosition": '{"offset":"@123"}',
                },
            ),
            (
                "provider.preprocess",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                    "provider.preprocess": "protobuf",
                },
            ),
            (
                "provider.maxEventsPerTrigger",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                    "provider.maxEventsPerTrigger": "many",
                },
            ),
            (
                "provider.operationTimeout",
                {
                    "provider.eventhub.connectionString": _connection_string(),
                    "provider.eventhub.name": "my-hub",
                    "provider.transport": "kafka",
                    "provider.operationTimeout": "slow",
                },
            ),
        ],
    )
    def test_invalid_config_produces_secret_safe_issues(self, provider, tag, tags):
        entity = _entity({"provider_type": "eventhub", **tags})

        spec = provider.streaming_source_spec(entity)

        assert spec.is_valid is False
        assert tag in {issue.tag for issue in spec.validation_issues}
        rendered = f"{spec!r} {' '.join(str(issue) for issue in spec.validation_issues)}"
        assert "abc123" not in rendered
        assert "SharedAccessKey" not in rendered

    def test_fabric_auto_transport_lowers_to_kafka(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
            }
        )

        spec = provider.streaming_source_spec(entity)

        assert spec.source_format == "kafka"
        assert not any(issue.tag == "provider.transport" for issue in spec.validation_issues)

    def test_explicit_eventhubs_transport_is_invalid_for_lakeflow_spec(self, provider):
        entity = _entity(
            {
                "provider_type": "eventhub",
                "provider.transport": "eventhubs",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
            }
        )

        spec = provider.streaming_source_spec(entity)

        assert spec.source_format == "eventhubs"
        issues = [i for i in spec.validation_issues if i.tag == "provider.transport"]
        assert issues and "kafka" in str(issues[0])

    def test_declarative_source_option_is_not_forwarded_to_kafka_options(self, provider):
        config = {
            "eventhub.connectionString": _connection_string(),
            "eventhub.name": "my-hub",
            DECLARATIVE_SOURCE_OPTION: True,
        }

        kafka_config = provider._build_kafka_config(config, streaming=True)

        assert DECLARATIVE_SOURCE_OPTION not in kafka_config


class TestWatermarkedBatchRead:
    """A watermarked batch read cannot track a position in an Event Hub, so
    it reads the full retained backlog and warns, naming availableNow."""

    def _entity(self):
        return _entity(
            {
                "provider_type": "eventhub",
                "provider.eventhub.connectionString": _connection_string(),
                "provider.eventhub.name": "my-hub",
                "provider.startingPosition": "earliest",
            }
        )

    @pytest.mark.parametrize("cursor", [None, '{"my-hub": {"0": 5}}'])
    def test_reads_the_full_backlog_without_a_cursor(self, provider, cursor):
        loaded = provider.spark.read.format.return_value.options.return_value.load
        loaded.return_value = MagicMock()

        df, new_cursor = provider.read_entity_changes(self._entity(), cursor)

        assert df is not None
        assert new_cursor is None
        provider.spark.read.format.assert_called_once_with("kafka")
        assert (
            provider.spark.read.format.return_value.options.call_args.kwargs["startingOffsets"]
            == "earliest"
        )

    def test_warns_and_names_available_now(self, provider):
        provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()

        provider.read_entity_changes(self._entity(), None)

        warnings = [str(c.args[0]) for c in provider.logger.warning.call_args_list]
        assert any("availableNow" in w and "use_watermark" in w for w in warnings)

    def test_watermark_manager_uses_the_provider_read(self, provider):
        from kindling.watermarking import WatermarkManager

        provider.spark.read.format.return_value.options.return_value.load.return_value = MagicMock()
        manager = WatermarkManager.__new__(WatermarkManager)
        manager.logger = MagicMock()
        manager.emit = MagicMock()
        manager.get_cursor = MagicMock(return_value=None)
        manager._provider_for = MagicMock(return_value=provider)
        pipe = MagicMock(pipeid="bronze.ingest")
        pipe.name = "bronze.ingest"

        df, cursor = manager._read_changes(self._entity(), pipe)

        assert df is not None and cursor is None
        manager.logger.warning.assert_not_called()
        warnings = [str(c.args[0]) for c in provider.logger.warning.call_args_list]
        assert any("availableNow" in w for w in warnings)
