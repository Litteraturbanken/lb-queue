import pytest

import lb_queue
from lb_queue.config import (
    CloudflareConfig,
    NatsConfig,
    configure_from_env,
    load_backend_from_env,
)
from lb_queue.errors import QueueConfigurationError
from lb_queue.fake import FakeBackend


def cloudflare_env() -> dict[str, str]:
    return {
        "LB_QUEUE_BACKEND": "cloudflare",
        "LB_QUEUE_CLOUDFLARE_ACCOUNT_ID": "account",
        "LB_QUEUE_CLOUDFLARE_API_TOKEN": "secret-token",
        "LB_QUEUE_CLOUDFLARE_CHANNELS_JSON": '{"index.request":"queue-index"}',
    }


def nats_env() -> dict[str, str]:
    return {
        "LB_QUEUE_BACKEND": "nats",
        "LB_QUEUE_NATS_URL": "nats://localhost:4222",
        "LB_QUEUE_NATS_USERNAME": "relay",
        "LB_QUEUE_NATS_PASSWORD": "secret-password",
        "LB_QUEUE_NATS_STREAM": "LB_PIPELINE_REQUESTS",
        "LB_QUEUE_NATS_CHANNELS_JSON": '{"index.request":"lb.index.request.red"}',
        "LB_QUEUE_NATS_DURABLES_JSON": '{"index.request":"lb-index-relay"}',
    }


def test_cloudflare_config_parses_channel_map_and_default_timeout():
    config = CloudflareConfig.from_env(cloudflare_env())

    assert config.account_id == "account"
    assert config.api_token == "secret-token"
    assert config.channels == {"index.request": "queue-index"}
    assert config.timeout == 10.0


def test_nats_config_parses_consumer_settings():
    config = NatsConfig.from_env(nats_env())

    assert config.url == "nats://localhost:4222"
    assert config.stream == "LB_PIPELINE_REQUESTS"
    assert config.channels == {"index.request": "lb.index.request.red"}
    assert config.durables == {"index.request": "lb-index-relay"}
    assert config.connect_timeout == 5.0


def test_nats_config_allows_publisher_without_stream_or_durables():
    env = nats_env()
    env.pop("LB_QUEUE_NATS_STREAM")
    env.pop("LB_QUEUE_NATS_DURABLES_JSON")

    config = NatsConfig.from_env(env)

    assert config.stream is None
    assert config.durables == {}


def test_nats_config_allows_anonymous_internal_publisher():
    env = nats_env()
    env.pop("LB_QUEUE_NATS_USERNAME")
    env.pop("LB_QUEUE_NATS_PASSWORD")

    config = NatsConfig.from_env(env)

    assert config.username is None
    assert config.password is None


@pytest.mark.parametrize(
    "missing", ["LB_QUEUE_NATS_USERNAME", "LB_QUEUE_NATS_PASSWORD"]
)
def test_nats_config_rejects_partial_credentials(missing):
    env = nats_env()
    env.pop(missing)

    with pytest.raises(QueueConfigurationError, match="must be set together"):
        NatsConfig.from_env(env)


@pytest.mark.parametrize(
    "config_class,env,key",
    [
        (CloudflareConfig, cloudflare_env(), "LB_QUEUE_CLOUDFLARE_ACCOUNT_ID"),
        (CloudflareConfig, cloudflare_env(), "LB_QUEUE_CLOUDFLARE_API_TOKEN"),
        (NatsConfig, nats_env(), "LB_QUEUE_NATS_URL"),
    ],
)
def test_required_configuration_names_missing_variable(config_class, env, key):
    env.pop(key)

    with pytest.raises(QueueConfigurationError, match=key):
        config_class.from_env(env)


@pytest.mark.parametrize(
    "config_class,env,key",
    [
        (CloudflareConfig, cloudflare_env(), "LB_QUEUE_CLOUDFLARE_CHANNELS_JSON"),
        (NatsConfig, nats_env(), "LB_QUEUE_NATS_CHANNELS_JSON"),
    ],
)
@pytest.mark.parametrize(
    "value",
    ["not-json", "[]", "{}", '{"":"target"}', '{"channel":""}', '{"channel":3}'],
)
def test_channel_map_requires_nonempty_string_mapping(config_class, env, key, value):
    env[key] = value

    with pytest.raises(QueueConfigurationError, match=key):
        config_class.from_env(env)


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "slow"])
def test_http_timeout_requires_positive_finite_number(value):
    env = cloudflare_env()
    env["LB_QUEUE_HTTP_TIMEOUT"] = value

    with pytest.raises(QueueConfigurationError, match="LB_QUEUE_HTTP_TIMEOUT"):
        CloudflareConfig.from_env(env)


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "slow"])
def test_nats_timeout_requires_positive_finite_number(value):
    env = nats_env()
    env["LB_QUEUE_NATS_CONNECT_TIMEOUT"] = value

    with pytest.raises(QueueConfigurationError, match="LB_QUEUE_NATS_CONNECT_TIMEOUT"):
        NatsConfig.from_env(env)


def test_configuration_error_does_not_include_secret():
    env = cloudflare_env()
    env["LB_QUEUE_CLOUDFLARE_API_TOKEN"] = "do-not-print"
    env["LB_QUEUE_CLOUDFLARE_CHANNELS_JSON"] = "not-json"

    with pytest.raises(QueueConfigurationError) as exc_info:
        CloudflareConfig.from_env(env)

    assert "do-not-print" not in str(exc_info.value)


def test_load_backend_from_env_constructs_fake():
    backend = load_backend_from_env({"LB_QUEUE_BACKEND": " fake "})

    assert isinstance(backend, FakeBackend)


@pytest.mark.parametrize("value", ["", "redis", "NATS-streaming"])
def test_load_backend_from_env_rejects_unknown_backend(value):
    with pytest.raises(QueueConfigurationError, match="LB_QUEUE_BACKEND"):
        load_backend_from_env({"LB_QUEUE_BACKEND": value})


def test_configure_from_env_replaces_module_queue():
    lb_queue._reset_for_tests()

    queue = configure_from_env(
        {"LB_QUEUE_BACKEND": "fake"}, service="tests", component="script"
    )

    assert lb_queue.get_queue() is queue
    assert isinstance(queue.backend, FakeBackend)
    assert queue.service == "tests"
    assert queue.component == "script"
