"""Tests unitaires de la configuration PostgreSQL."""

from dataclasses import FrozenInstanceError

import pytest

from ml.config import ConfigurationError, DatabaseConfig


@pytest.fixture
def settings():
    return {
        "host": "127.0.0.1",
        "port": 5433,
        "database": "test_database",
        "user": "test_user",
        "password": "test_password",
        "connect_timeout": 5,
    }


@pytest.fixture
def env_settings(monkeypatch):
    values = {
        "POSTGRES_HOST": "127.0.0.1",
        "POSTGRES_PORT": "5433",
        "POSTGRES_DB": "test_database",
        "POSTGRES_USER": "test_user",
        "POSTGRES_PASSWORD": "test_password",
        "POSTGRES_CONNECT_TIMEOUT": "5",
    }

    for key, value in values.items():
        monkeypatch.setenv(key, value)

    return values


def test_valid_configuration(settings):
    config = DatabaseConfig(**settings)

    assert config.host == "127.0.0.1"
    assert config.port == 5433
    assert config.database == "test_database"


@pytest.mark.parametrize(
    "port",
    [0, -1, 65536, True, 5433.5, "5433", None],
)
def test_invalid_port(settings, port):
    settings["port"] = port

    with pytest.raises(ConfigurationError):
        DatabaseConfig(**settings)


@pytest.mark.parametrize(
    "name",
    ["host", "database", "user", "password"],
)
@pytest.mark.parametrize("value", ["", "   ", None])
def test_invalid_required_field(settings, name, value):
    settings[name] = value

    with pytest.raises(ConfigurationError):
        DatabaseConfig(**settings)


@pytest.mark.parametrize(
    "timeout",
    [0, -1, True, 1.5, "5", None],
)
def test_invalid_timeout(settings, timeout):
    settings["connect_timeout"] = timeout

    with pytest.raises(ConfigurationError):
        DatabaseConfig(**settings)


def test_password_not_in_repr(settings):
    config = DatabaseConfig(**settings)

    assert settings["password"] not in repr(config)


def test_configuration_is_immutable(settings):
    config = DatabaseConfig(**settings)

    with pytest.raises(FrozenInstanceError):
        config.port = 5432


def test_connection_kwargs(settings):
    config = DatabaseConfig(**settings)

    assert config.connection_kwargs() == {
        "host": "127.0.0.1",
        "port": 5433,
        "dbname": "test_database",
        "user": "test_user",
        "password": "test_password",
        "connect_timeout": 5,
    }


def test_from_environment(env_settings):
    config = DatabaseConfig.from_env()

    assert config.port == 5433
    assert config.database == "test_database"


@pytest.mark.parametrize(
    "key",
    [
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ],
)
def test_missing_environment_variable(
    env_settings, monkeypatch, key
):
    monkeypatch.delenv(key)

    with pytest.raises(ConfigurationError):
        DatabaseConfig.from_env()


@pytest.mark.parametrize(
    "key",
    ["POSTGRES_PORT", "POSTGRES_CONNECT_TIMEOUT"],
)
def test_invalid_numeric_environment(
    env_settings, monkeypatch, key
):
    monkeypatch.setenv(key, "invalid")

    with pytest.raises(ConfigurationError):
        DatabaseConfig.from_env()


def test_missing_env_file(tmp_path):
    with pytest.raises(ConfigurationError):
        DatabaseConfig.from_env(tmp_path / "missing.env")


def test_load_env_file(
    tmp_path, monkeypatch, env_settings
):
    for key in env_settings:
        monkeypatch.delenv(key, raising=False)

    path = tmp_path / "test.env"

    path.write_text(
        "\n".join(
            f"{key}={value}"
            for key, value in env_settings.items()
        ),
        encoding="utf-8",
    )

    config = DatabaseConfig.from_env(path)

    assert config.port == 5433
    assert config.user == "test_user"


def test_environment_priority(
    tmp_path, env_settings, monkeypatch
):
    path = tmp_path / "test.env"

    path.write_text(
        "POSTGRES_PORT=5432\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("POSTGRES_PORT", "5433")

    config = DatabaseConfig.from_env(path)

    assert config.port == 5433


def test_default_timeout(env_settings, monkeypatch):
    monkeypatch.delenv("POSTGRES_CONNECT_TIMEOUT")

    config = DatabaseConfig.from_env()

    assert config.connect_timeout == 5
