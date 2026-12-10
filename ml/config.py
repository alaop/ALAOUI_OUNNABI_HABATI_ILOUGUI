"""Configuration de la connexion PostgreSQL."""

from dataclasses import dataclass, field
from pathlib import Path
import os

from dotenv import dotenv_values


class ConfigurationError(ValueError):
    """Erreur de configuration PostgreSQL."""


@dataclass(frozen=True, slots=True)
class DatabaseConfig:
    """Parametres de connexion a PostgreSQL."""

    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)
    connect_timeout: int = 5

    def __post_init__(self) -> None:
        for name in ("host", "database", "user", "password"):
            value = getattr(self, name)

            if not isinstance(value, str) or not value.strip():
                raise ConfigurationError(
                    f"Parametre obligatoire invalide : {name}"
                )

        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise ConfigurationError("Port PostgreSQL invalide")

        if (
            type(self.connect_timeout) is not int
            or self.connect_timeout <= 0
        ):
            raise ConfigurationError("Delai de connexion invalide")

    @classmethod
    def from_env(
        cls,
        env_file: str | Path | None = None,
    ) -> "DatabaseConfig":
        """Charge la configuration sans modifier l'environnement."""

        values = {}

        if env_file is not None:
            path = Path(env_file)

            if not path.is_file():
                raise ConfigurationError(
                    "Fichier de configuration introuvable"
                )

            values.update(dotenv_values(path))

        values.update(os.environ)

        required = (
            "POSTGRES_HOST",
            "POSTGRES_PORT",
            "POSTGRES_DB",
            "POSTGRES_USER",
            "POSTGRES_PASSWORD",
        )

        missing = [
            key for key in required
            if not values.get(key)
            or not values[key].strip()
        ]

        if missing:
            raise ConfigurationError(
                "Parametres manquants : " + ", ".join(missing)
            )

        try:
            port = int(values["POSTGRES_PORT"])
            timeout = int(
                values.get("POSTGRES_CONNECT_TIMEOUT", "5")
            )
        except (TypeError, ValueError):
            raise ConfigurationError(
                "Parametre numerique invalide"
            ) from None

        return cls(
            host=values["POSTGRES_HOST"],
            port=port,
            database=values["POSTGRES_DB"],
            user=values["POSTGRES_USER"],
            password=values["POSTGRES_PASSWORD"],
            connect_timeout=timeout,
        )

    def connection_kwargs(self) -> dict:
        """Retourne les parametres attendus par psycopg2."""

        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
            "connect_timeout": self.connect_timeout,
        }
