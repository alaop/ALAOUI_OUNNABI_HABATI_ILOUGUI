"""Interface en ligne de commande du pipeline ML automatise."""

from __future__ import annotations

import argparse
import json
import re
import sys

from datetime import datetime
from pathlib import Path
from typing import Sequence

from ml.config import DatabaseConfig

from ml.pipeline import (
    PipelineConfig,
    initialize_run,
    verify_data_readiness,
    extract_dataset,
    prepare_dataset,
    train_models,
    evaluate_models,
    log_mlflow_experiments,
)


COMMANDS = (
    "verify_data_readiness",
    "extract_dataset",
    "prepare_dataset",
    "train_models",
    "evaluate_models",
    "log_mlflow_experiments",
)


def build_parser() -> argparse.ArgumentParser:
    """Construit les arguments de l'interface CLI."""

    parser = argparse.ArgumentParser(
        description="Execution des etapes du pipeline ML."
    )

    parser.add_argument(
        "command",
        choices=COMMANDS,
    )

    parser.add_argument(
        "--run-id",
        required=True,
    )

    parser.add_argument(
        "--start",
        required=True,
    )

    parser.add_argument(
        "--end",
        required=True,
    )

    parser.add_argument(
        "--output-root",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--env-file",
        type=Path,
    )

    parser.add_argument(
        "--tracking-uri",
    )

    parser.add_argument(
        "--git-commit",
    )

    return parser


def build_config(
    arguments: argparse.Namespace,
) -> PipelineConfig:
    """Construit la configuration partagee du pipeline."""

    return PipelineConfig(
        run_id=arguments.run_id,
        start=datetime.fromisoformat(
            arguments.start
        ),
        end=datetime.fromisoformat(
            arguments.end
        ),
        output_root=arguments.output_root,
    )


def validate_arguments(
    arguments: argparse.Namespace,
) -> None:
    """Controle les arguments propres a chaque commande."""

    if arguments.command in {
        "verify_data_readiness",
        "extract_dataset",
    }:
        if arguments.env_file is None:
            raise ValueError(
                "Le fichier de configuration PostgreSQL "
                "est obligatoire."
            )

        if not arguments.env_file.is_file():
            raise ValueError(
                "Fichier de configuration introuvable."
            )

    if arguments.command == "log_mlflow_experiments":

        if not arguments.tracking_uri:
            raise ValueError(
                "L'URI MLflow est obligatoire."
            )

        if not arguments.git_commit:
            raise ValueError(
                "Le commit Git est obligatoire."
            )

        if re.fullmatch(
            r"[0-9a-f]{40}",
            arguments.git_commit,
        ) is None:
            raise ValueError(
                "Empreinte Git invalide."
            )


def execute_command(
    arguments: argparse.Namespace,
) -> dict:
    """Execute une seule etape du pipeline."""

    validate_arguments(arguments)

    config = build_config(arguments)

    initialize_run(config)

    command = arguments.command

    if command == "verify_data_readiness":

        database = DatabaseConfig.from_env(
            arguments.env_file
        )

        return verify_data_readiness(
            config,
            database,
        )

    if command == "extract_dataset":

        database = DatabaseConfig.from_env(
            arguments.env_file
        )

        return extract_dataset(
            config,
            database,
        )

    if command == "prepare_dataset":
        return prepare_dataset(config)

    if command == "train_models":
        return train_models(config)

    if command == "evaluate_models":
        return evaluate_models(config)

    if command == "log_mlflow_experiments":

        return log_mlflow_experiments(
            config,
            arguments.tracking_uri,
            arguments.git_commit,
        )

    raise ValueError(
        "Commande non prise en charge."
    )


def main(
    argv: Sequence[str] | None = None,
) -> int:
    """Point d'entree de l'interface CLI."""

    parser = build_parser()

    arguments = parser.parse_args(argv)

    try:
        report = execute_command(arguments)

        if not isinstance(report, dict):
            raise TypeError(
                "Rapport du pipeline invalide."
            )

        summary = {
            "command": arguments.command,
            "run_id": arguments.run_id,
            "status": "success",
        }

        for key in (
            "stage",
            "status",
            "mlflow_experiment_id",
            "runs_completed",
            "native_models_verified",
            "automatic_promotion",
        ):
            if key in report:
                target_key = (
                    "stage_status"
                    if key == "status"
                    else key
                )

                summary[target_key] = report[key]

        print(
            "DATAMLOPS_RESULT="
            + json.dumps(
                summary,
                ensure_ascii=True,
                allow_nan=False,
            ),
            flush=True,
        )

        return 0

    except Exception as error:

        print(
            "Echec de la commande "
            f"{arguments.command} : "
            f"{type(error).__name__}",
            file=sys.stderr,
            flush=True,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
