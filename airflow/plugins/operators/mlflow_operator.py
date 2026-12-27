"""Operateur Airflow de suivi des experiences Machine Learning."""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess

from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator


RESULT_PREFIX = "DATAMLOPS_RESULT="

COMMAND = "log_mlflow_experiments"


class MLflowTrackingOperator(BaseOperator):
    """Execute le suivi MLflow dans un environnement Python dedie."""

    template_fields = (
        "pipeline_run_id",
        "start",
        "end",
        "output_root",
        "tracking_uri",
        "git_commit",
    )

    ui_color = "#DCEAF7"

    def __init__(
        self,
        *,
        pipeline_run_id: str,
        start: str,
        end: str,
        output_root: str,
        tracking_uri: str,
        git_commit: str,
        project_root: str,
        python_executable: str,
        process_timeout: int = 900,
        **kwargs: Any,
    ) -> None:

        super().__init__(**kwargs)

        self.pipeline_run_id = pipeline_run_id
        self.start = start
        self.end = end
        self.output_root = output_root
        self.tracking_uri = tracking_uri
        self.git_commit = git_commit
        self.project_root = project_root
        self.python_executable = python_executable
        self.process_timeout = process_timeout

        self._process: subprocess.Popen | None = None

    def _validate_configuration(self) -> None:
        """Controle la configuration apres rendu des templates."""

        if not isinstance(self.pipeline_run_id, str):
            raise AirflowException(
                "Identifiant du pipeline invalide."
            )

        if re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
            self.pipeline_run_id,
        ) is None:
            raise AirflowException(
                "Identifiant du pipeline invalide."
            )

        try:

            start = datetime.fromisoformat(self.start)
            end = datetime.fromisoformat(self.end)

        except (TypeError, ValueError) as error:

            raise AirflowException(
                "Intervalle temporel invalide."
            ) from error

        if (
            start.utcoffset() is None
            or end.utcoffset() is None
            or start >= end
        ):
            raise AirflowException(
                "Intervalle temporel invalide."
            )

        if (
            not isinstance(self.git_commit, str)
            or re.fullmatch(
                r"[0-9a-f]{40}",
                self.git_commit,
            ) is None
        ):
            raise AirflowException(
                "Empreinte Git invalide."
            )

        project = Path(self.project_root)

        if (
            not project.is_absolute()
            or not project.is_dir()
            or not (
                project / "ml" / "pipeline_cli.py"
            ).is_file()
        ):
            raise AirflowException(
                "Repertoire du projet invalide."
            )

        executable = Path(self.python_executable)

        if (
            not executable.is_absolute()
            or not executable.is_file()
            or not os.access(executable, os.X_OK)
        ):
            raise AirflowException(
                "Executable Python ML invalide."
            )

        if not Path(self.output_root).is_absolute():
            raise AirflowException(
                "Le repertoire de sortie doit etre absolu."
            )

        try:

            uri = urlsplit(self.tracking_uri)

            valid_uri = (
                uri.scheme in {"http", "https"}
                and bool(uri.hostname)
                and uri.username is None
                and uri.password is None
                and not uri.query
                and not uri.fragment
            )

            _ = uri.port

        except (TypeError, ValueError) as error:

            raise AirflowException(
                "URI MLflow invalide."
            ) from error

        if not valid_uri:
            raise AirflowException(
                "URI MLflow invalide."
            )

        if (
            type(self.process_timeout) is not int
            or self.process_timeout <= 0
        ):
            raise AirflowException(
                "Delai maximal invalide."
            )

    def _build_command(self) -> list[str]:
        """Construit la commande sans interpretation Shell."""

        return [
            self.python_executable,
            "-u",
            "-m",
            "ml.pipeline_cli",
            COMMAND,
            "--run-id",
            self.pipeline_run_id,
            "--start",
            self.start,
            "--end",
            self.end,
            "--output-root",
            self.output_root,
            "--tracking-uri",
            self.tracking_uri,
            "--git-commit",
            self.git_commit,
        ]

    def _build_environment(self) -> dict[str, str]:
        """Prepare un environnement Python independant."""

        environment = os.environ.copy()

        for key in (
            "PYTHONHOME",
            "PYTHONPATH",
            "VIRTUAL_ENV",
            "MLFLOW_TRACKING_URI",
            "MLFLOW_REGISTRY_URI",
        ):
            environment.pop(key, None)

        executable = Path(self.python_executable)

        environment["VIRTUAL_ENV"] = str(
            executable.parent.parent
        )

        environment["PATH"] = (
            str(executable.parent)
            + os.pathsep
            + environment.get("PATH", "")
        )

        environment.update({
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONUNBUFFERED": "1",
            "OMP_NUM_THREADS": "2",
            "OPENBLAS_NUM_THREADS": "2",
            "MKL_NUM_THREADS": "2",
        })

        return environment

    def _parse_result(
        self,
        output: str,
    ) -> dict[str, Any]:
        """Extrait et controle le resultat structure du pipeline."""

        results = [
            line[len(RESULT_PREFIX):]
            for line in output.splitlines()
            if line.startswith(RESULT_PREFIX)
        ]

        if len(results) != 1:
            raise AirflowException(
                "Resultat structure absent ou ambigu."
            )

        try:

            result = json.loads(results[0])

        except json.JSONDecodeError as error:

            raise AirflowException(
                "Resultat JSON invalide."
            ) from error

        if not isinstance(result, dict):
            raise AirflowException(
                "Structure du resultat invalide."
            )

        expected = {
            "command": COMMAND,
            "run_id": self.pipeline_run_id,
            "status": "success",
            "stage": "tracking",
            "stage_status": "complete",
            "runs_completed": 9,
            "native_models_verified": 9,
            "automatic_promotion": False,
        }

        for key, value in expected.items():

            if (
                type(result.get(key)) is not type(value)
                or result.get(key) != value
            ):
                raise AirflowException(
                    f"Resultat MLflow non conforme : {key}"
                )

        experiment_id = result.get(
            "mlflow_experiment_id"
        )

        if (
            not isinstance(experiment_id, str)
            or re.fullmatch(
                r"[0-9]+",
                experiment_id,
            ) is None
        ):
            raise AirflowException(
                "Identifiant MLflow invalide."
            )

        return {
            **expected,
            "mlflow_experiment_id": experiment_id,
        }

    def _stop_process(self) -> None:
        """Arrete le groupe du processus ML sous Linux."""

        process = self._process

        if process is None:
            return

        if process.poll() is not None:
            return

        try:

            os.killpg(
                process.pid,
                signal.SIGTERM,
            )

        except ProcessLookupError:

            return

        try:

            process.wait(timeout=10)

        except subprocess.TimeoutExpired:

            try:

                os.killpg(
                    process.pid,
                    signal.SIGKILL,
                )

            except ProcessLookupError:

                pass

            process.wait(timeout=10)

    def execute(
        self,
        context: dict,
    ) -> dict[str, Any]:
        """Execute le tracking et retourne un resultat XCom leger."""

        self._validate_configuration()

        self.log.info(
            "Demarrage du suivi MLflow : %s",
            self.pipeline_run_id,
        )

        try:

            self._process = subprocess.Popen(
                self._build_command(),
                cwd=self.project_root,
                env=self._build_environment(),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                shell=False,
                start_new_session=True,
            )

            try:

                stdout, stderr = (
                    self._process.communicate(
                        timeout=self.process_timeout
                    )
                )

            except subprocess.TimeoutExpired as error:

                self._stop_process()

                raise AirflowException(
                    "Delai maximal du tracking depasse."
                ) from error

            if self._process.returncode != 0:

                self.log.error(
                    "Echec du processus ML : code %s",
                    self._process.returncode,
                )

                raise AirflowException(
                    "Echec de l'enregistrement MLflow."
                )

            result = self._parse_result(stdout)

            self.log.info(
                "Tracking termine : experience %s, "
                "%s runs, %s modeles.",
                result["mlflow_experiment_id"],
                result["runs_completed"],
                result["native_models_verified"],
            )

            return result

        except OSError as error:

            raise AirflowException(
                "Impossible d'executer le processus ML."
            ) from error

        finally:

            try:
                self._stop_process()
            finally:
                self._process = None

    def on_kill(self) -> None:
        """Arrete le processus ML lors de l'annulation Airflow."""

        self.log.warning(
            "Annulation du suivi MLflow."
        )

        self._stop_process()
