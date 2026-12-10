"""Service HTTP de detection des anomalies de qualite de l'air."""

from __future__ import annotations

import logging

from contextlib import asynccontextmanager
from typing import Callable

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from api.model_loader import (
    LoadedModel,
    ModelSettings,
    load_production_model,
)
from api.schemas import (
    HealthResponse,
    PredictionRequest,
    PredictionResponse,
)


logger = logging.getLogger(__name__)


def create_app(
    settings: ModelSettings | None = None,
    model_loader: Callable[
        [ModelSettings], LoadedModel
    ] = load_production_model,
) -> FastAPI:
    """Construire le service et son cycle de vie."""

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        """Charger le modele une seule fois au demarrage."""

        application.state.model = None

        try:
            configuration = (
                settings
                if settings is not None
                else ModelSettings.from_env()
            )

            application.state.model = model_loader(
                configuration
            )

            model = application.state.model

            logger.info(
                "Modele charge : %s, version %s, seuil %.6f",
                model.name,
                model.version,
                model.threshold,
            )

        except Exception as exc:
            application.state.model = None

            logger.error(
                "Chargement du modele impossible : %s",
                type(exc).__name__,
            )

        try:
            yield

        finally:
            application.state.model = None

            logger.info("Service de prediction arrete")

    application = FastAPI(
        title="DataMLOps - Detection des anomalies",
        description=(
            "Service experimental de prediction des anomalies "
            "de qualite de l'air utilisant un modele approuve "
            "dans MLflow Model Registry."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    application.state.model = None

    @application.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request,
        exc: RequestValidationError,
    ):
        """Retourner des erreurs de validation serialisables."""

        errors = [
            {
                "loc": list(error["loc"]),
                "msg": error["msg"],
                "type": error["type"],
            }
            for error in exc.errors()
        ]

        return JSONResponse(
            status_code=422,
            content={"detail": errors},
        )

    @application.get(
        "/health",
        response_model=HealthResponse,
        responses={
            503: {
                "model": HealthResponse,
                "description": "Modele indisponible",
            },
        },
        tags=["Disponibilite"],
    )
    def health(request: Request):
        """Verifier la disponibilite du modele."""

        model = request.app.state.model

        if model is None:
            result = HealthResponse(
                status="unavailable",
                model_loaded=False,
            )

            return JSONResponse(
                status_code=503,
                content=result.model_dump(mode="json"),
            )

        return HealthResponse(
            status="healthy",
            model_loaded=True,
            model_name=model.name,
            model_version=model.version,
            model_stage=model.stage,
            threshold=model.threshold,
        )

    @application.post(
        "/predict",
        response_model=PredictionResponse,
        responses={
            422: {
                "description": "Donnees invalides",
            },
            503: {
                "description": "Modele indisponible",
            },
            500: {
                "description": "Erreur interne de prediction",
            },
        },
        tags=["Prediction"],
    )
    def predict(
        payload: PredictionRequest,
        request: Request,
    ):
        """Calculer une prediction individuelle."""

        model = request.app.state.model

        if model is None:
            raise HTTPException(
                status_code=503,
                detail="Modele de prediction indisponible",
            )

        try:
            result = model.predict(
                payload.model_dump()
            )

            return PredictionResponse(
                prediction=result.prediction,
                label=result.label,
                probability_anomaly=(
                    result.probability_anomaly
                ),
                threshold=result.threshold,
                model_version=result.model_version,
            )

        except Exception as exc:
            logger.error(
                "Erreur interne de prediction : %s",
                type(exc).__name__,
            )

            raise HTTPException(
                status_code=500,
                detail="Erreur interne de prediction",
            ) from exc

    return application


app = create_app()
