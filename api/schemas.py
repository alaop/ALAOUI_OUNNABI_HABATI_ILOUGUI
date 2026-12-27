"""Schemas de validation des requetes et reponses API."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


Measurement = Annotated[
    float,
    Field(strict=True, allow_inf_nan=False),
]

Probability = Annotated[
    float,
    Field(ge=0.0, le=1.0, allow_inf_nan=False),
]


class PredictionRequest(BaseModel):
    """Mesures individuelles du capteur."""

    model_config = ConfigDict(extra="forbid")

    pm2_5: Measurement | None
    pm10: Measurement | None
    no2: Measurement | None
    o3: Measurement | None
    temperature: Measurement | None
    humidity: Measurement | None


class PredictionResponse(BaseModel):
    """Resultat de detection d'une anomalie."""

    model_config = ConfigDict(extra="forbid")

    prediction: Literal[0, 1]
    label: Literal["normal", "anomaly"]
    probability_anomaly: Probability
    threshold: Probability
    model_version: str

    @model_validator(mode="after")
    def validate_consistency(self):
        """Verifier la coherence du resultat scientifique."""

        expected = int(
            self.probability_anomaly >= self.threshold
        )

        if self.prediction != expected:
            raise ValueError(
                "Prediction incompatible avec le seuil"
            )

        expected_label = (
            "anomaly" if expected == 1 else "normal"
        )

        if self.label != expected_label:
            raise ValueError("Etiquette incompatible")

        if (
            not self.model_version.isdigit()
            or int(self.model_version) < 1
        ):
            raise ValueError("Version du modele invalide")

        return self


class HealthResponse(BaseModel):
    """Etat de disponibilite du service."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["healthy", "unavailable"]
    model_loaded: bool
    model_name: str | None = None
    model_version: str | None = None
    model_stage: Literal["Production"] | None = None
    threshold: Probability | None = None


    @model_validator(mode="after")
    def validate_consistency(self):
        """Verifier la coherence de la disponibilite."""

        metadata = (
            self.model_name,
            self.model_version,
            self.model_stage,
            self.threshold,
        )

        if self.status == "healthy":
            if not self.model_loaded:
                raise ValueError("Modele non charge")

            if any(value is None for value in metadata):
                raise ValueError("Metadonnees incompletes")

            if not self.model_name.strip():
                raise ValueError("Nom du modele invalide")

            if (
                not self.model_version.isdigit()
                or int(self.model_version) < 1
            ):
                raise ValueError("Version du modele invalide")

        else:
            if self.model_loaded:
                raise ValueError("Etat du modele incoherent")

            if any(value is not None for value in metadata):
                raise ValueError(
                    "Metadonnees inattendues"
                )

        return self
