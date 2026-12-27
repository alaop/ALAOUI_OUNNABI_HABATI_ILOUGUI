"""Construction des pipelines de pretraitement ML."""

from typing import Literal

import numpy as np
import pandas as pd

from sklearn.compose import ColumnTransformer
from sklearn.impute import MissingIndicator, SimpleImputer
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from ml.extract import BASE_FEATURES, FEATURE_COLUMNS


FeatureSet = Literal["baseline", "enriched"]
ModelFamily = Literal["logistic", "random_forest"]


def get_feature_columns(
    feature_set: FeatureSet,
) -> tuple[str, ...]:
    """Retourne les variables dans leur ordre contractuel."""

    if feature_set == "baseline":
        return tuple(BASE_FEATURES)

    if feature_set == "enriched":
        return tuple(FEATURE_COLUMNS)

    raise ValueError(
        f"Configuration de variables inconnue : {feature_set}"
    )


def select_features(
    dataset: pd.DataFrame,
    feature_set: FeatureSet,
) -> pd.DataFrame:
    """Selectionne uniquement les variables explicatives."""

    if not isinstance(dataset, pd.DataFrame):
        raise TypeError("Un DataFrame est requis")

    if dataset.empty:
        raise ValueError("Le dataset est vide")

    if not dataset.columns.is_unique:
        raise ValueError("Colonnes dupliquees")

    columns = get_feature_columns(feature_set)

    missing = [
        column
        for column in columns
        if column not in dataset.columns
    ]

    if missing:
        raise ValueError(
            f"Variables absentes : {missing}"
        )

    selected = dataset.loc[:, list(columns)].copy()

    for column in columns:
        dtype = selected[column].dtype

        if (
            not pd.api.types.is_numeric_dtype(dtype)
            or pd.api.types.is_bool_dtype(dtype)
            or pd.api.types.is_complex_dtype(dtype)
        ):
            raise TypeError(
                f"Variable non numerique reelle : {column}"
            )

    selected = selected.astype("float64")

    if np.isinf(selected.to_numpy()).any():
        raise ValueError("Valeurs infinies interdites")

    return selected


def build_preprocessor(
    model_family: ModelFamily,
    feature_set: FeatureSet,
) -> ColumnTransformer:
    """Construit un preprocesseur non ajuste."""

    columns = list(
        get_feature_columns(feature_set)
    )

    if model_family not in {
        "logistic",
        "random_forest",
    }:
        raise ValueError(
            f"Famille de modele inconnue : {model_family}"
        )

    numeric_steps = [
        (
            "imputer",
            SimpleImputer(
                strategy="median",
                keep_empty_features=True,
            ),
        ),
    ]

    if model_family == "logistic":
        numeric_steps.append(
            ("scaler", StandardScaler())
        )

    numeric_pipeline = Pipeline(
        numeric_steps
    )

    return ColumnTransformer(
        transformers=[
            (
                "numeric",
                numeric_pipeline,
                columns,
            ),
            (
                "missing",
                MissingIndicator(
                    features="all",
                    sparse=False,
                ),
                columns,
            ),
        ],
        remainder="drop",
        sparse_threshold=0.0,
        verbose_feature_names_out=True,
    )


def fit_preprocessor(
    train: pd.DataFrame,
    model_family: ModelFamily,
    feature_set: FeatureSet,
) -> ColumnTransformer:
    """Ajuste le pretraitement sur les donnees Train."""

    features = select_features(
        train,
        feature_set,
    )

    empty_columns = features.columns[
        features.isna().all()
    ].tolist()

    if empty_columns:
        raise ValueError(
            "Variables entierement manquantes dans Train : "
            f"{empty_columns}"
        )

    preprocessor = build_preprocessor(
        model_family,
        feature_set,
    )

    preprocessor.fit(features)

    return preprocessor


def transform_features(
    dataset: pd.DataFrame,
    preprocessor: ColumnTransformer,
    feature_set: FeatureSet,
) -> pd.DataFrame:
    """Transforme les donnees sans nouvel ajustement."""

    features = select_features(
        dataset,
        feature_set,
    )

    expected = tuple(
        get_feature_columns(feature_set)
    )

    fitted = tuple(
        getattr(
            preprocessor,
            "feature_names_in_",
            (),
        )
    )

    if fitted != expected:
        raise ValueError(
            "Preprocesseur non ajuste ou incompatible"
        )

    transformed = np.asarray(
        preprocessor.transform(features),
        dtype=np.float64,
    )

    names = (
        preprocessor.get_feature_names_out()
    )

    if transformed.shape != (
        len(features),
        2 * len(expected),
    ):
        raise RuntimeError(
            "Dimensions de sortie inattendues"
        )

    if not np.isfinite(transformed).all():
        raise RuntimeError(
            "Sortie non finie apres pretraitement"
        )

    return pd.DataFrame(
        transformed,
        columns=names,
        index=features.index,
    )
