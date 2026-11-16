"""Scoring Isolation Forest d'un micro-batch Spark pour l'exécution locale."""

from __future__ import annotations

import numpy as np

# Pente de la sigmoïde qui transforme decision_function en score d'anomalie
# dans [0, 1]. Partagée avec fraud_ml_pipeline pour garantir que le seuil
# choisi à l'entraînement s'applique à l'identique en streaming.
SCORE_SLOPE = 8.0


def anomaly_scores_from_decision(decision: np.ndarray) -> np.ndarray:
    """Score d'anomalie 0..1 (plus haut = plus suspect) depuis decision_function."""
    return 1.0 / (1.0 + np.exp(np.clip(SCORE_SLOPE * np.asarray(decision), -30.0, 30.0)))


def isolation_forest_batch_scores(model, feature_rows: list[tuple]) -> dict[str, float]:
    """Score les lignes du micro-batch sur le driver avec le modèle sérialisé.

    Les règles, fenêtres, jointures, décisions et écritures restent dans Spark.
    Cette intégration évite les workers Python UDF, qui ne sont pas fiables dans
    l'environnement Windows ciblé. Pour un cluster distribué, remplacer cette
    étape locale par une prédiction vectorisée sur les executors.
    """
    if not feature_rows:
        return {}
    transaction_ids = [str(row[0]) for row in feature_rows]
    matrix = np.asarray([
        [float(value or 0.0) for value in row[1:]]
        for row in feature_rows
    ], dtype=np.float64)
    scores = anomaly_scores_from_decision(model.decision_function(matrix))
    return {transaction_id: float(score) for transaction_id, score in zip(transaction_ids, scores)}