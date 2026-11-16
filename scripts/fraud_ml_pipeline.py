"""Entraîne, évalue et sauvegarde un Isolation Forest sur des événements synthétiques.

Démarche (sections 8.1 à 8.3 du cadrage) :
  1. jeu synthétique étiqueté, cohérent avec les caractéristiques calculées par le streaming ;
  2. séparation train / validation / test (stratifiée) ;
  3. entraînement sur les transactions normales uniquement ;
  4. choix des hyperparamètres et du seuil sur la VALIDATION uniquement ;
  5. mesure finale sur le TEST, comparée aux règles seules et à l'approche combinée ;
  6. sauvegarde du modèle, du seuil et des métriques.
"""

from __future__ import annotations

import argparse
import itertools
import json
import logging
from pathlib import Path

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split

from config import settings
from scripts.isolation_forest_spark import anomaly_scores_from_decision

# Ordre identique à celui des colonnes envoyées par le streaming au scoring.
FEATURES = ["montant", "heure_transaction", "nombre_transactions_5min", "ecart_montant_habituel", "changement_zone", "ip_suspecte", "terminal_code"]
IDX_AMOUNT, IDX_HOUR, IDX_COUNT, IDX_DEVIATION, IDX_ZONE, IDX_IP, IDX_TERMINAL = range(7)

# Grille d'hyperparamètres explorée ; la sélection se fait sur la validation.
PARAM_GRID = {
    "n_estimators": [200, 400],
    "max_samples": [128, 256, 512],
    "max_features": [0.7, 1.0],
}
MIN_RECALL = 0.90   # on privilégie de ne pas manquer de fraude ; relâché si impossible
STABILITY_RUNS = 5  # nombre de graines pour estimer la variabilité des métriques

LOG = logging.getLogger("fraud-ml")


def calculate_anomaly_scores(model, X: np.ndarray) -> np.ndarray:
    """Transforme les scores Isolation Forest en scores d'anomalie entre 0 et 1."""
    return anomaly_scores_from_decision(model.decision_function(X))


# --------------------------------------------------------------------------
# Données synthétiques
# --------------------------------------------------------------------------

def _base_events(rng: np.random.Generator, count: int, night_share: float = 0.0) -> np.ndarray:
    """Transactions au comportement habituel, avec les mêmes conventions que le streaming.

    - nombre_transactions_5min >= 1 (la transaction courante est comptée) ;
    - ip_suspecte et changement_zone sont rares mais non nuls, sinon les arbres ne
      pourraient jamais découper sur ces colonnes constantes ;
    - heures concentrées en journée, avec une part de transactions de nuit.
    """
    hours = np.where(rng.random(count) < 0.85, np.round(rng.normal(14, 4, count)), rng.integers(0, 24, count))
    hours = np.mod(hours, 24)
    if night_share:
        night = rng.random(count) < night_share
        hours[night] = rng.integers(0, 6, int(night.sum()))
    return np.column_stack([
        np.clip(rng.lognormal(np.log(350), 0.75, count), 10, 8000),
        hours,
        1 + rng.poisson(0.4, count),
        np.clip(np.abs(rng.normal(0.4, 0.35, count)), 0, 2.5),
        rng.binomial(1, 0.02, count),
        rng.binomial(1, 0.005, count),
        rng.choice([0, 1, 2], count, p=[0.5, 0.3, 0.2]),
    ])


def make_labeled_dataset(seed: int = 42, normal_count: int = 6000, anomaly_count: int = 600):
    """Retourne X, y (0 normal / 1 fraude) et le nom du scénario de chaque ligne."""
    rng = np.random.default_rng(seed)
    normals = _base_events(rng, normal_count)
    anomalies = _base_events(rng, anomaly_count, night_share=0.3)

    scenarios = rng.choice(["amount", "velocity", "geo", "ip", "mixed"], size=anomaly_count, p=[0.25, 0.20, 0.20, 0.20, 0.15])
    for i, scenario in enumerate(scenarios):
        if scenario in ("amount", "mixed"):
            anomalies[i, IDX_AMOUNT] = rng.uniform(4000, 20000)
            anomalies[i, IDX_DEVIATION] = rng.uniform(0.8, 4.0)
        if scenario in ("velocity", "mixed"):
            anomalies[i, IDX_COUNT] = rng.integers(4, 9)   # strictement > 3, comme la règle
        if scenario in ("geo", "mixed"):
            anomalies[i, IDX_ZONE] = 1
        if scenario in ("ip", "mixed"):
            anomalies[i, IDX_IP] = 1

    X = np.vstack([normals, anomalies]).astype(np.float64)
    y = np.concatenate([np.zeros(normal_count, dtype=np.int64), np.ones(anomaly_count, dtype=np.int64)])
    names = np.concatenate([np.full(normal_count, "normal"), scenarios])
    order = rng.permutation(len(y))
    return X[order], y[order], names[order]


def make_synthetic_dataset(seed: int = 42, normal_count: int = 6000, anomaly_count: int = 600) -> tuple[np.ndarray, np.ndarray]:
    X, y, _ = make_labeled_dataset(seed, normal_count, anomaly_count)
    return X, y


# --------------------------------------------------------------------------
# Règles explicites (reproduction vectorisée de celles du streaming)
# --------------------------------------------------------------------------

def rule_flags(X: np.ndarray) -> np.ndarray:
    """1 si au moins une règle métier se déclenche (montant, vélocité, zone, IP suspecte).

    La règle géographique est approchée par changement_zone : le critère « < 15 min »
    est évalué dans Spark à partir des horodatages, absents du vecteur de caractéristiques.
    """
    return (
        (X[:, IDX_AMOUNT] > settings.AMOUNT_THRESHOLD_MAD)
        | (X[:, IDX_COUNT] > settings.VELOCITY_THRESHOLD)
        | (X[:, IDX_ZONE] == 1)
        | (X[:, IDX_IP] == 1)
    ).astype(np.int64)


# --------------------------------------------------------------------------
# Sélection et évaluation
# --------------------------------------------------------------------------

def choose_threshold(y_true: np.ndarray, scores: np.ndarray, min_recall: float = MIN_RECALL) -> float:
    """Meilleur F1 sous contrainte de rappel minimal ; à défaut, meilleur F1 global."""
    precision, recall, thresholds = precision_recall_curve(y_true, scores)
    precision, recall = precision[:-1], recall[:-1]
    f1 = 2 * precision * recall / np.maximum(precision + recall, 1e-12)
    eligible = recall >= min_recall
    pool = np.where(eligible)[0] if eligible.any() else np.arange(len(f1))
    return float(thresholds[pool[np.argmax(f1[pool])]])


def _scores(y_true, y_pred) -> dict[str, float]:
    return {
        "precision": float(precision_score(y_true, y_pred, zero_division=0)),
        "recall": float(recall_score(y_true, y_pred, zero_division=0)),
        "f1": float(f1_score(y_true, y_pred, zero_division=0)),
        "anomaly_rate": float(np.mean(y_pred)),
    }


def _fit_and_select(seed: int):
    """Découpe les données, choisit hyperparamètres et seuil sur la validation, évalue sur le test."""
    X, y, names = make_labeled_dataset(seed=seed)
    X_tmp, X_test, y_tmp, y_test, _, n_test = train_test_split(X, y, names, test_size=0.20, random_state=seed, stratify=y)
    X_train, X_val, y_train, y_val = train_test_split(X_tmp, y_tmp, test_size=0.25, random_state=seed, stratify=y_tmp)
    X_normal = X_train[y_train == 0]

    best = None
    for n_estimators, max_samples, max_features in itertools.product(*PARAM_GRID.values()):
        candidate = IsolationForest(
            n_estimators=n_estimators, max_samples=max_samples, max_features=max_features,
            contamination="auto", random_state=seed, n_jobs=-1,
        ).fit(X_normal)
        pr_auc = average_precision_score(y_val, calculate_anomaly_scores(candidate, X_val))
        if best is None or pr_auc > best[0]:
            best = (pr_auc, candidate, {"n_estimators": n_estimators, "max_samples": max_samples, "max_features": max_features})
    val_pr_auc, model, params = best

    threshold = choose_threshold(y_val, calculate_anomaly_scores(model, X_val))
    test_scores = calculate_anomaly_scores(model, X_test)
    model_pred = (test_scores >= threshold).astype(np.int64)
    rules_pred = rule_flags(X_test)
    combined_pred = np.maximum(model_pred, rules_pred)

    tn, fp, fn, tp = confusion_matrix(y_test, model_pred, labels=[0, 1]).ravel()
    metrics = _scores(y_test, model_pred)
    metrics.update({
        "threshold": threshold,
        "true_negatives": int(tn), "false_positives": int(fp),
        "false_negatives": int(fn), "true_positives": int(tp),
        "roc_auc": float(roc_auc_score(y_test, test_scores)),
        "pr_auc": float(average_precision_score(y_test, test_scores)),
        "validation_pr_auc": float(val_pr_auc),
        "hyperparameters": params,
        "split": {"train_normal": int((y_train == 0).sum()), "validation": int(len(y_val)), "test": int(len(y_test))},
        "comparison": {
            "rules_only": _scores(y_test, rules_pred),
            "model_only": _scores(y_test, model_pred),
            "rules_plus_model": _scores(y_test, combined_pred),
        },
        "recall_by_scenario": {
            scenario: {
                "count": int((n_test == scenario).sum()),
                "model_only": float(model_pred[n_test == scenario].mean()),
                "rules_only": float(rules_pred[n_test == scenario].mean()),
                "rules_plus_model": float(combined_pred[n_test == scenario].mean()),
            }
            for scenario in ("amount", "velocity", "geo", "ip", "mixed")
        },
    })
    return model, threshold, metrics


def train_model(output: Path = settings.MODEL_PATH, seed: int = 42) -> dict:
    model, threshold, metrics = _fit_and_select(seed)

    # Stabilité : mêmes étapes avec d'autres graines (données, découpage et modèle).
    runs = [metrics] + [_fit_and_select(seed + offset)[2] for offset in range(1, STABILITY_RUNS)]
    metrics["stability"] = {
        key: {"mean": float(np.mean([r[key] for r in runs])), "std": float(np.std([r[key] for r in runs]))}
        for key in ("precision", "recall", "f1", "roc_auc", "pr_auc")
    } | {"runs": STABILITY_RUNS}

    LOG.info(
        "Test : TN=%d FP=%d FN=%d TP=%d | ROC-AUC=%.3f PR-AUC=%.3f",
        metrics["true_negatives"], metrics["false_positives"], metrics["false_negatives"],
        metrics["true_positives"], metrics["roc_auc"], metrics["pr_auc"],
    )
    for name, values in metrics["comparison"].items():
        LOG.info("%-17s précision=%.3f rappel=%.3f F1=%.3f", name, values["precision"], values["recall"], values["f1"])

    output.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({
        "model": model,
        "features": FEATURES,
        "metrics": metrics,
        "threshold": threshold,
        "seed": seed,
    }, output)
    output.with_suffix(".metrics.json").write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    LOG.info("Modèle sauvegardé dans %s; seuil=%.4f", output, threshold)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=settings.MODEL_PATH)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    train_model(args.output, args.seed)


if __name__ == "__main__":
    main()