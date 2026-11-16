import joblib

from scripts.fraud_ml_pipeline import FEATURES, train_model


def test_model_training_saves_reusable_isolation_forest(tmp_path):
    output = tmp_path / "model.joblib"
    metrics = train_model(output, seed=7)
    saved = joblib.load(output)
    assert saved["features"] == FEATURES
    assert 0.0 <= metrics["precision"] <= 1.0
    assert 0.0 <= metrics["recall"] <= 1.0
    assert output.with_suffix(".metrics.json").exists()
