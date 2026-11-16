"""Tests du dashboard : lecteur Delta, données, filtres et application Streamlit (headless).

    python -m pytest dashboard/tests -q

Ignorés proprement si streamlit (ou deltalake, utilisé seulement pour fabriquer de vraies
tables Delta de test) n'est pas installé.
"""

import sys
import tempfile
from pathlib import Path

import pandas as pd
import pytest

pytest.importorskip("streamlit")
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fraud_dashboard import config, data, demo  # noqa: E402
from fraud_dashboard.delta_reader import DeltaTableReader  # noqa: E402

APP = Path(__file__).resolve().parents[1] / "app.py"
ALL_TAGS = config.RULE_TAGS + ["AUCUNE"]


@pytest.fixture(scope="module")
def tables():
    return data.prepare_tables(demo.make_demo(seed=5, n_events=600, span_minutes=60))


def write_delta_tables(root: Path, raw: dict[str, pd.DataFrame], chunks: int = 3) -> None:
    pa = pytest.importorskip("pyarrow")
    deltalake = pytest.importorskip("deltalake")
    for name, frame in raw.items():
        frame = frame.copy()
        if "triggered_rules" in frame:
            frame["triggered_rules"] = frame["triggered_rules"].map(list)
        for index in range(chunks):  # un commit par « micro-batch »
            part = frame.iloc[index::chunks]
            if not part.empty:
                deltalake.write_deltalake(str(root / name), pa.Table.from_pandas(part, preserve_index=False),
                                          partition_by=config.TABLE_PARTITIONS[name], mode="append")


# ------------------------------------------------------------------ lecteur Delta
def _small_batch(i: int, level: str, n: int = 3):
    import pyarrow as pa
    return pa.table({
        "transaction_id": [f"T{i}-{k}" for k in range(n)], "montant": [100.0 * (k + 1) for k in range(n)],
        "triggered_rules": pa.array([["HIGH_AMOUNT", "VELOCITY"] if k == 0 else [] for k in range(n)], type=pa.list_(pa.string())),
        "risk_level": [level] * n, "dt": ["2026-11-14"] * n})


def test_reader_matches_reference_implementation(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = str(tmp_path / "clean_transactions")
    for i, level in enumerate(["LOW", "HIGH", "LOW", "CRITICAL"]):
        deltalake.write_deltalake(path, _small_batch(i, level), partition_by=["risk_level", "dt"], mode="append")
    mine = DeltaTableReader(path).read().sort_values("transaction_id").reset_index(drop=True)
    ref = deltalake.DeltaTable(path).to_pandas().sort_values("transaction_id").reset_index(drop=True)
    assert list(mine["transaction_id"]) == list(ref["transaction_id"]) and len(mine) == 12
    assert set(mine["risk_level"]) == {"LOW", "HIGH", "CRITICAL"}  # colonnes de partition restituées
    assert list(mine["triggered_rules"].iloc[0]) == ["HIGH_AMOUNT", "VELOCITY"]


def test_reader_is_incremental_and_handles_overwrite(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = str(tmp_path / "t")
    deltalake.write_deltalake(path, _small_batch(0, "LOW"), partition_by=["risk_level", "dt"])
    reader = DeltaTableReader(path)
    assert len(reader.read()) == 3
    deltalake.write_deltalake(path, _small_batch(1, "HIGH", 2), partition_by=["risk_level", "dt"], mode="append")
    assert len(reader.read()) == 5 and reader.version == 1  # seul le nouveau commit est relu
    deltalake.write_deltalake(path, _small_batch(2, "LOW", 4), partition_by=["risk_level", "dt"], mode="overwrite")
    assert len(reader.read()) == 4  # actions `remove` respectées
    assert reader.inventory()["rows"] == 4 and not reader.partition_summary().empty


def test_reader_restarts_from_checkpoint_when_old_commits_are_gone(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    path = tmp_path / "t"
    for i in range(3):
        deltalake.write_deltalake(str(path), _small_batch(i, "LOW"), partition_by=["risk_level", "dt"], mode="append")
    deltalake.DeltaTable(str(path)).create_checkpoint()
    deltalake.write_deltalake(str(path), _small_batch(3, "HIGH", 2), partition_by=["risk_level", "dt"], mode="append")
    for old in sorted((path / "_delta_log").glob("0000000000000000000[0-2].json")):
        old.unlink()
    assert len(DeltaTableReader(path).read()) == 11


def test_reader_on_missing_table_returns_empty_frame(tmp_path):
    reader = DeltaTableReader(tmp_path / "absente", ["a", "b"])
    assert not reader.exists and reader.read().empty and list(reader.read().columns) == ["a", "b"]


# ------------------------------------------------------------------ données et filtres
def test_demo_is_consistent_with_project_rules(tables):
    clean, alerts = tables["clean_transactions"], tables["fraud_alerts"]
    assert int(clean["is_alert"].sum()) == len(alerts) and set(alerts["alert_id"]) == {"ALT-" + t for t in clean[clean["is_alert"]]["transaction_id"]}
    assert (clean.loc[clean["risk_level"] == "CRITICAL", "risk_score"] >= config.CRITICAL_RISK).all()
    assert (clean.loc[clean["risk_level"] == "LOW", "risk_score"] < 0.5).all()
    assert (alerts["latency_s"] > 0).all()
    amount_rows = clean[clean["triggered_rules"].map(lambda r: "HIGH_AMOUNT" in r)]
    assert (amount_rows["montant"] > config.AMOUNT_THRESHOLD).all()


def test_filters_window_levels_rules_and_user(tables):
    ds = data.Dataset(tables, "demo")
    everything = data.apply_filters(ds, None, config.LEVEL_ORDER, ALL_TAGS, "")
    assert len(everything.clean) == len(tables["clean_transactions"])
    short = data.apply_filters(ds, 10, config.LEVEL_ORDER, ALL_TAGS, "")
    assert 0 < len(short.clean) < len(everything.clean)
    critical = data.apply_filters(ds, None, ["CRITICAL"], ALL_TAGS, "")
    assert set(critical.clean["risk_level"]) == {"CRITICAL"} and set(critical.alerts["risk_level"]) == {"CRITICAL"}
    velocity = data.apply_filters(ds, None, config.LEVEL_ORDER, ["VELOCITY"], "")
    assert len(velocity.clean) and velocity.clean["rule_tags"].map(lambda t: "VELOCITY" in t).all()
    ml_only = data.apply_filters(ds, None, config.LEVEL_ORDER, ["ML_ONLY"], "")
    assert ml_only.clean["ml_only"].all()
    none = data.apply_filters(ds, None, config.LEVEL_ORDER, ["AUCUNE"], "")
    assert none.clean["rule_tags"].map(len).eq(0).all()
    user = data.apply_filters(ds, None, config.LEVEL_ORDER, ALL_TAGS, "usr-001")
    assert set(user.clean["user_id"]) == {"USR-001"}


def test_kpis_and_latency(tables):
    view = data.apply_filters(data.Dataset(tables, "demo"), None, config.LEVEL_ORDER, ALL_TAGS, "")
    k = data.kpis(view)
    assert k["transactions"] == len(view.clean) and k["alerts"] == len(view.alerts)
    assert k["latency"]["min"] <= k["latency"]["median"] <= k["latency"]["p95"] <= k["latency"]["max"]
    assert data.latency_stats(view.alerts.iloc[0:0])["count"] == 0


def test_pipeline_status(tables):
    ds = data.Dataset(tables, "delta")
    latest = tables["clean_transactions"]["event_timestamp"].max()
    assert data.pipeline_status(ds, latest + pd.Timedelta(seconds=30))[0] == "live"
    assert data.pipeline_status(ds, latest + pd.Timedelta(minutes=10))[0] == "idle"
    assert data.pipeline_status(data.Dataset(data.prepare_tables({}), "delta"))[0] == "empty"
    assert data.pipeline_status(data.Dataset(tables, "demo"))[0] == "demo"


# ------------------------------------------------------------------ application Streamlit
def _app():
    from streamlit.testing.v1 import AppTest
    return AppTest.from_file(str(APP), default_timeout=120)


def test_app_demo_mode_renders_all_tabs():
    at = _app()
    at.session_state["source_manual"], at.session_state["source"] = True, "Démonstration"
    at.run()
    assert not at.exception and len(at.tabs) == 6
    assert any("fd-demo" in m.value for m in at.markdown)


def test_app_reads_real_delta_tables_and_applies_filters():
    pytest.importorskip("deltalake")
    raw = demo.make_demo(seed=3, n_events=400, span_minutes=60)
    with tempfile.TemporaryDirectory() as tmp:
        write_delta_tables(Path(tmp), raw)
        at = _app().run()
        at.session_state["source_manual"] = False
        at.sidebar.text_input[0].set_value(tmp).run()
        assert not at.exception and at.sidebar.radio[0].value == "Delta Lake (données réelles)"

        def card(label):
            html = next(m.value for m in at.markdown if m.value.startswith('<div class="fd-card') and f'">{label}</div>' in m.value)
            return html.split('class="v">')[1].split("<")[0]
        clean = raw["clean_transactions"]
        assert card("Transactions") == str(len(clean))
        assert card("Alertes") == str(int((clean["decision"] == "BLOCK_SIMULATION").sum()))
        at.sidebar.selectbox(key="window").select("Tout l'historique").run()
        at.sidebar.expander[0].multiselect(key="levels").set_value(["CRITICAL"]).run()
        assert not at.exception and card("Transactions") == str(int((clean["risk_level"] == "CRITICAL").sum()))


def test_app_survives_empty_delta_directory(tmp_path):
    at = _app().run()
    at.sidebar.text_input[0].set_value(str(tmp_path)).run()
    assert not at.exception


# ------------------------------------------------------------------ alertes réelles : fraud_alerts incomplète
def test_reader_exposes_write_time_and_batch_numbers(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    props = deltalake.CommitProperties(app_transactions=[deltalake.Transaction("fraud_stream:x:t", 7)])
    deltalake.write_deltalake(str(tmp_path / "t"), _small_batch(0, "LOW"), partition_by=["risk_level", "dt"], commit_properties=props)
    reader = DeltaTableReader(tmp_path / "t")
    frame = reader.read()
    assert frame["_written_at"].notna().all() and reader.inventory()["last_batch"] == 7


def test_reader_reports_unreadable_files_instead_of_hiding_them(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    deltalake.write_deltalake(str(tmp_path / "t"), _small_batch(0, "LOW"), partition_by=["risk_level", "dt"])
    for parquet in (tmp_path / "t").rglob("*.parquet"):
        parquet.write_bytes(b"corrompu")
    reader = DeltaTableReader(tmp_path / "t")
    assert reader.read().empty and len(reader.errors) == 1 and reader.inventory()["errors"]


def test_missing_alerts_are_rebuilt_from_clean_transactions():
    raw = demo.make_demo(seed=8, n_events=500, span_minutes=60)
    raw["fraud_alerts"] = raw["fraud_alerts"].head(3)  # table fraud_alerts quasi vide
    ds = data.Dataset(data.prepare_tables(raw), "delta", {"clean_transactions": {"last_batch": 85}, "fraud_alerts": {"last_batch": 40}})
    blocked = int(ds.clean["is_alert"].sum())
    assert len(ds.alerts) == blocked and ds.diagnostics["out_of_sync"]
    assert ds.diagnostics["reconstituted"] == blocked - 3 and (ds.diagnostics["clean_last_batch"], ds.diagnostics["alerts_last_batch"]) == (85, 40)
    assert set(ds.alerts["latency_source"]) == {"Alerte Kafka (exact)", "Écriture Delta (estimée)"}
    assert ds.alerts["latency_s"].notna().all() and ds.alerts["alert_id"].is_unique


def test_in_sync_tables_need_no_reconstruction(tables):
    ds = data.Dataset(tables, "demo")
    assert not ds.diagnostics["out_of_sync"] and set(ds.alerts["latency_source"]) == {"Alerte Kafka (exact)"}
    assert ds.clean["latency_write_s"].notna().all() and (ds.clean["latency_write_s"] > 0).all()


def test_app_shows_real_alerts_and_latency_when_fraud_alerts_is_incomplete():
    pytest.importorskip("deltalake")
    raw = demo.make_demo(seed=4, n_events=400, span_minutes=60)
    expected = int((raw["clean_transactions"]["decision"] == "BLOCK_SIMULATION").sum())
    raw["fraud_alerts"] = raw["fraud_alerts"].head(2)
    with tempfile.TemporaryDirectory() as tmp:
        write_delta_tables(Path(tmp), {k: v.drop(columns=["_written_at"], errors="ignore") for k, v in raw.items()})
        at = _app().run()
        at.session_state["source_manual"] = False
        at.sidebar.text_input[0].set_value(tmp).run()
        at.sidebar.selectbox(key="window").select("Tout l'historique").run()
        assert not at.exception
        html = " ".join(m.value for m in at.markdown)
        assert "reconstituées" in html and f"<b>{expected}</b>" in html
        measured = next(m.value for m in at.markdown if m.value.startswith('<div class="fd-card') and ">Alertes mesurées<" in m.value)
        assert f'class="v">{expected}<' in measured
