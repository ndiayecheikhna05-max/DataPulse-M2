"""Tests unitaires pour le DAG Airflow quotidien (B6)."""
from __future__ import annotations

from airflow.dags.datapulse_daily_dag import DEFAULT_ARGS, alert_on_failure


def test_dag_airflow_config_retries_et_alerte(caplog):
    assert DEFAULT_ARGS["retries"] >= 1
    assert DEFAULT_ARGS["email_on_failure"] is True
    assert callable(DEFAULT_ARGS["on_failure_callback"])
    with caplog.at_level("ERROR"):
        alert_on_failure({"ds": "2026-08-15"})
    assert "ALERTE DataPulse" in caplog.text
