import json

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F

from spark.streaming.transforms import (
    compute_historical_baselines,
    compute_windowed_indicators,
    enrich_with_historical_indicators,
    parse_kafka_events,
    validate_and_pseudonymize,
)


def test_parse_et_validation_separent_anomalies_et_pseudonymisent(spark):
    events = [
        {
            "event_id": "e1",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:01:00.000Z",
            "ts_emission": None,
            "region": "Dakar",
            "localite_code": "dakar",
            "parcelle_id": "PARC-0001",
            "agriculteur_id": "AGR-00001",
            "culture": "arachide",
            "temperature_c": 29.5,
            "humidite_air_pct": 65.0,
            "humidite_sol_m3m3": 0.22,
            "precipitation_mm": 0.0,
            "vent_kmh": 12.0,
        },
        {
            "event_id": "e2",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:02:00.000Z",
            "ts_emission": None,
            "region": "Fatick",
            "localite_code": "fatick",
            "parcelle_id": "PARC-0002",
            "agriculteur_id": "AGR-00002",
            "culture": "mil",
            "temperature_c": 31.0,
            "humidite_air_pct": 50.0,
            "humidite_sol_m3m3": -1.0,  # hors bornes -> quarantaine
            "precipitation_mm": 0.0,
            "vent_kmh": 10.0,
        },
        {
            "event_id": "e3",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:03:00.000Z",
            "ts_emission": None,
            "region": None,  # region manquante -> quarantaine
            "localite_code": "kaolack",
            "parcelle_id": "PARC-0003",
            "agriculteur_id": "AGR-00003",
            "culture": "riz",
            "temperature_c": 30.0,
            "humidite_air_pct": 55.0,
            "humidite_sol_m3m3": 0.25,
            "precipitation_mm": 1.2,
            "vent_kmh": 8.0,
        },
    ]
    raw_df = spark.createDataFrame([(json.dumps(e),) for e in events], ["value"])
    parsed = parse_kafka_events(raw_df)
    valid, rejected = validate_and_pseudonymize(parsed, salt="test-salt")

    valid_rows = valid.collect()
    assert len(valid_rows) == 1
    assert valid_rows[0].event_id == "e1"
    assert valid_rows[0].agriculteur_id != "AGR-00001"
    assert len(valid_rows[0].agriculteur_id) == 64

    motifs = sorted(r.motif_rejet for r in rejected.collect())
    assert motifs == ["humidite_sol_m3m3 hors bornes", "region manquant"]


def test_compute_windowed_indicators_calcule_les_metriques_par_region(spark):
    events = [
        {
            "event_id": "e1",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:01:00.000Z",
            "ts_emission": None,
            "region": "Ziguinchor",
            "localite_code": "ziguinchor",
            "parcelle_id": "PARC-0010",
            "agriculteur_id": "AGR-00010",
            "culture": "riz",
            "temperature_c": 32.0,
            "humidite_air_pct": 70.0,
            "humidite_sol_m3m3": 0.10,  # alerte secheresse (< 0.12)
            "precipitation_mm": 2.0,
            "vent_kmh": 9.0,
        },
        {
            "event_id": "e2",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:03:00.000Z",
            "ts_emission": None,
            "region": "Ziguinchor",
            "localite_code": "ziguinchor",
            "parcelle_id": "PARC-0011",
            "agriculteur_id": "AGR-00011",
            "culture": "riz",
            "temperature_c": 36.0,
            "humidite_air_pct": 60.0,
            "humidite_sol_m3m3": 0.20,
            "precipitation_mm": 1.5,
            "vent_kmh": 11.0,
        },
    ]
    raw_df = spark.createDataFrame([(json.dumps(e),) for e in events], ["value"])
    parsed = parse_kafka_events(raw_df)
    valid, _ = validate_and_pseudonymize(parsed, salt="test-salt")
    ind = compute_windowed_indicators(valid).collect()

    assert len(ind) == 1
    row = ind[0]
    assert row.region == "Ziguinchor"
    assert row.temp_moyenne_c == 34.0
    assert row.temp_max_c == 36.0
    assert row.humidite_sol_moyenne == 0.15
    assert row.precipitation_totale_mm == 3.5
    assert row.nb_evenements == 2
    assert row.nb_alertes_secheresse == 1


def test_indicateurs_croises_flux_x_historique(spark):
    hist_rows = [
        ("Ziguinchor", "2020-12-04 15:00:00", 30.0, 0.25),
        ("Ziguinchor", "2021-12-04 15:00:00", 30.0, 0.25),
    ]
    hist_df = (
        spark.createDataFrame(hist_rows, ["region", "ts_str", "temperature_c", "humidite_sol_m3m3"])
        .withColumn("ts_event", F.to_timestamp("ts_str"))
        .drop("ts_str")
    )
    baselines = compute_historical_baselines(hist_df)

    stream_events = [
        {
            "event_id": "e1",
            "type": "capteur",
            "source": "capteur_simule",
            "ts_event": "2026-12-04T15:05:00.000Z",
            "ts_emission": None,
            "region": "Ziguinchor",
            "localite_code": "ziguinchor",
            "parcelle_id": "PARC-0020",
            "agriculteur_id": "AGR-00020",
            "culture": "riz",
            "temperature_c": 34.0,
            "humidite_air_pct": 55.0,
            "humidite_sol_m3m3": 0.15,
            "precipitation_mm": 0.0,
            "vent_kmh": 10.0,
        }
    ]
    raw_df = spark.createDataFrame([(json.dumps(e),) for e in stream_events], ["value"])
    valid, _ = validate_and_pseudonymize(parse_kafka_events(raw_df), salt="test-salt")
    ind = compute_windowed_indicators(valid)
    enriched = enrich_with_historical_indicators(ind, baselines).collect()

    assert len(enriched) == 1
    row = enriched[0]
    assert row.temp_hist_moyenne_c == 30.0
    assert row.ecart_temp_historique_c == 4.0
    assert row.humidite_sol_hist_moyenne == 0.25
    assert row.ecart_humidite_sol_historique == -0.1
    assert row.statut_anomalie_climatique == "canicule_secheresse"
