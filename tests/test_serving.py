from datetime import datetime, timezone

from serving.load_mongo import (
    build_batch_doc,
    build_realtime_doc,
    build_region_summary_docs,
)


def test_build_realtime_doc_et_idempotence():
    ts = datetime(2026, 12, 4, 15, 5, tzinfo=timezone.utc)
    row = {
        "region": "Ziguinchor",
        "window_start": ts,
        "window_end": datetime(2026, 12, 4, 15, 10, tzinfo=timezone.utc),
        "temp_moyenne_c": 34.0,
        "ecart_temp_historique_c": 4.0,
    }
    doc1 = build_realtime_doc(row, loaded_at=ts)
    doc2 = build_realtime_doc(row, loaded_at=ts)
    assert doc1["_id"] == "Ziguinchor_2026-12-04T15:05:00+00:00"
    assert doc1 == doc2
    assert doc1["ecart_temp_historique_c"] == 4.0


def test_build_region_summary_docs_garde_le_plus_recent():
    d1 = build_realtime_doc({
        "region": "Dakar",
        "window_start": datetime(2026, 12, 4, 14, 0, tzinfo=timezone.utc),
        "window_end": datetime(2026, 12, 4, 14, 5, tzinfo=timezone.utc),
        "temp_moyenne_c": 26.0,
    })
    d2 = build_realtime_doc({
        "region": "Dakar",
        "window_start": datetime(2026, 12, 4, 15, 0, tzinfo=timezone.utc),
        "window_end": datetime(2026, 12, 4, 15, 5, tzinfo=timezone.utc),
        "temp_moyenne_c": 28.0,
    })
    summaries = build_region_summary_docs([d1, d2])
    assert len(summaries) == 1
    assert summaries[0]["_id"] == "Dakar"
    assert summaries[0]["temp_moyenne_c"] == 28.0


def test_build_batch_doc_id_deterministe():
    doc = build_batch_doc({
        "region": "Saint-Louis",
        "date_ref": "2026-11",
        "temp_moyenne_c": 29.5,
        "precipitation_totale_mm": 0.0,
    })
    assert doc["_id"] == "Saint-Louis_mensuel_2026-11"
    assert doc["granularity"] == "mensuel"
