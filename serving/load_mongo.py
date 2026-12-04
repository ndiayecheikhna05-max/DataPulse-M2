"""C4 – Chargement des indicateurs Gold (Iceberg) vers MongoDB (serving).

Lit les tables Iceberg (`gold.indicateurs_temps_reel` et, si disponible, `gold.fait_mesure_meteo`)
et effectue un upsert idempotent dans MongoDB (`indicateurs_temps_reel`, `resume_regions`,
`indicateurs_batch`).

Usage depuis Spark / Airflow :
  spark-submit /opt/datapulse/serving/load_mongo.py
"""
from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any


def build_realtime_doc(row: dict[str, Any], loaded_at: datetime | None = None) -> dict[str, Any]:
    """Construit un document MongoDB pour `indicateurs_temps_reel` avec _id déterministe."""
    ts = row["window_start"]
    ts_iso = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
    region = row["region"]
    now = loaded_at or datetime.now(timezone.utc)
    return {
        "_id": f"{region}_{ts_iso}",
        "region": region,
        "window_start": row["window_start"],
        "window_end": row["window_end"],
        "temp_moyenne_c": row.get("temp_moyenne_c"),
        "temp_max_c": row.get("temp_max_c"),
        "humidite_sol_moyenne": row.get("humidite_sol_moyenne"),
        "precipitation_totale_mm": row.get("precipitation_totale_mm"),
        "nb_evenements": row.get("nb_evenements"),
        "nb_alertes_secheresse": row.get("nb_alertes_secheresse"),
        "temp_hist_moyenne_c": row.get("temp_hist_moyenne_c"),
        "humidite_sol_hist_moyenne": row.get("humidite_sol_hist_moyenne"),
        "ecart_temp_historique_c": row.get("ecart_temp_historique_c"),
        "ecart_humidite_sol_historique": row.get("ecart_humidite_sol_historique"),
        "statut_anomalie_climatique": row.get("statut_anomalie_climatique"),
        "computed_at": row.get("computed_at") or now,
        "loaded_at": now,
    }


def build_region_summary_docs(realtime_docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Retourne le document le plus récent par région pour la collection `resume_regions`."""
    latest_by_region: dict[str, dict[str, Any]] = {}
    for doc in realtime_docs:
        region = doc["region"]
        prev = latest_by_region.get(region)
        if prev is None or str(doc["window_start"]) > str(prev["window_start"]):
            latest_by_region[region] = {**doc, "_id": region}
    return list(latest_by_region.values())


def build_batch_doc(row: dict[str, Any], granularity: str = "mensuel", loaded_at: datetime | None = None) -> dict[str, Any]:
    """Construit un document MongoDB pour `indicateurs_batch`."""
    region = row["region"]
    date_ref = str(row["date_ref"])
    now = loaded_at or datetime.now(timezone.utc)
    return {
        "_id": f"{region}_{granularity}_{date_ref}",
        "region": region,
        "granularity": granularity,
        "date_ref": date_ref,
        "temp_moyenne_c": row.get("temp_moyenne_c"),
        "temp_min_c": row.get("temp_min_c"),
        "temp_max_c": row.get("temp_max_c"),
        "precipitation_totale_mm": row.get("precipitation_totale_mm"),
        "humidite_sol_moyenne": row.get("humidite_sol_moyenne"),
        "loaded_at": now,
    }


def get_mongo_client():
    from pymongo import MongoClient

    host = os.getenv("MONGO_HOST", "mongodb")
    port = int(os.getenv("MONGO_PORT", "27017"))
    user = os.getenv("MONGO_ROOT_USER", "admin")
    password = os.environ["MONGO_ROOT_PASSWORD"]
    return MongoClient(host=host, port=port, username=user, password=password, authSource="admin")


def upsert_documents(collection, docs: list[dict[str, Any]]) -> int:
    """Upsert idempotent par `_id` dans une collection MongoDB."""
    if not docs:
        return 0
    from pymongo import ReplaceOne

    ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs]
    result = collection.bulk_write(ops, ordered=False)
    return result.upserted_count + result.modified_count


def ensure_indexes(db) -> None:
    db["indicateurs_temps_reel"].create_index([("region", 1), ("window_start", -1)])
    db["indicateurs_temps_reel"].create_index([("computed_at", -1)])
    db["indicateurs_batch"].create_index([("region", 1), ("date_ref", -1)])


def main() -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("datapulse-load-mongo-c4").getOrCreate()
    client = get_mongo_client()
    db = client[os.getenv("MONGO_DB", "datapulse")]
    ensure_indexes(db)

    if spark.catalog.tableExists("lakehouse.gold.indicateurs_temps_reel"):
        rt_rows = [
            r.asDict(recursive=True)
            for r in spark.sql(
                """
                SELECT * FROM lakehouse.gold.indicateurs_temps_reel
                WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS
                """
            ).collect()
        ]
        rt_docs = [build_realtime_doc(r) for r in rt_rows]
        upsert_documents(db["indicateurs_temps_reel"], rt_docs)
        upsert_documents(db["resume_regions"], build_region_summary_docs(rt_docs))

    if spark.catalog.tableExists("lakehouse.gold.fait_mesure_meteo"):
        batch_rows = [
            r.asDict(recursive=True)
            for r in spark.sql(
                """
                SELECT region,
                       date_format(ts_heure, 'yyyy-MM') AS date_ref,
                       round(avg(temperature_c), 2) AS temp_moyenne_c,
                       round(min(temperature_c), 2) AS temp_min_c,
                       round(max(temperature_c), 2) AS temp_max_c,
                       round(sum(precipitation_mm), 2) AS precipitation_totale_mm,
                       round(avg(humidite_sol_m3m3), 3) AS humidite_sol_moyenne
                FROM lakehouse.gold.fait_mesure_meteo
                GROUP BY region, date_format(ts_heure, 'yyyy-MM')
                """
            ).collect()
        ]
        batch_docs = [build_batch_doc(r, granularity="mensuel") for r in batch_rows]
        upsert_documents(db["indicateurs_batch"], batch_docs)

    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
