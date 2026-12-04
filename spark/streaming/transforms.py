"""C2 – Transformations pures pour Spark Structured Streaming.

Fonctions sans dépendance Kafka/HDFS afin de pouvoir les tester avec pytest.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from spark.batch.transformations import pseudonymize

KAFKA_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("type", StringType(), True),
    StructField("source", StringType(), True),
    StructField("ts_event", StringType(), True),
    StructField("ts_emission", StringType(), True),
    StructField("region", StringType(), True),
    StructField("localite_code", StringType(), True),
    StructField("parcelle_id", StringType(), True),
    StructField("agriculteur_id", StringType(), True),
    StructField("culture", StringType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("humidite_air_pct", DoubleType(), True),
    StructField("humidite_sol_m3m3", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("vent_kmh", DoubleType(), True),
])


def parse_kafka_events(raw_df: DataFrame) -> DataFrame:
    """Parse la colonne binaire `value` de Kafka en colonnes typées."""
    parsed = (
        raw_df.select(F.from_json(F.col("value").cast("string"), KAFKA_EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("ts_event", F.to_timestamp("ts_event"))
    )
    return parsed


def validate_and_pseudonymize(df: DataFrame, salt: str) -> tuple[DataFrame, DataFrame]:
    """Sépare les événements valides des anomalies (quarantaine) et pseudonymise `agriculteur_id`."""
    motif = (
        F.when(F.col("event_id").isNull(), F.lit("event_id manquant"))
        .when(F.col("ts_event").isNull(), F.lit("ts_event manquant"))
        .when(F.col("region").isNull(), F.lit("region manquant"))
        .when(F.col("localite_code").isNull(), F.lit("localite_code manquant"))
        .when(F.col("temperature_c").isNull(), F.lit("temperature_c manquant"))
        .when((F.col("temperature_c") < -10.0) | (F.col("temperature_c") > 60.0), F.lit("temperature_c hors bornes"))
        .when(
            F.col("humidite_sol_m3m3").isNotNull()
            & ((F.col("humidite_sol_m3m3") < 0.0) | (F.col("humidite_sol_m3m3") > 1.0)),
            F.lit("humidite_sol_m3m3 hors bornes"),
        )
        .when(
            F.col("humidite_air_pct").isNotNull()
            & ((F.col("humidite_air_pct") < 0.0) | (F.col("humidite_air_pct") > 100.0)),
            F.lit("humidite_air_pct hors bornes"),
        )
        .when(
            F.col("precipitation_mm").isNotNull() & (F.col("precipitation_mm") < 0.0),
            F.lit("precipitation_mm negatif"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    tagged = df.withColumn("motif_rejet", motif)
    valid = tagged.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    valid = pseudonymize(valid, "agriculteur_id", salt)
    rejected = tagged.filter(F.col("motif_rejet").isNotNull())
    return valid, rejected


def compute_windowed_indicators(
    valid_df: DataFrame,
    watermark: str = "5 minutes",
    window_duration: str = "5 minutes",
) -> DataFrame:
    """Calcule >= 3 indicateurs temps réel par fenêtre glissante/fixe et région avec watermark."""
    return (
        valid_df.withWatermark("ts_event", watermark)
        .groupBy(F.window("ts_event", window_duration).alias("fenetre"), F.col("region"))
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("temp_moyenne_c"),
            F.round(F.max("temperature_c"), 2).alias("temp_max_c"),
            F.round(F.avg("humidite_sol_m3m3"), 3).alias("humidite_sol_moyenne"),
            F.round(F.sum(F.coalesce("precipitation_mm", F.lit(0.0))), 2).alias("precipitation_totale_mm"),
            F.count("*").alias("nb_evenements"),
            F.sum(F.when(F.col("humidite_sol_m3m3") < 0.12, 1).otherwise(0)).alias("nb_alertes_secheresse"),
        )
        .select(
            F.col("fenetre.start").alias("window_start"),
            F.col("fenetre.end").alias("window_end"),
            "region",
            "temp_moyenne_c",
            "temp_max_c",
            "humidite_sol_moyenne",
            "precipitation_totale_mm",
            "nb_evenements",
            "nb_alertes_secheresse",
            F.current_timestamp().alias("computed_at"),
        )
    )


def compute_historical_baselines(hist_df: DataFrame) -> DataFrame:
    """C3 – Calcule les normales climatiques historiques par (region, mois, heure) depuis 1990."""
    return (
        hist_df.withColumn("mois", F.month("ts_event"))
        .withColumn("heure", F.hour("ts_event"))
        .groupBy("region", "mois", "heure")
        .agg(
            F.round(F.avg("temperature_c"), 2).alias("temp_hist_moyenne_c"),
            F.round(F.avg("humidite_sol_m3m3"), 3).alias("humidite_sol_hist_moyenne"),
        )
    )


def enrich_with_historical_indicators(
    stream_indicators_df: DataFrame,
    baselines_df: DataFrame,
) -> DataFrame:
    """C3 – Croise les indicateurs temps réel avec les normales historiques (flux x historique).

    Produit 2 indicateurs croisés :
      1. `ecart_temp_historique_c` : écart de température temps réel vs moyenne historique même mois/heure.
      2. `ecart_humidite_sol_historique` : anomalie d'humidité du sol vs moyenne historique même mois/heure,
         accompagnée d'un `statut_anomalie_climatique`.
    """
    avec_cles = stream_indicators_df.withColumn("mois", F.month("window_start")).withColumn(
        "heure", F.hour("window_start")
    )
    joint = avec_cles.join(
        F.broadcast(baselines_df),
        on=["region", "mois", "heure"],
        how="left",
    )
    ecart_temp = F.round(F.col("temp_moyenne_c") - F.col("temp_hist_moyenne_c"), 2)
    ecart_sol = F.round(F.col("humidite_sol_moyenne") - F.col("humidite_sol_hist_moyenne"), 3)

    statut = (
        F.when(ecart_temp.isNull() & ecart_sol.isNull(), F.lit("reference_indisponible"))
        .when((ecart_temp >= 2.0) & (ecart_sol <= -0.05), F.lit("canicule_secheresse"))
        .when(ecart_temp >= 2.0, F.lit("exces_thermique"))
        .when(ecart_sol <= -0.05, F.lit("deficit_hydrique"))
        .otherwise(F.lit("normal"))
    )

    return (
        joint.withColumn("ecart_temp_historique_c", ecart_temp)
        .withColumn("ecart_humidite_sol_historique", ecart_sol)
        .withColumn("statut_anomalie_climatique", statut)
        .drop("mois", "heure")
    )
