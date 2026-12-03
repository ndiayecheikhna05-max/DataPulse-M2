"""B5 – Version Spark du calcul comparatif : pluie moyenne par région et par mois."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def compute_spark_pluie_moyenne(df: DataFrame) -> DataFrame:
    """Calcule la pluie moyenne par région et par mois (AAAA-MM)."""
    return (
        df.filter(
            F.col("region").isNotNull()
            & F.col("ts_event").isNotNull()
            & F.col("precipitation_mm").isNotNull()
        )
        .withColumn("mois", F.date_format(F.col("ts_event").cast("timestamp"), "yyyy-MM"))
        .groupBy("region", "mois")
        .agg(F.round(F.avg(F.col("precipitation_mm").cast("double")), 4).alias("pluie_moyenne_mm"))
        .orderBy("region", "mois")
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("datapulse-b5-spark-pluie").getOrCreate()
    try:
        df_silver = spark.table("lakehouse.silver.mesures_meteo")
        compute_spark_pluie_moyenne(df_silver).show(50, truncate=False)
    finally:
        spark.stop()
