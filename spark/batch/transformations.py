"""Transformations réutilisables bronze -> silver -> gold.

Fonctions pures (DataFrame en entrée, DataFrame en sortie) pour pouvoir
les tester avec pytest sans cluster.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def deduplicate(df: DataFrame, keys: list[str]) -> DataFrame:
    """Supprime les doublons sur les colonnes clés."""
    return df.dropDuplicates(keys)


def split_valid_rejected(df: DataFrame, required: list[str]) -> tuple[DataFrame, DataFrame]:
    """Sépare les lignes valides des lignes rejetées (quarantaine).

    Une ligne est rejetée si une colonne obligatoire est nulle ;
    la colonne `motif_rejet` indique laquelle.
    """
    motif = F.lit(None).cast("string")
    for col in reversed(required):
        motif = F.when(F.col(col).isNull(), F.lit(f"{col} manquant")).otherwise(motif)
    tagged = df.withColumn("motif_rejet", motif)
    valid = tagged.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")
    rejected = tagged.filter(F.col("motif_rejet").isNotNull())
    return valid, rejected


def pseudonymize(df: DataFrame, column: str, salt: str) -> DataFrame:
    """Remplace un identifiant personnel par son hachage SHA-256 salé (loi 2008-12)."""
    return df.withColumn(column, F.sha2(F.concat(F.lit(salt), F.col(column).cast("string")), 256))
