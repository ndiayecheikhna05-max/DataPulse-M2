import pytest

pytest.importorskip("pyspark")  # sauté seulement sur une machine sans pyspark (la CI l'installe)

from spark.batch.transformations import deduplicate, pseudonymize, split_valid_rejected


def test_deduplicate_supprime_les_doublons(spark):
    df = spark.createDataFrame([(1, "a"), (1, "a"), (2, "b")], ["id", "val"])
    assert deduplicate(df, ["id"]).count() == 2


def test_quarantaine_isole_les_lignes_incompletes(spark):
    df = spark.createDataFrame([(1, "a"), (2, None), (None, "c")], "id int, val string")
    valid, rejected = split_valid_rejected(df, ["id", "val"])
    assert valid.count() == 1
    motifs = sorted(r.motif_rejet for r in rejected.collect())
    assert motifs == ["id manquant", "val manquant"]


def test_pseudonymisation_masque_et_reste_stable(spark):
    df = spark.createDataFrame([("alice",), ("alice",), ("bob",)], ["user"])
    out = [r.user for r in pseudonymize(df, "user", "sel").collect()]
    assert "alice" not in out
    assert out[0] == out[1] and out[0] != out[2]
    assert len(out[0]) == 64
