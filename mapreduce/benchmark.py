"""B5 – Benchmark comparatif MapReduce (Hadoop Streaming) vs PySpark."""
from __future__ import annotations

import io
import os
import random
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession

from mapreduce.mapper import parse_line
from mapreduce.reducer import reduce_lines
from mapreduce.spark_pluie_moyenne import compute_spark_pluie_moyenne


def count_loc(path: Path) -> int:
    return sum(
        1
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    )


def run_benchmark(n_rows: int = 20000) -> dict:
    rng = random.Random(42)
    regions = ["Dakar", "Ziguinchor", "Saint-Louis", "Tambacounda", "Kolda", "Matam"]
    lines = ["region,ts_event,precipitation_mm"]
    for i in range(n_rows):
        reg = regions[i % len(regions)]
        mois = f"2025-{(i % 12) + 1:02d}"
        pluie = round(rng.uniform(0.0, 15.0), 2)
        lines.append(f"{reg},{mois}-01T12:00:00Z,{pluie}")
    csv_text = "\n".join(lines)

    # 1. Exécution MapReduce (Map -> Sort -> Reduce)
    t0 = time.perf_counter()
    mapped = []
    for line in csv_text.splitlines():
        parsed = parse_line(line)
        if parsed:
            mapped.append(f"{parsed[0]}|{parsed[1]}\t{parsed[2]}")
    mapped.sort()
    mr_results = {(r, m): v for r, m, v in reduce_lines(mapped)}
    mr_time = time.perf_counter() - t0

    # 2. Exécution Spark
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("b5-benchmark")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as tmp:
            tmp.write(csv_text)
            tmp_path = tmp.name

        t1 = time.perf_counter()
        df = spark.read.option("header", "true").csv(tmp_path)
        sp_rows = compute_spark_pluie_moyenne(df).collect()
        sp_results = {(r["region"], r["mois"]): r["pluie_moyenne_mm"] for r in sp_rows}
        sp_time = time.perf_counter() - t1
    finally:
        spark.stop()
        if "tmp_path" in locals() and os.path.exists(tmp_path):
            os.remove(tmp_path)

    assert mr_results.keys() == sp_results.keys()
    for k in mr_results:
        assert abs(mr_results[k] - sp_results[k]) < 1e-3

    base = Path(__file__).parent
    loc_mr = count_loc(base / "mapper.py") + count_loc(base / "reducer.py")
    loc_sp = count_loc(base / "spark_pluie_moyenne.py")

    return {
        "n_rows": n_rows,
        "groups": len(mr_results),
        "mr_time_s": round(mr_time, 4),
        "spark_time_s": round(sp_time, 4),
        "mr_loc": loc_mr,
        "spark_loc": loc_sp,
        "identical": True,
    }


if __name__ == "__main__":
    print(run_benchmark())
