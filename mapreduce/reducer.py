#!/usr/bin/env python3
"""B5 – Reducer Hadoop Streaming : pluie moyenne par région et par mois.

Entrée (stdin, triée par clé) : `region|AAAA-MM\tprecipitation_mm`
Sortie (stdout) : `region\tAAAA-MM\tpluie_moyenne_mm`
"""
from __future__ import annotations

import sys


def reduce_lines(lines) -> list[tuple[str, str, float]]:
    results: list[tuple[str, str, float]] = []
    current_key: str | None = None
    total = 0.0
    count = 0

    for raw in lines:
        raw = raw.strip()
        if not raw or "\t" not in raw:
            continue
        key, val_str = raw.split("\t", 1)
        val = float(val_str)
        if key == current_key:
            total += val
            count += 1
        else:
            if current_key is not None and count > 0:
                region, mois = current_key.split("|", 1)
                results.append((region, mois, round(total / count, 4)))
            current_key = key
            total = val
            count = 1

    if current_key is not None and count > 0:
        region, mois = current_key.split("|", 1)
        results.append((region, mois, round(total / count, 4)))
    return results


def main() -> None:
    for region, mois, moy in reduce_lines(sys.stdin):
        print(f"{region}\t{mois}\t{moy:.4f}")


if __name__ == "__main__":
    main()
