#!/usr/bin/env python3
"""B5 – Mapper Hadoop Streaming : pluie moyenne par région et par mois.

Entrée (stdin) : lignes CSV `region,ts_event,precipitation_mm` (ou JSON).
Sortie (stdout) : `region|AAAA-MM\tprecipitation_mm`
"""
from __future__ import annotations

import json
import sys


def parse_line(line: str) -> tuple[str, str, float] | None:
    line = line.strip()
    if not line or line.startswith("region,"):
        return None
    if line.startswith("{"):
        obj = json.loads(line)
        region = obj.get("region")
        ts = obj.get("ts_event", "")
        pluie = obj.get("precipitation_mm")
    else:
        parts = line.split(",")
        if len(parts) < 3:
            return None
        region, ts, pluie = parts[0].strip(), parts[1].strip(), parts[2].strip()
    if not region or len(ts) < 7 or pluie in (None, "", "None", "null"):
        return None
    return region, ts[:7], float(pluie)


def main() -> None:
    for line in sys.stdin:
        parsed = parse_line(line)
        if parsed is not None:
            region, mois, pluie = parsed
            print(f"{region}|{mois}\t{pluie}")


if __name__ == "__main__":
    main()
