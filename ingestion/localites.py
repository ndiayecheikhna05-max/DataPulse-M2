"""Référentiel des localités : les 46 chefs-lieux de département du Sénégal.

Source : découpage administratif du Sénégal (14 régions, 46 départements).
Coordonnées approximatives du centre de chaque ville (WGS 84), suffisantes
pour Open-Meteo qui ramène chaque point à la maille ERA5 / ERA5-Land la plus proche.
"""
import csv
from dataclasses import dataclass
from pathlib import Path

FICHIER = Path(__file__).with_name("localites.csv")


@dataclass(frozen=True)
class Localite:
    code: str
    nom: str
    region: str
    latitude: float
    longitude: float
    chef_lieu_region: bool


def charger_localites(fichier: Path = FICHIER) -> list[Localite]:
    with open(fichier, encoding="utf-8", newline="") as f:
        return [
            Localite(
                code=ligne["code"],
                nom=ligne["localite"],
                region=ligne["region"],
                latitude=float(ligne["latitude"]),
                longitude=float(ligne["longitude"]),
                chef_lieu_region=ligne["chef_lieu_region"] == "1",
            )
            for ligne in csv.DictReader(f)
        ]


def chefs_lieux_de_region(localites: list[Localite]) -> list[Localite]:
    return [loc for loc in localites if loc.chef_lieu_region]
