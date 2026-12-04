"""A4 – Téléchargement automatisé de l'historique météo horaire (Open-Meteo, réanalyse ERA5).

Un fichier = une localité × une année, stocké tel que reçu (zone bronze = données brutes) :
    <sortie>/openmeteo_archive/annee=AAAA/<code_localite>.json

Idempotent et reprenable :
  - une année passée déjà téléchargée et complète n'est pas retéléchargée ;
  - l'année en cours est toujours retéléchargée (elle grossit chaque jour) et écrase l'ancien fichier ;
  - écriture atomique (fichier temporaire puis renommage) : jamais de fichier à moitié écrit.

Quota de l'API gratuite (usage non commercial) : environ 10 000 appels/jour, une requête
d'un an comptant pour plusieurs appels. L'historique complet (46 localités × 36 ans) demande
donc plusieurs jours : le script s'arrête proprement quand le quota du jour est atteint
et reprend là où il s'était arrêté au lancement suivant (le DAG Airflow le relance chaque jour).

Licence des données : CC BY 4.0 – « Weather data by Open-Meteo.com », contient des
informations modifiées du Copernicus Climate Change Service (ERA5).

Usage :
    python -m ingestion.openmeteo_archive --sortie data/bronze
    python -m ingestion.openmeteo_archive --debut 2020 --fin 2021 --localites dakar,ziguinchor
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Callable

import requests

from ingestion.localites import Localite, charger_localites

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
SOURCE = "openmeteo_archive"
VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "et0_fao_evapotranspiration",
    "soil_moisture_0_to_7cm",
]
ANNEE_DEBUT = 1990
DELAI_ARCHIVE_JOURS = 6  # ERA5 est publié avec environ 5 jours de retard
HEURES_MIN_ANNEE = 365 * 24

log = logging.getLogger("openmeteo_archive")


class QuotaAtteint(Exception):
    """Le quota journalier de l'API est épuisé : reprendre au prochain lancement."""


def periode(annee: int, aujourd_hui: date) -> tuple[date, date] | None:
    """Dates de début et de fin à demander pour une année (None si rien n'est encore publié)."""
    debut = date(annee, 1, 1)
    fin = min(date(annee, 12, 31), aujourd_hui - timedelta(days=DELAI_ARCHIVE_JOURS))
    return (debut, fin) if fin >= debut else None


def chemin_fichier(racine: Path, annee: int, code: str) -> Path:
    return racine / SOURCE / f"annee={annee}" / f"{code}.json"


def est_complet(chemin: Path, annee: int, aujourd_hui: date) -> bool:
    """Une année passée est complète si son fichier existe et contient au moins 365 × 24 heures."""
    if annee >= aujourd_hui.year or not chemin.exists():
        return False
    try:
        heures = json.loads(chemin.read_bytes())["hourly"]["time"]
    except (ValueError, KeyError, TypeError):
        return False  # fichier corrompu : on le retélécharge
    return len(heures) >= HEURES_MIN_ANNEE


def taches_a_faire(
    localites: list[Localite], annees: range, racine: Path, aujourd_hui: date, forcer: bool = False
) -> list[tuple[Localite, int]]:
    """Liste des couples (localité, année) qui restent à télécharger."""
    taches = []
    for annee in annees:
        if periode(annee, aujourd_hui) is None:
            continue
        for loc in localites:
            if forcer or not est_complet(chemin_fichier(racine, annee, loc.code), annee, aujourd_hui):
                taches.append((loc, annee))
    return taches


def telecharger(
    session: requests.Session,
    loc: Localite,
    debut: date,
    fin: date,
    tentatives: int = 5,
    attendre: Callable[[float], None] = time.sleep,
) -> bytes:
    """Télécharge une période pour une localité ; réessaie sur erreur temporaire."""
    params = {
        "latitude": loc.latitude,
        "longitude": loc.longitude,
        "start_date": debut.isoformat(),
        "end_date": fin.isoformat(),
        "hourly": ",".join(VARIABLES),
        "timezone": "UTC",
    }
    for essai in range(1, tentatives + 1):
        try:
            reponse = session.get(ARCHIVE_URL, params=params, timeout=120)
        except requests.RequestException as exc:
            log.warning("%s %s : erreur réseau (%s), essai %d/%d", loc.code, debut.year, exc, essai, tentatives)
        else:
            if reponse.status_code == 200:
                contenu = reponse.content
                if "hourly" not in json.loads(contenu):
                    raise ValueError(f"réponse sans données horaires pour {loc.code} {debut.year}")
                return contenu
            if reponse.status_code == 429:
                if "daily" in reponse.text.lower():
                    raise QuotaAtteint(reponse.text.strip())
                log.warning("%s %s : limite par minute/heure atteinte, pause", loc.code, debut.year)
            elif reponse.status_code < 500:
                raise ValueError(f"HTTP {reponse.status_code} pour {loc.code} {debut.year} : {reponse.text[:200]}")
            else:
                log.warning("%s %s : HTTP %d, essai %d/%d", loc.code, debut.year, reponse.status_code, essai, tentatives)
        attendre(min(60 * essai, 600))
    raise RuntimeError(f"échec après {tentatives} essais : {loc.code} {debut.year}")


def ecrire_atomique(chemin: Path, contenu: bytes) -> None:
    chemin.parent.mkdir(parents=True, exist_ok=True)
    temporaire = chemin.with_suffix(chemin.suffix + ".tmp")
    temporaire.write_bytes(contenu)
    os.replace(temporaire, chemin)


def executer(
    localites: list[Localite],
    annees: range,
    racine: Path,
    aujourd_hui: date,
    session: requests.Session,
    pause: float = 20.0,
    max_requetes: int = 350,
    forcer: bool = False,
    attendre: Callable[[float], None] = time.sleep,
) -> dict:
    taches = taches_a_faire(localites, annees, racine, aujourd_hui, forcer)
    bilan = {"a_faire": len(taches), "telecharges": 0, "erreurs": 0, "quota_atteint": False}
    log.info("%d fichier(s) à télécharger", len(taches))
    for i, (loc, annee) in enumerate(taches[:max_requetes]):
        debut, fin = periode(annee, aujourd_hui)
        try:
            contenu = telecharger(session, loc, debut, fin, attendre=attendre)
        except QuotaAtteint as exc:
            log.warning("Quota journalier atteint (%s) : reprise au prochain lancement", exc)
            bilan["quota_atteint"] = True
            break
        except (ValueError, RuntimeError) as exc:
            log.error("%s", exc)
            bilan["erreurs"] += 1
            continue
        ecrire_atomique(chemin_fichier(racine, annee, loc.code), contenu)
        bilan["telecharges"] += 1
        log.info("[%d/%d] %s %d (%s → %s)", i + 1, len(taches), loc.code, annee, debut, fin)
        if i + 1 < min(len(taches), max_requetes):
            attendre(pause)
    bilan["restants"] = bilan["a_faire"] - bilan["telecharges"]
    return bilan


def main(argv: list[str] | None = None) -> int:
    aujourd_hui = date.today()
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--sortie", type=Path, default=Path(os.environ.get("STAGING_DIR", "data/bronze")))
    p.add_argument("--debut", type=int, default=ANNEE_DEBUT)
    p.add_argument("--fin", type=int, default=aujourd_hui.year)
    p.add_argument("--localites", help="codes séparés par des virgules (par défaut : les 46)")
    p.add_argument("--pause", type=float, default=20.0, help="secondes entre deux requêtes")
    p.add_argument("--max-requetes", type=int, default=350, help="nombre maximal de fichiers par lancement")
    p.add_argument("--forcer", action="store_true", help="retélécharger même les années complètes")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    localites = charger_localites()
    if args.localites:
        codes = set(args.localites.split(","))
        localites = [loc for loc in localites if loc.code in codes]

    with requests.Session() as session:
        session.headers["User-Agent"] = "datapulse-etudiant/1.0"
        bilan = executer(
            localites, range(args.debut, args.fin + 1), args.sortie, aujourd_hui, session,
            pause=args.pause, max_requetes=args.max_requetes, forcer=args.forcer,
        )
    log.info("Bilan : %s", bilan)
    return 1 if bilan["erreurs"] else 0


if __name__ == "__main__":
    sys.exit(main())
