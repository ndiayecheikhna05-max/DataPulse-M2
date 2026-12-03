"""A5 – Dépôt idempotent des fichiers bruts dans la zone bronze de HDFS.

Copie l'arborescence locale (préparée par openmeteo_archive.py) vers HDFS en gardant
les mêmes chemins relatifs :
    data/bronze/openmeteo_archive/annee=2020/dakar.json
    → hdfs:///datalake/bronze/openmeteo_archive/annee=2020/dakar.json

Idempotence : le chemin HDFS dépend uniquement de la source, de l'année et de la localité,
et chaque écriture remplace le fichier existant (overwrite=true). Relancer le dépôt,
pour une année ou pour tout l'historique, ne crée donc jamais de doublon.

Utilise l'API REST WebHDFS du NameNode (pas besoin d'installer Hadoop dans le conteneur).
À lancer depuis le réseau Docker, car le NameNode redirige l'écriture vers le DataNode
(http://datanode:9864), nom qui n'existe qu'à l'intérieur de ce réseau.

Usage :
    python -m ingestion.hdfs_bronze --local data/bronze --hdfs /datalake/bronze
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path

import requests

log = logging.getLogger("hdfs_bronze")


class WebHDFS:
    def __init__(self, url: str = "http://namenode:9870", utilisateur: str = "datapulse",
                 session: requests.Session | None = None):
        self.url = url.rstrip("/")
        self.utilisateur = utilisateur
        self.session = session or requests.Session()

    def _url(self, chemin: str) -> str:
        return f"{self.url}/webhdfs/v1{chemin}"

    def statut(self, chemin: str) -> dict | None:
        """Métadonnées d'un fichier HDFS, ou None s'il n'existe pas."""
        r = self.session.get(self._url(chemin), params={"op": "GETFILESTATUS", "user.name": self.utilisateur},
                             timeout=30)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()["FileStatus"]

    def ecrire(self, chemin: str, contenu: bytes) -> None:
        """Écrit (ou remplace) un fichier. WebHDFS procède en deux temps :
        le NameNode répond 307 avec l'adresse du DataNode, puis on envoie les données à ce DataNode."""
        params = {"op": "CREATE", "overwrite": "true", "user.name": self.utilisateur}
        r = self.session.put(self._url(chemin), params=params, allow_redirects=False, timeout=30)
        if r.status_code != 307:
            raise RuntimeError(f"WebHDFS CREATE {chemin} : HTTP {r.status_code} {r.text[:200]}")
        r = self.session.put(r.headers["Location"], data=contenu, timeout=300,
                             headers={"Content-Type": "application/octet-stream"})
        if r.status_code != 201:
            raise RuntimeError(f"WebHDFS écriture {chemin} : HTTP {r.status_code} {r.text[:200]}")


def deposer(client: WebHDFS, racine_locale: Path, racine_hdfs: str = "/datalake/bronze",
            ignorer_identiques: bool = True) -> dict:
    """Dépose tous les fichiers .json de racine_locale dans racine_hdfs (mêmes chemins relatifs).

    Un fichier déjà présent dans HDFS avec la même taille est sauté (gain de temps) ;
    sinon il est écrit ou remplacé.
    """
    bilan = {"deposes": 0, "identiques": 0}
    for fichier in sorted(racine_locale.rglob("*.json")):
        chemin_hdfs = f"{racine_hdfs.rstrip('/')}/{fichier.relative_to(racine_locale).as_posix()}"
        taille = fichier.stat().st_size
        if ignorer_identiques:
            existant = client.statut(chemin_hdfs)
            if existant is not None and existant.get("length") == taille:
                bilan["identiques"] += 1
                continue
        client.ecrire(chemin_hdfs, fichier.read_bytes())
        bilan["deposes"] += 1
        log.info("déposé %s (%d octets)", chemin_hdfs, taille)
    return bilan


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--local", type=Path, default=Path(os.environ.get("STAGING_DIR", "data/bronze")))
    p.add_argument("--hdfs", default="/datalake/bronze")
    p.add_argument("--namenode", default=os.environ.get("WEBHDFS_URL", "http://namenode:9870"))
    p.add_argument("--tout-reecrire", action="store_true", help="réécrire même les fichiers identiques")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bilan = deposer(WebHDFS(args.namenode), args.local, args.hdfs, ignorer_identiques=not args.tout_reecrire)
    log.info("Bilan : %s", bilan)
    return 0


if __name__ == "__main__":
    sys.exit(main())
