"""Contrôles statiques du docker-compose : profil léger et sécurité.

Ces tests ne lancent pas Docker : ils lisent docker-compose.yml et vérifient
les règles imposées par le sujet (limite mémoire, aucun port d'administration
ouvert sur Internet, aucun mot de passe écrit en clair).
"""
import re
from pathlib import Path

import pytest
import yaml

RACINE = Path(__file__).resolve().parents[1]
COMPOSE = yaml.safe_load((RACINE / "docker-compose.yml").read_text(encoding="utf-8"))
SERVICES = COMPOSE["services"]
BUDGET_OCTETS = 11 * 1024**3  # profil léger : < 11 Go

UNITES = {"k": 1024, "m": 1024**2, "g": 1024**3}


def en_octets(valeur: str) -> int:
    m = re.fullmatch(r"(\d+)([kmg])?b?", str(valeur).strip().lower())
    assert m, f"mem_limit illisible : {valeur!r}"
    return int(m.group(1)) * UNITES.get(m.group(2), 1)


@pytest.mark.parametrize("nom", sorted(SERVICES))
def test_chaque_service_a_une_limite_memoire(nom):
    assert "mem_limit" in SERVICES[nom], f"{nom} n'a pas de mem_limit"


def test_budget_memoire_total_sous_11_go():
    # Les tâches uniques (init) s'arrêtent après le démarrage : on ne les compte pas.
    permanents = {n: s for n, s in SERVICES.items() if s.get("restart") != "no"}
    total = sum(en_octets(s["mem_limit"]) for s in permanents.values())
    assert total < BUDGET_OCTETS, f"{total / 1024**3:.1f} Go >= 11 Go"


def test_seul_le_proxy_est_expose_sur_internet():
    """Un seul point d'entrée : le proxy, en 80/443. Tout le reste est lié à 127.0.0.1."""
    for nom, service in SERVICES.items():
        for port in service.get("ports", []):
            if nom == "proxy":
                assert str(port) in {"80:80", "443:443"}, f"proxy publie {port}"
            else:
                assert str(port).startswith("127.0.0.1:"), (
                    f"{nom} publie {port} sur Internet : lier à 127.0.0.1 "
                    "et passer par le reverse proxy"
                )


def test_le_proxy_protege_les_interfaces_sans_authentification():
    caddyfile = (RACINE / "infra" / "proxy" / "Caddyfile").read_text(encoding="utf-8")
    for route in ("/kafka*", "/spark*"):
        bloc = caddyfile.split(route, 1)[1].split("reverse_proxy", 1)[0]
        assert "basic_auth" in bloc, f"{route} accessible sans mot de passe"


def test_aucun_mot_de_passe_en_clair():
    texte = (RACINE / "docker-compose.yml").read_text(encoding="utf-8")
    for ligne in texte.splitlines():
        if re.search(r"(PASSWORD|SECRET|_KEY)\s*:", ligne, re.IGNORECASE):
            assert "${" in ligne, f"valeur sensible écrite en clair : {ligne.strip()}"
