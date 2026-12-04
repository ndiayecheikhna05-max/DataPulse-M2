"""C5 – Utilitaire Metabase : export JSON du tableau de bord et création du compte correcteur.

Usage :
  python dashboard/export_metabase.py --url http://localhost:3000 --dashboard-id 1
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import requests


def get_session_token(base_url: str, email: str, password: str) -> str:
    resp = requests.post(
        f"{base_url.rstrip('/')}/api/session",
        json={"username": email, "password": password},
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["id"]


def export_dashboard(base_url: str, token: str, dashboard_id: int, output_path: Path) -> Path:
    resp = requests.get(
        f"{base_url.rstrip('/')}/api/dashboard/{dashboard_id}",
        headers={"X-Metabase-Session": token},
        timeout=15,
    )
    resp.raise_for_status()
    output_path.write_text(json.dumps(resp.json(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return output_path


def ensure_readonly_grader(base_url: str, token: str, email: str, password: str) -> None:
    """Crée le compte correcteur (groupe All Users sans droits admin = lecture seule)."""
    headers = {"X-Metabase-Session": token}
    users = requests.get(f"{base_url.rstrip('/')}/api/user", headers=headers, timeout=15)
    users.raise_for_status()
    existing = {u.get("email") for u in users.json().get("data", [])}
    if email in existing:
        return
    resp = requests.post(
        f"{base_url.rstrip('/')}/api/user",
        headers=headers,
        json={
            "first_name": "Correcteur",
            "last_name": "DataPulse",
            "email": email,
            "password": password,
            "is_superuser": False,
        },
        timeout=15,
    )
    resp.raise_for_status()


def main() -> None:
    parser = argparse.ArgumentParser(description="Export JSON Metabase & compte correcteur")
    parser.add_argument("--url", default=os.getenv("METABASE_URL", "http://localhost:3000"))
    parser.add_argument("--admin-email", default=os.getenv("METABASE_ADMIN_EMAIL", "admin@datapulse.local"))
    parser.add_argument("--admin-password", default=os.getenv("DASHBOARD_ADMIN_PASSWORD", ""))
    parser.add_argument("--dashboard-id", type=int, default=1)
    parser.add_argument("--output", type=Path, default=Path("dashboard/datapulse_t2_dashboard.json"))
    parser.add_argument("--create-grader", action="store_true")
    args = parser.parse_args()

    token = get_session_token(args.url, args.admin_email, args.admin_password)
    if args.create_grader:
        ensure_readonly_grader(
            args.url,
            token,
            os.getenv("GRADER_EMAIL", "correcteur@datapulse.local"),
            os.environ["GRADER_PASSWORD"],
        )
    export_dashboard(args.url, token, args.dashboard_id, args.output)


if __name__ == "__main__":
    main()
