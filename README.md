# DataPulse – Thème T2 : Climat et agriculture au Sénégal

Plateforme Big Data de bout en bout (batch + temps réel) – Projet Big Data, Master 2 Génie Logiciel, UASZ, 2025-2026.

## Membres

| Membre | Rôle principal | Compte GitHub |
|--------|----------------|---------------|
| Cheikhna Omar Ndiaye | <à définir> | @AmzaOmar |
| Mamadou Bocar Mballo | <à définir> | |
| Fatou Kasse | <à définir> | |

Responsable de l'intégration : <nom>

## Architecture (résumé)

```
Sources batch ──► HDFS (bronze) ──► Spark batch ──► Iceberg silver ──► Iceberg gold ──┐
                                                                                       ├──► NoSQL ──► Tableau de bord
Source flux ──► Kafka ──► Spark Structured Streaming ──► Iceberg (bronze/silver/gold) ─┘
                                Orchestration : Airflow
```

## Prérequis

- Linux (ou WSL2), Docker et Docker Compose v2
- 16 Go de RAM conseillés en local (profil léger : < 11 Go)
- Python 3.10+ et Java 17 pour lancer les tests en local

## Installation pas à pas

```bash
git clone https://github.com/AmzaOmar/datapulse-M2.git
cd datapulse-M2
cp .env.example .env        # puis remplir les vrais identifiants (jamais commités)
docker compose up -d
./verify.sh                 # ou : make verify
```

### Chargement des données

<À compléter : comment déclencher l'ingestion initiale (DAG Airflow, commande…).>

## Tests

```bash
pip install -r requirements-dev.txt
pytest tests/               # ou : make test
```

## Organisation du dépôt

| Dossier | Contenu |
|---------|---------|
| `infra/` | Configurations Hadoop, Kafka, Spark, Airflow, reverse proxy |
| `ingestion/` | Producteur Kafka, scripts ou transformations PDI (.ktr/.kjb) |
| `spark/batch/` | Jobs bronze → silver → gold |
| `spark/streaming/` | Job Spark Structured Streaming |
| `mapreduce/` | Job MapReduce comparatif + mesures |
| `sql/` | DDL Iceberg et requêtes analytiques commentées |
| `airflow/dags/` | DAG d'orchestration |
| `serving/` | Modèle de données NoSQL et scripts de chargement |
| `dashboard/` | Export du tableau de bord |
| `api/` | API REST (bonus) |
| `tests/` | Tests unitaires PySpark et contrôles qualité |

## Sources et licences

| Source | Licence |
|--------|---------|
| Open-Meteo Historical Weather API (réanalyse ERA5, depuis 1990) | CC BY 4.0 – « Weather data by Open-Meteo.com » |
| ERA5 (Copernicus Climate Change Service, ECMWF) | Licence Copernicus – « Contains modified Copernicus Climate Change Service information » |
| Open-Meteo Forecast API (prévisions toutes les 15 min) | CC BY 4.0 |
| Capteurs agricoles simulés (générateur Python du groupe) | Données synthétiques produites par le groupe |

## Usage d'outils d'IA générative

Déclaré dans l'annexe E du rapport.
