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

### Services et accès en local

Les interfaces ne sont ouvertes que sur `127.0.0.1` (jamais sur Internet). Sur un serveur distant :
`ssh -L 8080:localhost:8080 utilisateur@serveur`, puis ouvrir l'adresse dans le navigateur.

| Service | Rôle | Adresse locale |
|---------|------|----------------|
| `namenode` / `datanode` | HDFS : stockage du datalake | http://localhost:9870 |
| `spark-master` / `spark-worker` | Calcul Spark (batch + streaming) | http://localhost:8080 |
| `airflow-webserver` / `airflow-scheduler` | Orchestration | http://localhost:8082 |
| `kafka` / `kafdrop` | Flux temps réel / interface Kafka | http://localhost:9000/kafka |
| `postgres` | Métadonnées Airflow + catalogue Iceberg | (interne) |
| `hdfs-init`, `airflow-init` | Tâches d'initialisation (s'arrêtent seules) | – |

**Catalogue Iceberg** : catalogue JDBC `lakehouse` stocké dans PostgreSQL (base `iceberg_catalog`),
données et métadonnées des tables dans HDFS (`hdfs://namenode:8020/warehouse`). C'est le catalogue
par défaut de Spark : `CREATE TABLE bronze.mesures (...)` crée directement une table Iceberg.

Lancer un job Spark :

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/datapulse/jobs/batch/<job>.py
docker compose exec spark-master /opt/spark/bin/spark-sql -e "SHOW NAMESPACES"
```

### Chargement des données

**Historique (batch)** – 46 chefs-lieux de département × heures depuis 1990 (~14,5 M lignes) :

```bash
docker compose run --rm ingestion-batch     # télécharge (Open-Meteo) puis dépose dans HDFS bronze
```

Le quota gratuit d'Open-Meteo ne permet pas de tout télécharger en un jour : le script s'arrête
quand le quota est atteint et reprend là où il s'était arrêté au lancement suivant (le DAG
Airflow le relance chaque jour). Les fichiers arrivent dans
`/datalake/bronze/openmeteo_archive/annee=AAAA/<localite>.json`.

**Flux temps réel** – le service `producer` démarre avec la plateforme et publie en continu
(15 événements/s par défaut) dans le topic `evenements` (3 partitions, clé = région).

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
