#!/bin/bash
# DataPulse – exécuté une seule fois, au premier démarrage de PostgreSQL (volume vide).
# Crée une base et un utilisateur dédiés pour :
#   - airflow          : métadonnées d'Airflow (runs, tâches, utilisateurs)
#   - iceberg_catalog  : catalogue des tables Iceberg (pointeurs vers les métadonnées dans HDFS)
# Les mots de passe viennent du fichier .env.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
  CREATE USER airflow WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE DATABASE airflow OWNER airflow;

  CREATE USER iceberg WITH PASSWORD '${ICEBERG_DB_PASSWORD}';
  CREATE DATABASE iceberg_catalog OWNER iceberg;
SQL
