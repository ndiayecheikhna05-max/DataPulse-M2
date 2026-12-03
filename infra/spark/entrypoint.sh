#!/bin/bash
# DataPulse – démarrage d'un conteneur Spark.
# Copie la configuration commune puis ajoute le mot de passe du catalogue Iceberg
# lu dans l'environnement : aucun secret n'est écrit dans le dépôt Git.
set -euo pipefail

cp /opt/datapulse/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
printf 'spark.sql.catalog.lakehouse.jdbc.password %s\n' "${ICEBERG_DB_PASSWORD:?ICEBERG_DB_PASSWORD manquant dans .env}" \
  >> /opt/spark/conf/spark-defaults.conf

exec "$@"
