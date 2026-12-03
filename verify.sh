#!/usr/bin/env bash
# verify.sh – état de la plateforme DataPulse en moins de 2 minutes.
# Les sections marquées TODO seront complétées au fur et à mesure des étapes.

set -u
KAFKA_TOPIC="${KAFKA_TOPIC:-evenements}"
[ -f .env ] && set -a && . ./.env && set +a

ok()   { printf "  \033[32m[OK]\033[0m %s\n" "$1"; }
ko()   { printf "  \033[31m[KO]\033[0m %s\n" "$1"; }
todo() { printf "  \033[33m[TODO]\033[0m %s\n" "$1"; }

echo "=== DataPulse – vérification du $(date '+%Y-%m-%d %H:%M:%S') ==="

echo "1. Services actifs"
for svc in kafka kafdrop namenode datanode postgres spark-master spark-worker airflow-webserver airflow-scheduler; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null)" = "true" ]; then
    ok "$svc"
  else
    ko "$svc"
  fi
done

echo "2. Dernier message Kafka (topic $KAFKA_TOPIC)"
last=$(timeout 20 docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$KAFKA_TOPIC" \
  --partition 0 --offset latest --max-messages 1 --timeout-ms 15000 2>/dev/null)
if [ -n "$last" ]; then ok "$last"; else ko "aucun message reçu en 15 s"; fi

echo "3. Nombre de lignes par zone (bronze / silver / gold)"
todo "requêtes COUNT(*) sur les tables Iceberg via Spark SQL"

echo "4. Dernier run Airflow"
todo "airflow dags list-runs -d <dag_id> --no-backfill | head -3"

echo "5. Fraîcheur de la restitution"
todo "date du dernier indicateur dans la base NoSQL (< 5 min attendu)"

echo "=== Fin ==="
