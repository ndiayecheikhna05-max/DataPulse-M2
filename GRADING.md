# GRADING – Thème T2 (Climat et agriculture au Sénégal)

## Accès (identifiants : annexe confidentielle du rapport)

| Interface        | URL                           | Compte     | Rubriques |
|------------------|-------------------------------|------------|-----------|
| Tableau de bord  | https://<domaine>/dashboard   | correcteur | R6, R9    |
| Airflow          | https://<domaine>/airflow     | correcteur | R2, R8    |
| Kafka UI         | https://<domaine>/kafka       | correcteur | R3        |
| Spark / HDFS UI  | https://<domaine>/spark       | correcteur | R5        |
| API (bonus)      | https://<domaine>/api/health  | –          | Bonus     |

## Dernière sortie de verify.sh (horodatée)

```
<copier la sortie ici>
```

## Requêtes de vérification (résultat attendu)

À lancer avec `docker compose exec spark-master /opt/spark/bin/spark-sql -e "<requête>"` :

1. `SHOW TABLES IN gold;` -> dim_temps, dim_localite, dim_variable, fait_mesure_meteo, indicateurs_…
2. `SELECT COUNT(*) FROM gold.fait_mesure_meteo;` -> plus de 5 millions de lignes
3. `SELECT snapshot_id, committed_at FROM gold.fait_mesure_meteo.snapshots;` -> au moins 2 instantanés
4. `SELECT COUNT(*) FROM gold.fait_mesure_meteo VERSION AS OF <snapshot_id>;` -> time travel
5. `SELECT motif_rejet, COUNT(*) FROM silver.quarantaine GROUP BY motif_rejet;` -> lignes rejetées et motif
6. Requête NoSQL (MongoDB) : `docker compose exec mongodb mongosh -u admin -p --authenticationDatabase admin datapulse --eval 'db.indicateurs_temps_reel.find().sort({computed_at: -1}).limit(1)'` -> dernier indicateur de moins de 5 min (ou `serving/fraicheur.sh`, qui affiche son âge en secondes)

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|----------|------------|
| Socle Docker, profil léger | `docker-compose.yml`, `infra/`, `tests/test_infra.py` |
| Accès HTTPS unique | `infra/proxy/Caddyfile`, service `proxy` |
| Étape 1 – Ingestion batch | `ingestion/openmeteo_archive.py`, `ingestion/hdfs_bronze.py` |
| Étape 2 – Ingestion temps réel | `ingestion/producer.py` |
| Étape 3 – Lakehouse Iceberg | `sql/01_ddl_iceberg.sql`, `infra/spark/spark-defaults.conf` |
| Étape 4 – Traitements batch | `spark/batch/`, `mapreduce/`, `sql/02_analytics_gold.sql` |
| Time travel / évolution de schéma | `sql/03_iceberg_time_travel.sql`, `sql/04_iceberg_schema_evolution.sql` |
| Étape 5 – Temps réel | `spark/streaming/` |
| Étape 6 – Restitution | `serving/` |
| Étape 7 – Orchestration | `airflow/dags/datapulse_daily_dag.py`, `infra/airflow/` |
| Étape 8 – Visualisation | `dashboard/` |
| Étape 9 – Vérification | `verify.sh`, `tests/` |
