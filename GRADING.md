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

1. `SHOW TABLES IN gold;` -> fait_xxx, dim_temps, dim_...
2. `SELECT COUNT(*) FROM gold.fait_xxx;` -> ~N lignes
3. `SELECT * FROM gold.fait_xxx.snapshots;` -> >= 2 instantanés
4. `SELECT COUNT(*) FROM gold.fait_xxx VERSION AS OF <id>;` -> time travel
5. Requête NoSQL : `<commande>` -> données de moins de 5 min

## Où trouver chaque exigence

| Exigence | Fichier(s) |
|----------|------------|
| Étape 1 – Ingestion batch | `airflow/dags/...`, `ingestion/...` |
| Étape 2 – Ingestion temps réel | `ingestion/producer.py` |
| Étape 3 – Lakehouse Iceberg | `sql/...` |
| Étape 4 – Traitements batch | `spark/batch/...`, `mapreduce/...` |
| Étape 5 – Temps réel | `spark/streaming/...` |
| Étape 6 – Restitution | `serving/...` |
| Étape 7 – Orchestration | `airflow/dags/...` |
| Étape 8 – Visualisation | `dashboard/...` |
| Étape 9 – Vérification | `verify.sh`, `tests/...` |
