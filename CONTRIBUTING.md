# Règles de travail du groupe

L'historique Git sert de preuve de la contribution de chacun (écart avec le rapport : ±3 points).

1. Chacun committe **avec son propre compte** (`git config user.name` / `user.email` corrects).
2. Une branche par tâche : `feat/producteur-kafka`, `feat/dag-airflow`…
3. Pull request vers `main`, relue par le responsable de l'intégration.
4. Messages de commit clairs : `ingestion: producteur Kafka avec reconnexion`.
5. Jamais de mot de passe, de `.env` ni de données dans Git.
6. Les tests (`make test`) doivent passer avant de fusionner.
