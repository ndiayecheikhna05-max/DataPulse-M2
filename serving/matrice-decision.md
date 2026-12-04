# C1 – Matrice de décision

Notes de 1 à 5 (5 = meilleur), pondérées. Estimations à étayer avec les documentations officielles (à citer dans le rapport).

## Base NoSQL

| Critère | Poids | MongoDB | Cassandra | Redis |
|---|---|---|---|---|
| Mémoire (stack déjà lourde, objectif < 11 Go) | 3 | 4 | 1 | 5 |
| Modèle adapté (indicateurs par zone/date + historique) | 3 | 5 | 4 | 2 |
| Simplicité Docker et chargement depuis Spark/Python | 2 | 5 | 3 | 4 |
| Requêtes du tableau de bord (filtres, agrégats) | 2 | 4 | 3 | 2 |
| Compatibilité avec les outils de visualisation | 2 | 4 | 3 | 3 |
| **Total pondéré (max 60)** | | **53** | 33 | 39 |

**Choix : MongoDB.**

## Outil de visualisation

Critère éliminatoire : se connecter à MongoDB sans licence payante.

| Critère | Poids | Metabase | Grafana | Superset |
|---|---|---|---|---|
| Connexion à MongoDB (éliminatoire) | – | oui (driver intégré) | à vérifier (source officielle payante) | non natif |
| Mémoire | 2 | 3 | 5 | 2 |
| Rafraîchissement ≤ 60 s | 2 | 4 | 5 | 4 |
| Export du tableau de bord en JSON | 2 | 2 | 5 | 3 |
| Simplicité Docker | 1 | 4 | 5 | 2 |

**Choix : Metabase**, sous réserve de vérifier que Grafana n'a pas de connexion MongoDB gratuite.
Export JSON : via l'API REST de Metabase (`GET /api/dashboard/<id>`).
