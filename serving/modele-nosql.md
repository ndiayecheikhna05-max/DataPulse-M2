# C4 – Modèle de données NoSQL (MongoDB)

Modèle **guidé par les requêtes** (*query-driven*) du tableau de bord Metabase (8 indicateurs : batch + temps réel + croisés).

## 1. Besoins de lecture du tableau de bord

| # | Requête du tableau de bord | Collection cible | Clé / Index utilisé |
|---|---|---|---|
| R1 | Dernières fenêtres temps réel par région (température moy/max, pluie, humidité sol, alertes) | `indicateurs_temps_reel` | `(region, window_start desc)` |
| R2 | Carte / vue synthétique actuelle des 14 régions (état immédiat + écart vs 1990) | `resume_regions` | `_id` (`region`) |
| R3 | Évolution des écarts flux × historique (`ecart_temp_historique_c`, `ecart_humidite_sol_historique`) | `indicateurs_temps_reel` | `(region, window_start desc)` |
| R4 | Indicateurs historiques agrégés par région et par mois/année (tendance depuis 1990) | `indicateurs_batch` | `(region, date_ref desc)` |
| R5 | Contrôle de fraîcheur (`verify.sh` / `serving/fraicheur.sh`) | `indicateurs_temps_reel` | `(computed_at desc)` |

## 2. Schéma des collections (base `datapulse`)

### `indicateurs_temps_reel`
Un document par fenêtre de 5 minutes et par région (upsert idempotent via `_id = "<region>_<window_start_iso>"`).

```json
{
  "_id": "Ziguinchor_2026-12-04T15:05:00Z",
  "region": "Ziguinchor",
  "window_start": "2026-12-04T15:05:00Z",
  "window_end": "2026-12-04T15:10:00Z",
  "temp_moyenne_c": 34.0,
  "temp_max_c": 36.0,
  "humidite_sol_moyenne": 0.15,
  "precipitation_totale_mm": 3.5,
  "nb_evenements": 45,
  "nb_alertes_secheresse": 3,
  "temp_hist_moyenne_c": 30.0,
  "humidite_sol_hist_moyenne": 0.25,
  "ecart_temp_historique_c": 4.0,
  "ecart_humidite_sol_historique": -0.1,
  "statut_anomalie_climatique": "canicule_secheresse",
  "computed_at": "2026-12-04T15:10:05Z",
  "loaded_at": "2026-12-04T15:10:12Z"
}
```

### `resume_regions`
Un document par région administrative (14 documents au total, `_id = "<region>"`), mis à jour à chaque chargement temps réel pour afficher les cartes KPI et la carte du Sénégal en une seule requête `find()`.

### `indicateurs_batch`
Agrégats journaliers/mensuels issus de `lakehouse.gold.fait_mesure_meteo` (`_id = "<region>_<granularity>_<date_ref>"`) pour les courbes historiques et comparaisons pluriannuelles.
