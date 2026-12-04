-- B4 : Démonstration du Time Travel Apache Iceberg
-- Permet d'auditer l'historique des snapshots et de relire un état passé de la table.

-- 1. Lister les snapshots disponibles sur la table de faits
SELECT
    snapshot_id,
    committed_at,
    operation,
    summary
FROM lakehouse.gold.fait_mesure_meteo.snapshots
ORDER BY committed_at DESC;

-- 2. Requête sur une version précise via VERSION AS OF (remplacer <SNAPSHOT_ID> par un ID réel)
-- SELECT COUNT(*) AS nb_lignes_passees, ROUND(AVG(temperature_c), 2) AS temp_moy
-- FROM lakehouse.gold.fait_mesure_meteo VERSION AS OF <SNAPSHOT_ID>;

-- 3. Requête à un instant donné via TIMESTAMP AS OF
SELECT
    region,
    COUNT(*) AS nb_mesures,
    ROUND(AVG(temperature_c), 2) AS temp_moy_c
FROM lakehouse.gold.fait_mesure_meteo
TIMESTAMP AS OF '2026-01-01 00:00:00'
GROUP BY region
ORDER BY region;

-- 4. Comparaison entre l'état actuel et l'historique via la table système `history`
SELECT
    made_current_at,
    snapshot_id,
    parent_id,
    is_current_ancestor
FROM lakehouse.gold.fait_mesure_meteo.history
ORDER BY made_current_at DESC;
