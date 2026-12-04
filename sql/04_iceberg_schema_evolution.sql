-- B4 : Démonstration de l'évolution de schéma Apache Iceberg
-- Iceberg gère l'évolution de schéma sans réécrire les fichiers Parquet existants.

-- 1. Inspection du schéma initial
DESCRIBE TABLE lakehouse.gold.fait_mesure_meteo;

-- 2. Ajout d'une nouvelle colonne (ex. indice de stress thermique calculé)
ALTER TABLE lakehouse.gold.fait_mesure_meteo
ADD COLUMN indice_chaleur DOUBLE COMMENT 'Indice de chaleur ressenti (°C) ajouté par évolution de schéma';

-- 3. Vérification du nouveau schéma (les anciennes lignes retournent NULL sans erreur)
DESCRIBE TABLE lakehouse.gold.fait_mesure_meteo;

SELECT
    region,
    COUNT(*) AS total_lignes,
    COUNT(indice_chaleur) AS lignes_avec_indice
FROM lakehouse.gold.fait_mesure_meteo
GROUP BY region;
