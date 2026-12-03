-- B4 : 5 requêtes analytiques commentées sur la zone Gold (Spark SQL / Iceberg)
-- Exécution : spark-sql -f sql/02_analytics_gold.sql

-- ============================================================================
-- Requête 1 : Régions les plus chaudes et nombre de jours > 40 °C par année
-- Permet d'identifier les vagues de chaleur extrêmes (nord et est du Sénégal).
-- ============================================================================
SELECT
    im.annee,
    im.region,
    ROUND(AVG(im.temp_moyenne_c), 2) AS temp_moy_annuelle_c,
    MAX(im.temp_max_c)               AS pic_temperature_c,
    SUM(im.nb_jours_sup_40c)         AS total_jours_sup_40c
FROM lakehouse.gold.indicateurs_mensuels_region im
GROUP BY im.annee, im.region
ORDER BY im.annee DESC, total_jours_sup_40c DESC;

-- ============================================================================
-- Requête 2 : Comparaison du cumul de pluie d'hivernage par région (5 dernières années)
-- Met en évidence le gradient pluviométrique nord-sud (Matam/Saint-Louis vs Ziguinchor/Kédougou).
-- ============================================================================
SELECT
    ih.region,
    ih.annee,
    ROUND(ih.cumul_pluie_hivernage_mm, 1) AS cumul_hivernage_mm,
    ih.nb_jours_pluie,
    ROUND(ih.temp_moy_hivernage_c, 2)     AS temp_moy_hivernage_c
FROM lakehouse.gold.indicateurs_hivernage ih
WHERE ih.annee >= YEAR(CURRENT_DATE()) - 5
ORDER BY ih.annee DESC, cumul_hivernage_mm DESC;

-- ============================================================================
-- Requête 3 : Écart mensuel de température par rapport à la normale 1990-2020
-- Jointure entre le schéma en étoile (fait + dimensions) et la table des normales.
-- ============================================================================
SELECT
    dt.annee,
    dt.mois,
    dl.region,
    ROUND(AVG(f.temperature_c), 2)    AS temp_observee_c,
    ROUND(AVG(n.temp_normale_c), 2)   AS temp_normale_c,
    ROUND(AVG(f.temperature_c) - AVG(n.temp_normale_c), 2) AS anomalie_thermique_c
FROM lakehouse.gold.fait_mesure_meteo f
JOIN lakehouse.gold.dim_temps dt      ON f.temps_id = dt.temps_id
JOIN lakehouse.gold.dim_localite dl   ON f.localite_id = dl.localite_id
JOIN lakehouse.gold.normales_1990_2020 n
  ON dl.localite_code = n.localite_code
 AND dt.mois = n.mois
 AND dt.heure = n.heure
WHERE dt.annee >= 2021
GROUP BY dt.annee, dt.mois, dl.region
ORDER BY dt.annee DESC, dt.mois DESC, anomalie_thermique_c DESC;

-- ============================================================================
-- Requête 4 : Profil horaire de stress hydrique pendant la saison sèche vs hivernage
-- Croise température, humidité du sol et évapotranspiration potentielle (ET0).
-- ============================================================================
SELECT
    dt.saison,
    dt.heure,
    dl.region,
    ROUND(AVG(f.temperature_c), 2)         AS temp_moy_c,
    ROUND(AVG(f.humidite_sol_m3m3), 3)     AS humidite_sol_moy,
    ROUND(AVG(f.evapotranspiration_mm), 3) AS et0_moy_mm
FROM lakehouse.gold.fait_mesure_meteo f
JOIN lakehouse.gold.dim_temps dt    ON f.temps_id = dt.temps_id
JOIN lakehouse.gold.dim_localite dl ON f.localite_id = dl.localite_id
GROUP BY dt.saison, dt.heure, dl.region
ORDER BY dl.region, dt.saison, dt.heure;

-- ============================================================================
-- Requête 5 : Top 10 des localités ayant enregistré les plus forts cumuls horaires de pluie
-- Utile pour le suivi des risques d'inondation et le dimensionnement agricole.
-- ============================================================================
SELECT
    dl.ville,
    dl.region,
    dt.date_jour,
    dt.heure,
    f.precipitation_mm,
    f.vent_kmh
FROM lakehouse.gold.fait_mesure_meteo f
JOIN lakehouse.gold.dim_localite dl ON f.localite_id = dl.localite_id
JOIN lakehouse.gold.dim_temps dt    ON f.temps_id = dt.temps_id
WHERE f.precipitation_mm > 0
ORDER BY f.precipitation_mm DESC
LIMIT 10;
