-- Every road accident in Germany that hurt someone and the police recorded, since
-- 2016, on the map (the statistical offices' Accident Atlas):
--   germany_road_accidents  when, where, how bad, who was in it, light and road
-- Some states joined later: Rhineland-Palatinate, Saarland and Brandenburg in 2017,
-- Berlin in 2018, North Rhine-Westphalia and Thuringia in 2019, Mecklenburg in
-- 2020, so compare the whole country from 2020 on only. The source gives no day,
-- only the month, weekday and hour. A year comes out each July. The municipality's
-- name is the power register's. Downloaded first (windmill/fetch/
-- germany_road_accidents.ts). Data licence Germany, attribution 2.0, Statistische
-- Ämter des Bundes und der Länder.

-- The folder of the downloaded sheet.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/germany_road_accidents.parquet' REPLACE AS
SELECT CAST(a.year || '-' || lpad(a.month, 2, '0') || '-01' AS DATE) AS month, TRY_CAST(a.hour AS INT) AS hour, CASE a.weekday WHEN '1' THEN 'Sunday' WHEN '2' THEN 'Monday' WHEN '3' THEN 'Tuesday' WHEN '4' THEN 'Wednesday' WHEN '5' THEN 'Thursday' WHEN '6' THEN 'Friday' WHEN '7' THEN 'Saturday' END AS weekday,
       CASE substr(a.municipality_id, 1, 2) WHEN '01' THEN 'Schleswig-Holstein' WHEN '02' THEN 'Hamburg' WHEN '03' THEN 'Niedersachsen' WHEN '04' THEN 'Bremen' WHEN '05' THEN 'Nordrhein-Westfalen' WHEN '06' THEN 'Hessen' WHEN '07' THEN 'Rheinland-Pfalz' WHEN '08' THEN 'Baden-Württemberg'
         WHEN '09' THEN 'Bayern' WHEN '10' THEN 'Saarland' WHEN '11' THEN 'Berlin' WHEN '12' THEN 'Brandenburg' WHEN '13' THEN 'Mecklenburg-Vorpommern' WHEN '14' THEN 'Sachsen' WHEN '15' THEN 'Sachsen-Anhalt' WHEN '16' THEN 'Thüringen' END AS state,
       a.municipality_id, CASE WHEN a.municipality_id LIKE '11%' THEN 'Berlin' ELSE m.municipality END AS municipality, CASE WHEN a.municipality_id LIKE '11%' THEN 'Berlin' ELSE m.district END AS district, CASE a.severity WHEN '1' THEN 'killed' WHEN '2' THEN 'seriously hurt' WHEN '3' THEN 'slightly hurt' END AS severity,
       CASE a.kind WHEN '1' THEN 'hit a vehicle starting, stopping or parked' WHEN '2' THEN 'hit a vehicle ahead' WHEN '3' THEN 'hit a vehicle alongside' WHEN '4' THEN 'head-on' WHEN '5' THEN 'turning or crossing' WHEN '6' THEN 'vehicle and pedestrian' WHEN '7' THEN 'hit an obstacle' WHEN '8' THEN 'left the road to the right' WHEN '9' THEN 'left the road to the left' ELSE 'other' END AS kind,
       CASE a.light WHEN '0' THEN 'daylight' WHEN '1' THEN 'twilight' WHEN '2' THEN 'dark' END AS light, CASE a.surface WHEN '0' THEN 'dry' WHEN '1' THEN 'wet' WHEN '2' THEN 'icy' END AS surface,
       a.bicycle = '1' AS bicycle, a.car = '1' AS car, a.pedestrian = '1' AS pedestrian, a.motorcycle = '1' AS motorcycle, CASE WHEN a.lorry <> '' THEN a.lorry = '1' END AS lorry, a.other = '1' AS other_vehicle, TRY_CAST(a.latitude AS DOUBLE) AS latitude, TRY_CAST(a.longitude AS DOUBLE) AS longitude, now() AS fetched_at
FROM (SELECT * FROM '${dir}/accidents.csv' WITH (format = 'csv', all_varchar = true)) a
LEFT JOIN (SELECT municipality_id, max(municipality) AS municipality, max(district) AS district FROM 's3://vent-data/serve/germany_power_by_municipality.parquet' WHERE municipality_id IS NOT NULL GROUP BY municipality_id) m ON m.municipality_id = a.municipality_id
ORDER BY state, a.municipality_id, month;
