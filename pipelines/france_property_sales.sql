-- What homes, land and premises sold for in France, sale by sale, in the last five
-- years (the tax office's DVF; Alsace, Moselle and Mayotte are not in it):
--   france_property_sales  a row a sale: price, what was sold, size, commune
-- The source has a row for each lot and use of land, with the price of the whole
-- sale on every one; here a sale is one row. eur_m2 is given only when one home
-- alone was sold, or a price a square metre would mean nothing. The law bars
-- finding out who sold or bought: house numbers, streets and parcels are left out
-- and the place is rounded to some 1 km. Search engines must not index the sales,
-- so no public page may list them. Updated in April and October. Downloaded first
-- (windmill/fetch/france_property_sales.ts). Licence Ouverte 2.0, DGFiP and Etalab.

-- The folder of the downloaded files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/france_property_sales/${y}.parquet' REPLACE AS
  WITH d AS (
    SELECT id_mutation, CAST(date_mutation AS DATE) AS date, nature_mutation, TRY_CAST(valeur_fonciere AS DOUBLE) AS eur, code_postal, code_commune, nom_commune, code_departement, id_parcelle,
           COALESCE(type_local, '') AS kind, TRY_CAST(surface_reelle_bati AS DOUBLE) AS m2, TRY_CAST(nombre_pieces_principales AS INT) AS rooms, TRY_CAST(surface_terrain AS DOUBLE) AS land, COALESCE(lot1_numero, '') AS lot, COALESCE(nature_culture, '') AS land_use,
           TRY_CAST(longitude AS DOUBLE) AS lon, TRY_CAST(latitude AS DOUBLE) AS lat
    FROM (SELECT * FROM '${dir}/${y}.csv.gz' WITH (format = 'csv', all_varchar = true)) r
  ),
  s AS (
    SELECT id_mutation, max(date) AS date, max(nature_mutation) AS nature, max(eur) AS eur, max(code_postal) AS postal_code, max(code_commune) AS commune_id, max(nom_commune) AS commune, max(code_departement) AS department,
           count(DISTINCT code_commune) AS communes, count(DISTINCT id_parcelle) AS parcels, avg(lon) AS lon, avg(lat) AS lat
    FROM d GROUP BY id_mutation
  ),
  b AS (
    SELECT id_mutation, sum(CASE WHEN kind = 'Maison' THEN 1 ELSE 0 END) AS houses, sum(CASE WHEN kind = 'Appartement' THEN 1 ELSE 0 END) AS flats, sum(CASE WHEN kind = 'Dépendance' THEN 1 ELSE 0 END) AS outbuildings,
           sum(CASE WHEN kind LIKE 'Local%' THEN 1 ELSE 0 END) AS premises, sum(CASE WHEN kind IN ('Maison', 'Appartement') THEN m2 END) AS home_m2, sum(CASE WHEN kind LIKE 'Local%' THEN m2 END) AS premises_m2, sum(CASE WHEN kind IN ('Maison', 'Appartement') THEN rooms END) AS rooms
    FROM (SELECT DISTINCT id_mutation, id_parcelle, kind, m2, rooms, lot FROM d WHERE kind <> '') u GROUP BY id_mutation
  ),
  l AS (SELECT id_mutation, sum(land) AS land_m2 FROM (SELECT DISTINCT id_mutation, id_parcelle, land_use, land FROM d WHERE land IS NOT NULL) u GROUP BY id_mutation)
  SELECT s.date, CASE s.nature WHEN 'Vente' THEN 'sale' WHEN 'Vente en l''état futur d''achèvement' THEN 'sale before it is built' WHEN 'Echange' THEN 'exchange' WHEN 'Vente terrain à bâtir' THEN 'building land' WHEN 'Adjudication' THEN 'auction' WHEN 'Expropriation' THEN 'expropriation' ELSE s.nature END AS kind,
         CASE WHEN b.houses > 0 AND b.flats = 0 AND b.premises = 0 THEN 'house' WHEN b.flats > 0 AND b.houses = 0 AND b.premises = 0 THEN 'flat' WHEN b.premises > 0 AND b.houses = 0 AND b.flats = 0 THEN 'premises' WHEN b.houses + b.flats + b.premises > 0 THEN 'mixed' WHEN b.outbuildings > 0 THEN 'outbuilding' ELSE 'land' END AS what,
         s.eur, b.home_m2, b.rooms, b.premises_m2, l.land_m2, COALESCE(b.houses, 0) + COALESCE(b.flats, 0) AS homes, COALESCE(b.outbuildings, 0) AS outbuildings,
         CASE WHEN COALESCE(b.houses, 0) + COALESCE(b.flats, 0) = 1 AND b.premises = 0 AND b.home_m2 >= 9 AND s.eur > 1 AND s.nature = 'Vente' THEN s.eur / b.home_m2 END AS eur_m2,
         s.postal_code, s.commune_id, s.commune, s.department, s.parcels, s.communes, round(s.lon, 2) AS longitude, round(s.lat, 2) AS latitude, now() AS fetched_at
  FROM s LEFT JOIN b ON b.id_mutation = s.id_mutation LEFT JOIN l ON l.id_mutation = s.id_mutation
  ORDER BY department, commune_id, date;
END FOR;
