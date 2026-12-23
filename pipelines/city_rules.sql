-- What a city asks of a business, typed or read from its own laws and maps, kept as
-- CSV in data/city_rules/ and loaded by hand: Indaiatuba (SP) for now.
--   city_service_tax   the ISS rate of each activity (CNAE), by the service item it may
--                      bill under: Código Tributário (LC 102/2023), and the city's table
--                      of activities of September 2025. Selling goods pays ICMS, not ISS
--   city_activity_use  the class of use of each activity: uR rural, nR1 and nR2 fit among
--                      homes, nR3 with care, nR4 to nR6 do not (Decreto 14.821/2023 with
--                      the changes of Decreto 15.187/2024)
--   city_zone_rules    what each zone allows and its building limits (LC 93/2022)
--   city_zone_edges    the zones' borders as segments, to find a point's zone; and
--   city_zone_roads    the axes (ZEU) whose fronting lots may do more: the city's own
--                      map for Google Earth
--   city_fees          opening, licence and other fees of 2026, in UFESP
--   city_tax_breaks    PROINDE, the program of tax breaks
-- None of it stands for the city's own answer: the certidão de uso do solo and the
-- viability consultation are what binds. In January the UFESP and the fees change.

-- The folder of the CSV files.
PARAM dir STRING DEFAULT 'data/city_rules';

LOAD INTO 's3://vent-data/serve/city_service_tax.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, activity_code, service_item, service, CAST(rate_pct AS DOUBLE) AS rate_pct, now() AS fetched_at
FROM '${dir}/service_tax.csv' WITH (all_varchar = true) ORDER BY municipality_id, activity_code, service_item;

LOAD INTO 's3://vent-data/serve/city_activity_use.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, activity_code, use_class, nullif(note, '') AS note, now() AS fetched_at
FROM '${dir}/activity_use.csv' WITH (all_varchar = true) ORDER BY municipality_id, activity_code;

LOAD INTO 's3://vent-data/serve/city_zone_rules.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, zone, about, uses, CAST(nullif(max_floor_area_ratio, '') AS DOUBLE) AS max_floor_area_ratio, CAST(nullif(min_lot_m2, '') AS INT) AS min_lot_m2, CAST(nullif(min_frontage_m, '') AS INT) AS min_frontage_m,
       CAST(nullif(max_covered_pct, '') AS INT) AS max_covered_pct, CAST(nullif(min_permeable_pct, '') AS INT) AS min_permeable_pct, nullif(business_parking, '') AS business_parking, nullif(note, '') AS note, law, now() AS fetched_at
FROM '${dir}/zone_rules.csv' WITH (all_varchar = true) ORDER BY municipality_id, zone;

LOAD INTO 's3://vent-data/serve/city_zone_edges.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, CAST(area_id AS INT) AS area_id, zone, CAST(lon1 AS DOUBLE) AS lon1, CAST(lat1 AS DOUBLE) AS lat1, CAST(lon2 AS DOUBLE) AS lon2, CAST(lat2 AS DOUBLE) AS lat2, now() AS fetched_at
FROM '${dir}/zone_edges.csv' WITH (all_varchar = true) ORDER BY municipality_id, area_id;

LOAD INTO 's3://vent-data/serve/city_zone_roads.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, CAST(road_id AS INT) AS road_id, zone, nullif(road, '') AS road, CAST(lon1 AS DOUBLE) AS lon1, CAST(lat1 AS DOUBLE) AS lat1, CAST(lon2 AS DOUBLE) AS lon2, CAST(lat2 AS DOUBLE) AS lat2, now() AS fetched_at
FROM '${dir}/zone_roads.csv' WITH (all_varchar = true) ORDER BY municipality_id, road_id;

LOAD INTO 's3://vent-data/serve/city_fees.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, CAST(year AS INT) AS year, fee, applies_to, nullif(fee_zone, '') AS fee_zone, paid, CAST(ufesp AS DOUBLE) AS ufesp, per_m2 = '1' AS per_m2,
       CAST(round(CAST(ufesp AS DOUBLE) * CAST(ufesp_brl AS DOUBLE), 2) AS DOUBLE) AS brl, CAST(round(CAST(nullif(max_ufesp, '') AS DOUBLE) * CAST(ufesp_brl AS DOUBLE), 2) AS DOUBLE) AS max_brl,
       CAST(round(CAST(nullif(min_ufesp, '') AS DOUBLE) * CAST(ufesp_brl AS DOUBLE), 2) AS DOUBLE) AS min_brl, law, now() AS fetched_at
FROM '${dir}/fees.csv' WITH (all_varchar = true) ORDER BY municipality_id, year, fee;

LOAD INTO 's3://vent-data/serve/city_tax_breaks.parquet' REPLACE AS
SELECT CAST(municipality_id AS INT) AS municipality_id, program, who, tax, break AS relief, CAST(nullif(years, '') AS INT) AS years, nullif(condition, '') AS condition, law, now() AS fetched_at
FROM '${dir}/tax_breaks.csv' WITH (all_varchar = true) ORDER BY municipality_id, who, tax;
