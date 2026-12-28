-- Germany's power hour by hour since 2015: what its network uses and what makes it
-- (the regulator's SMARD):
--   germany_power  megawatts in each hour, which starts at time_utc
-- used_mw is what the public network carries: what factories make for themselves
-- and what homes use of their own panels is not in it. Nuclear ended in April 2023.
-- Power's wholesale prices are left out, as their licence is not settled. Kept a
-- week a file; downloaded first (windmill/fetch/germany_power.ts). CC BY 4.0,
-- Bundesnetzagentur | SMARD.de.

-- The folder of the downloaded weeks, and their first days.
PARAM dir STRING;
PARAM weeks STRING;

FOR EACH ROW OF (SELECT w FROM (SELECT $weeks AS all_weeks FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_weeks, ',')) AS w) AS (w)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/germany_power/${w}.parquet' REPLACE AS
  SELECT CAST(r.time_utc AS TIMESTAMP) AS time_utc, TRY_CAST(NULLIF(r.used_mw, '') AS DOUBLE) AS used_mw, TRY_CAST(NULLIF(r.brown_coal_mw, '') AS DOUBLE) AS brown_coal_mw, TRY_CAST(NULLIF(r.nuclear_mw, '') AS DOUBLE) AS nuclear_mw, TRY_CAST(NULLIF(r.offshore_wind_mw, '') AS DOUBLE) AS offshore_wind_mw, TRY_CAST(NULLIF(r.hydro_mw, '') AS DOUBLE) AS hydro_mw, TRY_CAST(NULLIF(r.other_fossil_mw, '') AS DOUBLE) AS other_fossil_mw, TRY_CAST(NULLIF(r.other_renewable_mw, '') AS DOUBLE) AS other_renewable_mw, TRY_CAST(NULLIF(r.biomass_mw, '') AS DOUBLE) AS biomass_mw, TRY_CAST(NULLIF(r.onshore_wind_mw, '') AS DOUBLE) AS onshore_wind_mw, TRY_CAST(NULLIF(r.solar_mw, '') AS DOUBLE) AS solar_mw, TRY_CAST(NULLIF(r.hard_coal_mw, '') AS DOUBLE) AS hard_coal_mw, TRY_CAST(NULLIF(r.pumped_storage_mw, '') AS DOUBLE) AS pumped_storage_mw, TRY_CAST(NULLIF(r.gas_mw, '') AS DOUBLE) AS gas_mw, TRY_CAST(NULLIF(r.pumping_mw, '') AS DOUBLE) AS pumping_mw, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${w}.csv' WITH (format = 'csv', all_varchar = true)) r;
END FOR;

LOAD INTO 's3://vent-data/serve/germany_power.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/germany_power/' ORDER BY time_utc;
