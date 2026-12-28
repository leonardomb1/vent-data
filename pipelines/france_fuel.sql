-- What fuel costs in France, from the prices stations must report to the State:
--   france_fuel_prices   what each station charges now for each fuel
--   france_fuel_history  each department's average by month and fuel since 2007
-- Gazole is diesel, SP95 and SP98 petrol, E10 petrol with 10% ethanol, E85 with up
-- to 85%, GPLc LPG. The source names no brand. The history averages each station's
-- month, then the stations, so one that changes its price daily weighs as much as
-- one that does not. Euros a litre. Downloaded first (windmill/fetch/
-- france_fuel.ts). Licence Ouverte, Ministry of the Economy.

-- The folder of the files, and the years to put in the history.
PARAM dir STRING;
PARAM years STRING;

LOAD INTO 's3://vent-data/serve/france_fuel_prices.parquet' REPLACE AS
SELECT CAST(n.station AS BIGINT) AS station_id, n.fuel, CAST(n.price AS DOUBLE) AS eur_litre, CAST(n.updated AS TIMESTAMP) AS updated, n.address, n.city, n.postal_code, CASE WHEN n.postal_code LIKE '97%' THEN substr(n.postal_code, 1, 3) ELSE substr(n.postal_code, 1, 2) END AS department,
       n.road = 'A' AS motorway, n.open_24h = 'true' AS open_24h, TRY_CAST(n.latitude AS DOUBLE) / 100000 AS latitude, TRY_CAST(n.longitude AS DOUBLE) / 100000 AS longitude, now() AS fetched_at
FROM (SELECT * FROM '${dir}/now.csv' WITH (format = 'csv', all_varchar = true)) n
ORDER BY department, fuel, eur_litre;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/france_fuel/${y}.parquet' REPLACE AS
  WITH p AS (
    SELECT station, fuel, CASE WHEN postal_code LIKE '97%' THEN substr(postal_code, 1, 3) ELSE substr(postal_code, 1, 2) END AS department, CAST(substr(updated, 1, 7) || '-01' AS DATE) AS month, CASE WHEN CAST(price AS DOUBLE) > 20 THEN CAST(price AS DOUBLE) / 1000 ELSE CAST(price AS DOUBLE) END AS price
    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', all_varchar = true)) r WHERE TRY_CAST(price AS DOUBLE) > 0
  )
  SELECT month, department, fuel, avg(price) AS eur_litre, count(*) AS stations, now() AS fetched_at
  FROM (SELECT station, fuel, department, month, avg(price) AS price FROM p WHERE price BETWEEN 0.3 AND 4 GROUP BY station, fuel, department, month) m
  GROUP BY month, department, fuel;
END FOR;

LOAD INTO 's3://vent-data/serve/france_fuel_history.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/france_fuel/' ORDER BY fuel, department, month;
