-- What fuel costs in Spain, from the prices every station must give the ministry:
--   spain_fuel_prices   what each station charges now for each fuel, with its brand
--   spain_fuel_history  each province's average on the 15th of each month since 2015
-- Euros a litre, a kilo for CNG, taxes included, as sent by the stations. Stations
-- that sell only to members say so. Downloaded first (windmill/fetch/
-- spain_fuel.ts). Reuse with the source and date credited and the figures
-- unaltered: Ministerio para la Transición Ecológica y el Reto Demográfico.

-- The folder of the files, when the list was made (Spain's time) and the months.
PARAM dir STRING;
PARAM at STRING;
PARAM months STRING;

LOAD INTO 's3://vent-data/serve/spain_fuel_prices.parquet' REPLACE AS
SELECT CAST(n.station AS INT) AS station_id, n.fuel, CAST(n.price AS DOUBLE) AS eur, n.brand, n.address, n.city, n.municipality, n.province, n.postal_code, n.hours, n.public <> 'R' AS open_to_all,
       TRY_CAST(n.latitude AS DOUBLE) AS latitude, TRY_CAST(n.longitude AS DOUBLE) AS longitude, CAST($at AS TIMESTAMP) AS listed_at, now() AS fetched_at
FROM (SELECT * FROM '${dir}/now.csv' WITH (format = 'csv', all_varchar = true)) n
WHERE TRY_CAST(n.price AS DOUBLE) > 0
ORDER BY province, fuel, eur;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (m)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/spain_fuel/${m}.parquet' REPLACE AS
  SELECT CAST($m || '-15' AS DATE) AS date, h.province, h.fuel, avg(CAST(h.price AS DOUBLE)) AS eur, median(CAST(h.price AS DOUBLE)) AS median_eur, count(*) AS stations, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${m}.csv' WITH (format = 'csv', all_varchar = true)) h
  WHERE CAST(h.price AS DOUBLE) BETWEEN 0.2 AND 5
  GROUP BY h.province, h.fuel;
END FOR;

LOAD INTO 's3://vent-data/serve/spain_fuel_history.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/spain_fuel/' ORDER BY fuel, province, date;
