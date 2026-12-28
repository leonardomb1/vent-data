-- Statistics Norway's main figures, from its API: consumer prices, homes and
-- rents, people by municipality, work, pay by occupation, electricity, building
-- costs, exports of salmon and other fish:
--   norway_data    the values
--   norway_series  what each series of a dataset measures, and its unit
--   norway_places  municipalities and counties (a code), partner countries
--                  (country:) and power price areas (area:); 0 or TOTAL is all Norway
-- A series is its dataset's codes joined by colons. The datasets are listed, asked
-- for and turned into rows by windmill/fetch/norway_statistics.ts, whole, so all is
-- replaced. CC BY 4.0, Statistics Norway.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/norway_data.parquet' REPLACE AS
SELECT d.dataset, d.series, d.region, d.period, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, now() AS fetched_at
FROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', all_varchar = true)) d
WHERE NOT (d.dataset = '11342' AND d.value = '0')
ORDER BY dataset, series, region, date;

LOAD INTO 's3://vent-data/serve/norway_series.parquet' REPLACE AS
SELECT s.dataset, regexp_replace(s.dataset_title, ' [0-9]{4}[A-Z0-9]*-[0-9]{4}[A-Z0-9]*$', '') AS dataset_title, s.series, s.name, s.unit, CAST(s.updated AS DATE) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', all_varchar = true)) s
ORDER BY dataset, series;

LOAD INTO 's3://vent-data/serve/norway_places.parquet' REPLACE AS
SELECT p.region, p.name, now() AS fetched_at
FROM (SELECT * FROM '${dir}/places.csv' WITH (format = 'csv', all_varchar = true)) p
ORDER BY region;
