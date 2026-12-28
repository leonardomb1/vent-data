-- Eurostat's figures of Europe's countries and regions, comparable between them:
-- prices, jobs, GDP, incomes, wages, people, house and energy prices, industry,
-- shops, bankruptcies, public debt, tourism, cars, crime:
--   eurostat_data    the values, a file a dataset
--   eurostat_series  what each series of a dataset measures, in words
--   eurostat_places  countries, their regions (NUTS) and the groups of countries
-- A series is its dataset's codes joined by dots (M.I15.CP01: monthly, 2015 = 100,
-- food). Only EU, EFTA (Norway, Switzerland, Iceland, Liechtenstein) and candidate
-- countries are here: Eurostat lets nobody sell the others' figures. The datasets
-- are listed, downloaded and turned into rows by windmill/fetch/eurostat.ts, whole,
-- so all is replaced. Reuse with the source credited and changes stated.

-- The folder of the downloaded files.
PARAM dir STRING;
-- The datasets, comma-separated.
PARAM tables STRING;

FOR EACH ROW OF (SELECT t FROM (SELECT $tables AS all_tables FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_tables, ',')) AS t) AS (t)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/eurostat_data/${t}.parquet' REPLACE AS
  SELECT $t AS dataset, d.series, d.geo, d.period,
         CAST(CASE WHEN d.period LIKE '%-Q%' THEN substr(d.period, 1, 4) || CASE substr(d.period, 7, 1) WHEN '1' THEN '-01-01' WHEN '2' THEN '-04-01' WHEN '3' THEN '-07-01' ELSE '-10-01' END
                   WHEN d.period LIKE '%-S%' THEN substr(d.period, 1, 4) || CASE substr(d.period, 7, 1) WHEN '1' THEN '-01-01' ELSE '-07-01' END
                   WHEN length(d.period) = 7 THEN d.period || '-01'
                   ELSE d.period || '-01-01' END AS DATE) AS date,
         CAST(d.value AS DOUBLE) AS value, NULLIF(d.flag, '') AS flag, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${t}.csv' WITH (format = 'csv', all_varchar = true)) d
  ORDER BY series, geo, date;
END FOR;

LOAD INTO 's3://vent-data/serve/eurostat_series.parquet' REPLACE AS
SELECT s.dataset, trim(s.dataset_title) AS dataset_title, s.series, s.name, CAST(s.updated AS DATE) AS updated, now() AS fetched_at
FROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', all_varchar = true)) s
ORDER BY dataset, series;

LOAD INTO 's3://vent-data/serve/eurostat_places.parquet' REPLACE AS
SELECT p.geo, p.name, CASE WHEN p.geo IN ('EU', 'EA', 'EU27_2020', 'EEA', 'EFTA') OR regexp_matches(p.geo, '^EA[0-9]') THEN 'group' WHEN length(p.geo) = 2 THEN 'country' WHEN length(p.geo) = 3 THEN 'large region' WHEN length(p.geo) = 4 THEN 'region' ELSE 'small region' END AS level,
       CASE WHEN p.geo IN ('EU', 'EA', 'EU27_2020', 'EEA', 'EFTA') OR regexp_matches(p.geo, '^EA[0-9]') THEN NULL ELSE substr(p.geo, 1, 2) END AS country, now() AS fetched_at
FROM (SELECT * FROM '${dir}/places.csv' WITH (format = 'csv', all_varchar = true)) p
ORDER BY geo;
