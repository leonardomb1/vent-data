-- USGS Mineral Commodity Summaries: for some 90 minerals, mine and refinery
-- output, capacity and reserves by country for the last two years, and US output,
-- trade, use, stocks and prices for the last five, one edition a year. Each
-- edition is kept in a file of its own, so the figures it later revises stay
-- readable. A value may be
-- a bound or a word (`>95`, `W` withheld, `NA`, `—` zero, `E` net exporter):
-- `value` is then NULL and `value_text` holds it as printed; a figure for the
-- latest year is an estimate. The file is downloaded first
-- (windmill/fetch/usgs_minerals.ts). US government work, public domain.

-- The folder of the downloaded file, and the edition's year.
PARAM dir STRING;
PARAM edition INT;

LOAD INTO 's3://vent-data/lake/usgs_minerals/${edition}.parquet' REPLACE AS
SELECT CAST($edition AS INT) AS edition,
       trim(m."Commodity") AS mineral,
       trim(m."Country") AS country,
       lower(trim(m."Statistics")) AS measure,
       trim(m."Statistics_detail") AS detail,
       trim(m."Year") AS year,
       CASE WHEN regexp_matches(trim(m."Value"), '^-?[0-9,]*[.]?[0-9]+$') THEN CAST(replace(trim(m."Value"), ',', '') AS DOUBLE) WHEN trim(m."Value") = '—' THEN 0 END AS value,
       trim(m."Value") AS value_text,
       trim(m."Unit") AS unit,
       m."Is critical mineral 2025" = 'Yes' AS us_critical,
       trim(m."Section") AS section,
       NULLIF(trim(m."Notes"), '') AS notes,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/minerals.csv' WITH (format = 'csv', all_varchar = true)) m;

LOAD INTO 's3://vent-data/serve/usgs_minerals.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/usgs_minerals/' ORDER BY mineral, country, measure, year;
