-- Trade in goods between every two countries of the world, year by year, from
-- CEPII's BACI, which reconciles what the seller and the buyer each declared to the
-- UN:
--   world_trade            exporter, importer and product (6 digits of the 2017
--                          list): dollars and tonnes, since 2017; one file a year
--   world_trade_products   each country's exports and imports by product group (4
--                          digits of the 1992 list) since 1995, all partners added
--   world_trade_pairs      what each country sold each other since 1995, all goods
--   world_trade_codes      what each 6-digit code of the 2017 list is
--   world_trade_country_names  each country's code; `Other Asia` (S19) is mostly
--                          Taiwan
-- The product lists change with the years, so a group may not be the same in the
-- two. Values are FOB, in dollars of the time (BACI prints thousands). It ends some
-- two years back: trade_monthly and us_trade_monthly are fresher for Brazil and the
-- US. A new version comes each January and revises every year. The files are
-- downloaded first (windmill/fetch/world_trade.ts). CEPII, Etalab open licence 2.0;
-- cite Gaulier and Zignago (2010).

-- The folder of the downloaded files, BACI's version and its last year.
PARAM dir STRING;
PARAM version STRING;
PARAM last_year INT;

LOAD INTO 's3://vent-data/serve/world_trade_country_names.parquet' REPLACE AS
SELECT CAST(c.country_code AS INT) AS country_code, trim(c.country_name) AS country, CASE WHEN c.country_code = '516' THEN 'NA' ELSE NULLIF(trim(c.country_iso2), '') END AS iso2, trim(c.country_iso3) AS iso3, now() AS fetched_at
FROM (SELECT * FROM '${dir}/HS17.zip :: country_codes_V${version}.csv' WITH (format = 'csv', all_varchar = true)) c
ORDER BY country_code;

LOAD INTO 's3://vent-data/serve/world_trade_codes.parquet' REPLACE AS
SELECT c.code AS hs6, c.description AS name, now() AS fetched_at
FROM (SELECT * FROM '${dir}/HS17.zip :: product_codes_HS17_V${version}.csv' WITH (format = 'csv', all_varchar = true)) c
ORDER BY hs6;

FOR EACH ROW OF (SELECT CAST(2017 + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - 2016 AS INT))) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/world_trade/${y}.parquet' REPLACE AS
  SELECT CAST(b.t AS INT) AS year, b.k AS hs6, e.iso3 AS exporter, i.iso3 AS importer,
         CAST(trim(b.v) AS DOUBLE) * 1000 AS usd, TRY_CAST(trim(b.q) AS DOUBLE) AS tonnes, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/HS17.zip :: BACI_HS17_Y${y}_V${version}.csv' WITH (format = 'csv', all_varchar = true)) b
  LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' e ON e.country_code = CAST(b.i AS INT)
  LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' i ON i.country_code = CAST(b.j AS INT)
  ORDER BY hs6, exporter, importer;
END FOR;

FOR EACH ROW OF (SELECT CAST(1995 + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - 1994 AS INT))) AS (y)
  SEQUENTIAL
  LOAD INTO '${dir}/groups/${y}.parquet' REPLACE AS
  SELECT CAST(b.t AS INT) AS year, substr(b.k, 1, 4) AS hs4, CAST(b.i AS INT) AS i, CAST(b.j AS INT) AS j,
         sum(CAST(trim(b.v) AS DOUBLE)) * 1000 AS usd, sum(TRY_CAST(trim(b.q) AS DOUBLE)) AS tonnes
  FROM (SELECT * FROM '${dir}/HS92.zip :: BACI_HS92_Y${y}_V${version}.csv' WITH (format = 'csv', all_varchar = true)) b
  GROUP BY CAST(b.t AS INT), substr(b.k, 1, 4), CAST(b.i AS INT), CAST(b.j AS INT);
END FOR;

LOAD INTO 's3://vent-data/serve/world_trade_products.parquet' REPLACE AS
SELECT g.hs4, g.flow, c.iso3 AS country, g.year, g.usd, g.tonnes, now() AS fetched_at
FROM (
  SELECT hs4, 'export' AS flow, i AS code, year, sum(usd) AS usd, sum(tonnes) AS tonnes FROM '${dir}/groups/' GROUP BY hs4, i, year
  UNION ALL
  SELECT hs4, 'import', j, year, sum(usd), sum(tonnes) FROM '${dir}/groups/' GROUP BY hs4, j, year
) g
LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' c ON c.country_code = g.code
ORDER BY hs4, flow, country, year;

LOAD INTO 's3://vent-data/serve/world_trade_pairs.parquet' REPLACE AS
SELECT e.iso3 AS exporter, i.iso3 AS importer, g.year, g.usd, now() AS fetched_at
FROM (SELECT i, j, year, sum(usd) AS usd FROM '${dir}/groups/' GROUP BY i, j, year) g
LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' e ON e.country_code = g.i
LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' i ON i.country_code = g.j
ORDER BY exporter, importer, year;
