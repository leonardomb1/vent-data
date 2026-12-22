-- US foreign trade in goods by port, month by month since 2013, from the Census
-- Bureau: airports, seaports and border crossings:
--   us_trade_ports       each month's exports and imports by port, product (6 digits)
--                        and country: dollars, and what came or went by sea and air;
--                        one file a year
--   us_trade_port_names  the ports' codes (Schedule D)
-- What is neither by sea nor by air crossed by land, pipeline or post. The files
-- are downloaded first (windmill/fetch/us_trade_ports.ts). US government work,
-- public domain.

-- The folder of the downloaded files and their months, comma-separated.
PARAM dir STRING;
PARAM months STRING;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/us_trade_ports/${ym}.parquet' REPLACE AS
  WITH t AS (
    SELECT 'export' AS flow, rec FROM lines('${dir}/ex_${ym}.zip')
    UNION ALL SELECT 'import', rec FROM lines('${dir}/im_${ym}.zip')
  )
  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, flow, substr(rec, 11, 4) AS port_code, substr(rec, 1, 6) AS hs6, substr(rec, 7, 4) AS country_code,
         CAST(substr(rec, 21, 15) AS BIGINT) AS usd, CAST(substr(rec, 66, 15) AS BIGINT) AS sea_usd, CAST(substr(rec, 81, 15) AS BIGINT) AS sea_kg, CAST(substr(rec, 36, 15) AS BIGINT) AS air_usd, CAST(substr(rec, 51, 15) AS BIGINT) AS air_kg, now() AS fetched_at
  FROM t WHERE CAST(substr(rec, 21, 15) AS BIGINT) > 0;
END FOR;

FOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/us_trade_ports/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/us_trade_ports/' WHERE year = CAST($y AS INT) ORDER BY port_code, flow, hs6, month, country_code;
END FOR;

LOAD INTO 's3://vent-data/serve/us_trade_port_names.parquet' REPLACE AS
SELECT p.port_code, p.port, now() AS fetched_at
FROM (SELECT * FROM '${dir}/ports.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) p
ORDER BY port_code;
