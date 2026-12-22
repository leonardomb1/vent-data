-- EU countries' trade in goods with the rest of the world, month by month since
-- 2018, from Eurostat's Comext:
--   eu_trade            each EU country's imports from and exports to each country
--                       outside the EU by product (6 digits): euros and kg; one
--                       file a year
--   eu_trade_countries  the same by month and country alone, all years, from
--                       Eurostat's own totals: some 0.1% above the products', as
--                       they hold what is secret
-- A code ending in letters (84XXXX) is trade whose product is kept secret; its
-- partner may be too (QX and the like). Imports are valued as they reach the EU
-- (CIF), exports as they leave (FOB). Goods for another EU country count where they
-- enter, so the Netherlands and Belgium look larger than what they use. Trade
-- within the EU is not here: world_trade has it by year. The months are downloaded
-- first (windmill/fetch/eu_trade.ts). Eurostat, reuse with the source credited.

-- The folder of the unpacked files and their months, comma-separated.
PARAM dir STRING;
PARAM months STRING;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/eu_trade/${ym}.parquet' REPLACE AS
  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month,
         CASE c.FLOW WHEN '1' THEN 'import' ELSE 'export' END AS flow, c.REPORTER AS eu_country, c.PARTNER AS country, CASE WHEN c.PRODUCT_NC = 'TOTAL' THEN 'TOTAL' ELSE substr(c.PRODUCT_NC, 1, 6) END AS hs6,
         sum(CAST(c.VALUE_EUR AS DOUBLE)) AS eur, sum(CAST(c.QUANTITY_KG AS DOUBLE)) AS kg, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${ym}.csv' WITH (format = 'csv', all_varchar = true)) c
  WHERE c.TRADE_TYPE = 'E'
  GROUP BY c.FLOW, c.REPORTER, c.PARTNER, CASE WHEN c.PRODUCT_NC = 'TOTAL' THEN 'TOTAL' ELSE substr(c.PRODUCT_NC, 1, 6) END;
END FOR;

FOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/eu_trade/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/eu_trade/' WHERE year = CAST($y AS INT) AND hs6 <> 'TOTAL' ORDER BY country, flow, hs6, month, eu_country;
END FOR;

LOAD INTO 's3://vent-data/serve/eu_trade_countries.parquet' REPLACE AS
SELECT country, flow, eu_country, month, eur, kg, fetched_at
FROM 's3://vent-data/lake/eu_trade/'
WHERE hs6 = 'TOTAL'
ORDER BY country, flow, eu_country, month;
