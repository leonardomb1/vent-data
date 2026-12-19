-- CoinGecko spot prices of bitcoin, ether and solana in reais and dollars,
-- with their 24-hour change, merged by coin and CoinGecko's update time.
-- Data from CoinGecko (attribution required).

LET resp = TABLE (
  SELECT bitcoin, ethereum, solana
  FROM 'https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=brl,usd&include_24hr_change=true&include_last_updated_at=true' WITH (format = 'json')
);

LOAD INTO 's3://vent-data/lake/crypto/' WITH (format = 'delta') UPSERT ON (coin, time) AS
SELECT coin,
       to_timestamp(CAST(json_get(q, 'last_updated_at') AS DOUBLE)) AS time,
       CAST(json_get(q, 'brl') AS DOUBLE) AS brl,
       CAST(json_get(q, 'usd') AS DOUBLE) AS usd,
       CAST(json_get(q, 'brl_24h_change') AS DOUBLE) AS brl_24h_change_pct,
       CAST(json_get(q, 'usd_24h_change') AS DOUBLE) AS usd_24h_change_pct,
       now() AS fetched_at
FROM (
  SELECT 'bitcoin' AS coin, bitcoin AS q FROM resp
  UNION ALL SELECT 'ethereum', ethereum FROM resp
  UNION ALL SELECT 'solana', solana FROM resp
) c;

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/crypto.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/crypto/';
