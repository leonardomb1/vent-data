-- Central Bank property-market information: about 1,500 monthly series on home
-- and commercial lending (new loans, rates, loan-to-value, arrears, stock),
-- funding, and the homes financed (value, area, type), for the country and each
-- state. Merged by month and series. `series` is the bank's name for it without
-- the place it ends with, `uf` that place (BR for the country). Published about
-- 60 days after the month's end. Data from the Banco Central's Olinda API.

-- First month end to fetch, YYYY-MM-DD; empty refetches the last six months.
PARAM since STRING DEFAULT '';

LET first = CASE WHEN $since = '' THEN strftime(current_date - INTERVAL 180 DAY, '%Y-%m-%d') ELSE $since END;

LOAD INTO 's3://vent-data/lake/bcb_real_estate/' WITH (format = 'delta') UPSERT ON (month_end, info) AS
WITH v AS (
  SELECT Data AS d, Info AS i, Valor AS x
  FROM 'https://olinda.bcb.gov.br/olinda/servico/MercadoImobiliario/versao/v1/odata/mercadoimobiliario?%24format=json&%24filter=Data%20ge%20%27${first}%27' WITH (format = 'json', items = 'value')
), one AS (
  SELECT d, i, x FROM v QUALIFY row_number() OVER (PARTITION BY d, i ORDER BY x DESC) = 1
)
SELECT CAST(d AS DATE) AS month_end,
       i AS info,
       regexp_replace(i, '_[a-z]{2}$', '') AS series,
       upper(regexp_extract(i, '_([a-z]{2})$', 1)) AS uf,
       CAST(x AS DOUBLE) AS value,
       now() AS fetched_at
FROM one;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/bcb_real_estate.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/bcb_real_estate/' ORDER BY uf, series, month_end;
