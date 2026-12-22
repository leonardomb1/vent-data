-- What Brazil and the US charge on imports, by product, as of the last run:
--   br_import_tariffs     each NCM code: Mercosur's common tariff (TEC) and what
--                         Brazil applies, in % of the goods' value
--   br_tariff_exceptions  the lists that change it for a time, a quota or one kind
--                         of good ("Ex") under a code
--   us_import_tariffs     each US code (HTS): the general rate, the one of countries
--                         with an agreement (`special`) and of the few without
--                         normal relations (`other`), as printed
-- `in_force_pct` is the rate of a list that covers the whole code today with no
-- quota, else the applied one, else the common one. Agreements (Mercosur's own
-- members pay nothing) and taxes on top (IPI, PIS, Cofins, ICMS) are not here. In
-- the US the duties added since 2018 are lines of chapter 99 (`added_duty`), for
-- countries and goods their text names; `marked_ended` is what the schedule itself
-- says, and it does not say it of every duty that ended or was struck down, so what
-- was really paid is in us_trade_monthly. The files are made first by
-- windmill/fetch/import_tariffs.ts. Brazilian federal open data (Gecex, Resolução
-- 272/2021 as amended); US government work, public domain (USITC).

-- The folder of the prepared files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/br_tariff_exceptions/' WITH (format = 'delta') REPLACE AS
WITH x AS (
  SELECT 'shortage' AS list, A AS ncm, B AS ex, C AS name, D AS rate, E AS quota, F AS quota_unit, G AS act, J AS from_day, K AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo IV - Desabastecimento', header = false))
  UNION ALL SELECT 'exceptions to the common tariff (LETEC)' AS list, A AS ncm, B AS ex, D AS name, C AS rate, E AS quota, F AS quota_unit, I AS act, G AS from_day, H AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo V - LETEC', header = false))
  UNION ALL SELECT 'computing, telecom and capital goods (LEBITBK)' AS list, A AS ncm, B AS ex, C AS name, D AS rate, E AS quota, F AS quota_unit, G AS act, H AS from_day, I AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo VI - LEBITBK', header = false))
  UNION ALL SELECT 'WTO commitments' AS list, A AS ncm, B AS ex, D AS name, C AS rate, E AS quota, F AS quota_unit, H AS act, I AS from_day, CAST(NULL AS VARCHAR) AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo VIII - Concessões OMC', header = false))
  UNION ALL SELECT 'raised for trade imbalance (DCC)' AS list, A AS ncm, B AS ex, D AS name, C AS rate, E AS quota, F AS quota_unit, I AS act, G AS from_day, H AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo IX - DCC', header = false))
  UNION ALL SELECT 'cars and parts (ACE-14)' AS list, A AS ncm, B AS ex, D AS name, C AS rate, E AS quota, F AS quota_unit, I AS act, G AS from_day, H AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo X - Automotivos ACE-14', header = false))
  UNION ALL SELECT 'temporary exceptions (LETEC +)' AS list, A AS ncm, B AS ex, D AS name, C AS rate, E AS quota, F AS quota_unit, I AS act, G AS from_day, H AS to_day FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo XI - LETEC +', header = false))
)
SELECT translate(trim(ncm), '.', '') AS ncm, list, NULLIF(NULLIF(trim(ex), '-'), '') AS ex, trim(regexp_replace(name, '^[- ]+', '')) AS name,
       CAST(replace(trim(rate), ',', '.') AS DOUBLE) AS rate_pct,
       NULLIF(NULLIF(trim(quota), '-'), '') AS quota, NULLIF(NULLIF(trim(quota_unit), '-'), '') AS quota_unit,
       COALESCE(TRY_CAST(from_day AS DATE), CAST(try_strptime(from_day, '%d/%m/%Y') AS DATE)) AS from_date, COALESCE(TRY_CAST(to_day AS DATE), CAST(try_strptime(to_day, '%d/%m/%Y') AS DATE)) AS to_date, trim(act) AS act, now() AS fetched_at
FROM x WHERE regexp_matches(trim(ncm), '^[0-9]{4}[.][0-9]{2}[.][0-9]{2}$');
LOAD INTO 's3://vent-data/serve/br_tariff_exceptions.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/br_tariff_exceptions/' ORDER BY ncm, list, ex, from_date;

LOAD INTO 's3://vent-data/lake/br_import_tariffs/' WITH (format = 'delta') REPLACE AS
WITH t AS (
  SELECT translate(trim(A), '.', '') AS ncm, trim(regexp_replace(B, '^[- ]+', '')) AS name,
         CAST(replace(regexp_replace(trim(C), '(BK|BIT)$', ''), ',', '.') AS DOUBLE) AS common_pct,
         CASE WHEN C LIKE '%BK' THEN 'capital goods' WHEN C LIKE '%BIT' THEN 'computing and telecom' END AS kind
  FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo I - TEC', header = false)) WHERE regexp_matches(trim(A), '^[0-9]{4}[.][0-9]{2}[.][0-9]{2}$')
),
a AS (
  SELECT translate(trim(A), '.', '') AS ncm, CAST(replace(trim(F), ',', '.') AS DOUBLE) AS applied_pct
  FROM (SELECT * FROM '${dir}/brazil.xlsx' WITH (format = 'xlsx', sheet = 'Anexo II - Diferentes da TEC', header = false)) WHERE regexp_matches(trim(A), '^[0-9]{4}[.][0-9]{2}[.][0-9]{2}$')
),
e AS (
  SELECT ncm, rate_pct, list FROM 's3://vent-data/lake/br_tariff_exceptions/'
  WHERE ex IS NULL AND quota IS NULL AND COALESCE(from_date, DATE '1900-01-01') <= current_date AND COALESCE(to_date, DATE '2999-12-31') >= current_date
  QUALIFY row_number() OVER (PARTITION BY ncm ORDER BY from_date DESC NULLS LAST, list) = 1
),
k AS (SELECT ncm, count(*) AS n FROM 's3://vent-data/lake/br_tariff_exceptions/' GROUP BY ncm)
SELECT t.ncm, t.name, t.kind, t.common_pct, a.applied_pct, COALESCE(e.rate_pct, a.applied_pct, t.common_pct) AS in_force_pct,
       CASE WHEN e.ncm IS NOT NULL THEN e.list WHEN a.applied_pct IS NOT NULL THEN 'applied by Brazil' ELSE 'common tariff' END AS in_force_from,
       COALESCE(k.n, 0) AS exceptions, now() AS fetched_at
FROM t LEFT JOIN a ON a.ncm = t.ncm LEFT JOIN e ON e.ncm = t.ncm LEFT JOIN k ON k.ncm = t.ncm;
LOAD INTO 's3://vent-data/serve/br_import_tariffs.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/br_import_tariffs/' ORDER BY ncm;

LOAD INTO 's3://vent-data/lake/us_import_tariffs/' WITH (format = 'delta') REPLACE AS
SELECT u.code, CAST(u.digits AS INT) AS digits, u.name, NULLIF(u.units, '') AS units, NULLIF(u.general, '') AS general, NULLIF(u.special, '') AS special, NULLIF(u.other, '') AS other,
       CASE WHEN lower(u.general) = 'free' THEN 0.0 WHEN regexp_matches(u.general, '^[0-9.]+ ?%$') THEN CAST(trim(replace(u.general, '%', '')) AS DOUBLE) END AS general_pct,
       u.code LIKE '99%' AS added_duty,
       CASE WHEN u.code LIKE '99%' THEN CAST(NULLIF(regexp_extract(u.general, '[+] *([0-9.]+) *%', 1), '') AS DOUBLE) END AS added_pct,
       regexp_matches(lower(u.name), '(provision (was )?(terminated|suspended)|have expired|has expired)') AS marked_ended, now() AS fetched_at
FROM (SELECT * FROM '${dir}/us.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) u;
LOAD INTO 's3://vent-data/serve/us_import_tariffs.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_import_tariffs/' ORDER BY code;
