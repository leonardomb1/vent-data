-- Banco Central SGS: each series bcb_series lists, its recent values merged
-- into bcb_sgs by (code, date), so a value the bank revises is replaced. A daily
-- series is refetched over `daily_days`, a monthly one over `monthly_days`;
-- larger values backfill (the bank serves at most 10 years of a daily series).
-- Every request names its end date: the API answers 304 Not Modified, with no
-- body, to a daily series asked with a start date alone.

-- Days of a daily series to refetch.
PARAM daily_days INT DEFAULT 20;
-- Days of a monthly series to refetch.
PARAM monthly_days INT DEFAULT 400;

FOR EACH ROW OF (
  SELECT CAST(code AS VARCHAR) AS code,
         strftime(current_date - INTERVAL (CASE frequency WHEN 'daily' THEN $daily_days ELSE $monthly_days END) DAY, '%d/%m/%Y') AS since,
         strftime(current_date, '%d/%m/%Y') AS until
  FROM 's3://vent-data/lake/bcb_series/'
) AS (code, since, until)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/bcb_sgs/' WITH (format = 'delta') UPSERT ON (code, date) AS
  SELECT CAST($code AS INT) AS code,
         CAST(strptime(data, '%d/%m/%Y') AS DATE) AS date,
         CAST(valor AS DECIMAL(20, 7)) AS value,
         now() AS fetched_at
  FROM 'https://api.bcb.gov.br/dados/serie/bcdata.sgs.${code}/dados?formato=json&dataInicial=${since}&dataFinal=${until}' WITH (format = 'json');
END FOR;

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/bcb_sgs.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/bcb_sgs/';
