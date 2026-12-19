-- Brazil's national holidays (BrasilAPI), this year and the next, merged by date
-- and name.

LET this_year = strftime(current_date, '%Y');
LET next_year = strftime(current_date + INTERVAL 1 YEAR, '%Y');

LOAD INTO 's3://vent-data/lake/holidays/' WITH (format = 'delta') UPSERT ON (date, name) AS
SELECT CAST(date AS DATE) AS date, name, type, now() AS fetched_at
FROM 'https://brasilapi.com.br/api/feriados/v1/${this_year}' WITH (format = 'json')
UNION ALL
SELECT CAST(date AS DATE), name, type, now()
FROM 'https://brasilapi.com.br/api/feriados/v1/${next_year}' WITH (format = 'json');

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/holidays.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/holidays/';
