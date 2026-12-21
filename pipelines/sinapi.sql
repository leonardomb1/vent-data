-- SINAPI: what a square metre costs to build in each state and the country, each
-- month, in reais, and its materials and labour parts (IBGE, SIDRA table 2296).
-- Merged by month and state. The projects priced are those of the state capitals.

-- Months to refetch; 500 fetches the whole series, from 1986.
PARAM months INT DEFAULT 6;

LOAD INTO 's3://vent-data/lake/sinapi/' WITH (format = 'delta') UPSERT ON (month, state_id) AS
SELECT CAST(strptime(D2C || '01', '%Y%m%d') AS DATE) AS month,
       CAST(D1C AS INT) AS state_id,
       any_value(D1N) AS state,
       max(CASE WHEN D3C = '48' THEN try_cast(V AS DECIMAL(12, 2)) END) AS cost_m2_brl,
       max(CASE WHEN D3C = '2119' THEN try_cast(V AS DECIMAL(12, 2)) END) AS materials_m2_brl,
       max(CASE WHEN D3C = '2120' THEN try_cast(V AS DECIMAL(12, 2)) END) AS labour_m2_brl,
       now() AS fetched_at
FROM 'https://servicodados.ibge.gov.br/api/v3/agregados/2296/periodos/-${months}/variaveis/48%7C2119%7C2120?localidades=N1%5Ball%5D%7CN3%5Ball%5D&view=flat' WITH (format = 'json')
WHERE NC IN ('1', '3')
GROUP BY D2C, D1C;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/sinapi.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/sinapi/' ORDER BY state_id, month;
