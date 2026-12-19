-- INPE fire hotspots across Brazil detected on one day (yesterday by default,
-- UTC), merged by hotspot id. Numbers are read as fires_month.sql reads them
-- (text, empty as NULL, through DOUBLE). Data from INPE's Programa Queimadas.

-- The day, as YYYYMMDD; empty for yesterday.
PARAM day STRING DEFAULT '';

LET d = CASE WHEN $day = '' THEN strftime(current_date - INTERVAL 1 DAY, '%Y%m%d') ELSE $day END;

LOAD INTO 's3://vent-data/lake/fires/' WITH (format = 'delta') UPSERT ON (id) AS
SELECT id,
       CAST(data_hora_gmt AS TIMESTAMP) AS time,
       CAST(trim(CAST(lat AS VARCHAR)) AS DOUBLE) AS lat,
       CAST(trim(CAST(lon AS VARCHAR)) AS DOUBLE) AS lon,
       satelite AS satellite,
       municipio AS municipality,
       estado AS state,
       bioma AS biome,
       CAST(CAST(NULLIF(trim(CAST(numero_dias_sem_chuva AS VARCHAR)), '') AS DOUBLE) AS INT) AS days_without_rain,
       CAST(NULLIF(trim(CAST(precipitacao AS VARCHAR)), '') AS DOUBLE) AS precipitation_mm,
       CAST(NULLIF(trim(CAST(risco_fogo AS VARCHAR)), '') AS DOUBLE) AS fire_risk,
       CAST(NULLIF(trim(CAST(frp AS VARCHAR)), '') AS DOUBLE) AS frp_mw,
       now() AS fetched_at
FROM 'https://dataserver-coids.inpe.br/queimadas/queimadas/focos/csv/diario/Brasil/focos_diario_br_${d}.csv';

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/fires.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/fires/';
