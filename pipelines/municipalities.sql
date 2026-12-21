-- IBGE's list of every Brazilian municipality with the state and the IBGE
-- regions it belongs to. `municipality_id` is IBGE's 7-digit code, the key the
-- other municipality tables join on; `municipality_id6` is the same without its
-- check digit, as some ministries write it. Data from IBGE's localidades API.
LOAD INTO 's3://vent-data/lake/municipalities/' WITH (format = 'delta') REPLACE AS
SELECT CAST("municipio-id" AS INT) AS municipality_id,
       CAST(substr(CAST("municipio-id" AS VARCHAR), 1, 6) AS INT) AS municipality_id6,
       "municipio-nome" AS municipality,
       "UF-sigla" AS uf,
       "UF-nome" AS state,
       "regiao-nome" AS region,
       CAST("regiao-imediata-id" AS INT) AS immediate_region_id,
       "regiao-imediata-nome" AS immediate_region,
       CAST("regiao-intermediaria-id" AS INT) AS intermediate_region_id,
       "regiao-intermediaria-nome" AS intermediate_region,
       now() AS fetched_at
FROM 'https://servicodados.ibge.gov.br/api/v1/localidades/municipios?view=nivelado' WITH (format = 'json');

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/municipalities.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/municipalities/' ORDER BY municipality_id;
