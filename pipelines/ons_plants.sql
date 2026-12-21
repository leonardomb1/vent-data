-- ONS, the national grid operator, by power plant:
--   ons_plant_hours     each plant's output every hour since 2000, one serving
--                       file a year
--   ons_plant_days      the same by day
--   ons_generators      every generating unit: its plant, fuel, owner, capacity
--   ons_power_cost      marginal cost of power (CMO) each half hour since 2020
--   ons_foreign_exchange  power traded with Argentina, Uruguay and Paraguay
-- ONS keeps one file a year until 2021 and one a month since; the last `months`
-- are merged each run, since ONS revises what it published. Numbers are text in
-- some files and empty where nothing was measured, which reads as NULL. A plant
-- goes by its ONS id, or by its name where it has none (groups of small plants,
-- whose figures are ONS's forecasts and not measurements: `forecast`). Times are
-- Brasília's. ONS open data is CC BY.

-- Months back to refetch, the current one included.
PARAM months INT DEFAULT 2;
-- A whole year to load instead (2000 on); 0 for the last months.
PARAM year INT DEFAULT 0;

FOR EACH ROW OF (
  SELECT strftime(current_date - INTERVAL (range) MONTH, '%Y_%m') AS period FROM RANGE($months) WHERE $year = 0
  UNION ALL SELECT CAST($year AS VARCHAR) FROM RANGE(1) WHERE $year BETWEEN 2000 AND 2021
  UNION ALL SELECT CAST($year AS VARCHAR) || '_' || lpad(CAST(range + 1 AS VARCHAR), 2, '0') FROM RANGE(12)
  WHERE $year > 2021 AND make_date($year, range + 1, 1) <= current_date
) AS (period)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/ons_plant_hours/' WITH (format = 'delta', partition_by = 'year', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (year, plant_id, time) AS
  SELECT CAST(strftime(g.din_instante, '%Y') AS INT) AS year,
         COALESCE(NULLIF(trim(g.id_ons), ''), trim(g.nom_usina)) AS plant_id,
         CAST(g.din_instante AS TIMESTAMP) AS time,
         trim(g.nom_usina) AS plant,
         trim(g.id_subsistema) AS subsystem,
         trim(g.id_estado) AS uf,
         CASE trim(g.nom_tipousina)
           WHEN 'HIDROELÉTRICA' THEN 'hydro' WHEN 'EOLIELÉTRICA' THEN 'wind'
           WHEN 'FOTOVOLTAICA' THEN 'solar' WHEN 'NUCLEAR' THEN 'nuclear'
           WHEN 'TÉRMICA' THEN 'thermal' ELSE trim(g.nom_tipousina) END AS source,
         trim(g.nom_tipocombustivel) AS fuel,
         trim(g.cod_modalidadeoperacao) LIKE 'Pequenas%' AS forecast,
         NULLIF(NULLIF(trim(g.ceg), ''), '-') AS aneel_code,
         CAST(NULLIF(trim(CAST(g.val_geracao AS VARCHAR)), '') AS DOUBLE) AS output_mw,
         now() AS fetched_at
  FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/GERACAO_USINA-2_${period}.parquet' g;
END FOR;

-- The years those periods fall in: each is rewritten, sorted by plant, so one
-- plant's year is in one row group, and its days are counted again.
FOR EACH ROW OF (
  SELECT DISTINCT strftime(current_date - INTERVAL (range) MONTH, '%Y') AS y FROM RANGE($months) WHERE $year = 0
  UNION ALL SELECT CAST($year AS VARCHAR) FROM RANGE(1) WHERE $year > 0
) AS (y)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/serve/ons_plant_hours/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/ons_plant_hours/' WHERE year = CAST($y AS INT) ORDER BY plant_id, time;
  LOAD INTO 's3://vent-data/lake/ons_plant_days/' WITH (format = 'delta', partition_by = 'year', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (year, plant_id, date) AS
  SELECT year, plant_id, CAST(time AS DATE) AS date,
         max(plant) AS plant, max(subsystem) AS subsystem, max(uf) AS uf, max(source) AS source, max(fuel) AS fuel,
         bool_or(forecast) AS forecast, max(aneel_code) AS aneel_code,
         sum(output_mw) AS energy_mwh, max(output_mw) AS peak_mw, count(output_mw) AS hours,
         max(fetched_at) AS fetched_at
  FROM 's3://vent-data/serve/ons_plant_hours/${y}.parquet'
  GROUP BY year, plant_id, CAST(time AS DATE);
END FOR;

LOAD INTO 's3://vent-data/serve/ons_plant_days.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ons_plant_days/' ORDER BY plant_id, date;

LOAD INTO 's3://vent-data/lake/ons_generators/' WITH (format = 'delta') REPLACE AS
SELECT trim(cod_equipamento) AS unit_id,
       trim(nom_usina) AS plant,
       NULLIF(trim(ceg), '-') AS aneel_code,
       trim(id_subsistema) AS subsystem,
       trim(id_estado) AS uf,
       CASE trim(nom_tipousina)
         WHEN 'HIDROELÉTRICA' THEN 'hydro' WHEN 'EOLIELÉTRICA' THEN 'wind'
         WHEN 'FOTOVOLTAICA' THEN 'solar' WHEN 'NUCLEAR' THEN 'nuclear'
         WHEN 'TÉRMICA' THEN 'thermal' ELSE trim(nom_tipousina) END AS source,
       trim(nom_combustivel) AS fuel,
       trim(nom_agenteproprietario) AS owner,
       trim(nom_agenteoperador) AS operator,
       trim(nom_modalidadeoperacao) AS mode,
       CAST(NULLIF(trim(dat_entradaoperacao), '') AS DATE) AS started_on,
       CAST(NULLIF(trim(dat_desativacao), '') AS DATE) AS retired_on,
       val_potenciaefetiva AS capacity_mw,
       now() AS fetched_at
FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/capacidade-geracao/CAPACIDADE_GERACAO.parquet';
LOAD INTO 's3://vent-data/serve/ons_generators.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ons_generators/' ORDER BY plant, unit_id;

LET y = CAST(CASE WHEN $year = 0 THEN CAST(strftime(current_date, '%Y') AS INT) ELSE $year END AS VARCHAR);

FOR EACH ROW OF (SELECT $y AS period FROM RANGE(1) WHERE CAST($y AS INT) >= 2020) AS (period)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/ons_power_cost/' WITH (format = 'delta') UPSERT ON (subsystem, time) AS
  SELECT trim(id_subsistema) AS subsystem,
         CAST(din_instante AS TIMESTAMP) AS time,
         CAST(NULLIF(trim(CAST(val_cmo AS VARCHAR)), '') AS DOUBLE) AS cost_brl_mwh,
         now() AS fetched_at
  FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/cmo_tm/CMO_SEMIHORARIO_${period}.parquet';
END FOR;
LOAD INTO 's3://vent-data/serve/ons_power_cost.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ons_power_cost/' ORDER BY time, subsystem;

LOAD INTO 's3://vent-data/lake/ons_foreign_exchange/' WITH (format = 'delta') UPSERT ON (country, time) AS
SELECT CASE upper(trim(nom_paisdestino)) WHEN 'ARGENTINA' THEN 'Argentina' WHEN 'URUGUAI' THEN 'Uruguay' WHEN 'PARAGUAI' THEN 'Paraguay' ELSE trim(nom_paisdestino) END AS country,
       CAST(din_instante AS TIMESTAMP) AS time,
       CAST(NULLIF(trim(val_intercambiomwmed), '') AS DOUBLE) AS export_mw,
       now() AS fetched_at
FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/intercambio_internacional_ho/INTERCAMBIO_INTERNACIONAL_${y}.csv' WITH (delimiter = ';', all_varchar = true);
LOAD INTO 's3://vent-data/serve/ons_foreign_exchange.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ons_foreign_exchange/' ORDER BY time, country;
