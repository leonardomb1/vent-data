-- ANP, the national oil agency, month by month:
--   anp_production   oil, natural gas and gas liquids by state, on land and at
--                    sea, since 1997, and what became of the gas since 2000:
--                    made available, flared or lost, used by the producer
--   anp_fuel_sales   fuels sold by distributors, by state, since 1990
--   anp_trade        oil, fuels, ethanol and gas imported and exported since 2000
--   anp_refining     what each refinery took in and made, since 1990
--   anp_biofuels     ethanol by state since 2012, biodiesel by region since 2024
--                    (ANP's older biodiesel link serves the newer file)
-- Each file is whole, so each table is replaced. They are downloaded first
-- (windmill/fetch/anp_oil_gas.ts). ANP fills the months still to come with zeros:
-- a file's rows stop at its last month with a figure. Numbers use a decimal comma
-- and are read as text, with no header, so none is taken for another type.
-- Product names are ANP's; the ethanol file spells some states without accents. Brazilian federal open data.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/anp_production/' WITH (format = 'delta') REPLACE AS
WITH states (uf, state) AS (
  VALUES ('AC', 'ACRE'), ('AL', 'ALAGOAS'), ('AM', 'AMAZONAS'), ('AP', 'AMAPÁ'), ('BA', 'BAHIA'), ('CE', 'CEARÁ'), ('DF', 'DISTRITO FEDERAL'), ('ES', 'ESPÍRITO SANTO'), ('GO', 'GOIÁS'), ('MA', 'MARANHÃO'), ('MG', 'MINAS GERAIS'), ('MS', 'MATO GROSSO DO SUL'), ('MT', 'MATO GROSSO'), ('PA', 'PARÁ'), ('PB', 'PARAÍBA'), ('PE', 'PERNAMBUCO'), ('PI', 'PIAUÍ'), ('PR', 'PARANÁ'), ('RJ', 'RIO DE JANEIRO'), ('RN', 'RIO GRANDE DO NORTE'), ('RO', 'RONDÔNIA'), ('RR', 'RORAIMA'), ('RS', 'RIO GRANDE DO SUL'), ('SC', 'SANTA CATARINA'), ('SE', 'SERGIPE'), ('SP', 'SÃO PAULO'), ('TO', 'TOCANTINS')
),
  r AS (
    SELECT 'oil' AS product, 'm3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CASE column6 WHEN 'MAR' THEN 'sea' WHEN 'TERRA' THEN 'land' ELSE column6 END AS place, CAST(replace(replace(column7, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/oil.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'gas' AS product, 'thousand m3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CASE column6 WHEN 'MAR' THEN 'sea' WHEN 'TERRA' THEN 'land' ELSE column6 END AS place, CAST(replace(replace(column7, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/gas.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'ngl' AS product, 'm3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CAST(NULL AS VARCHAR) AS place, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/ngl.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'gas_available' AS product, 'thousand m3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CASE column6 WHEN 'MAR' THEN 'sea' WHEN 'TERRA' THEN 'land' ELSE column6 END AS place, CAST(replace(replace(column7, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/gas_available.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'gas_flared' AS product, 'thousand m3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CASE column6 WHEN 'MAR' THEN 'sea' WHEN 'TERRA' THEN 'land' ELSE column6 END AS place, CAST(replace(replace(column7, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/gas_flared.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'gas_own_use' AS product, 'thousand m3' AS unit, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, CASE column6 WHEN 'MAR' THEN 'sea' WHEN 'TERRA' THEN 'land' ELSE column6 END AS place, CAST(replace(replace(column7, '.', ''), ',', '.') AS DOUBLE) AS volume FROM (SELECT * FROM '${dir}/gas_own_use.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  ),
  last AS (SELECT product, max(month) AS month FROM r WHERE volume > 0 GROUP BY product)
SELECT r.month, r.product, s.uf, r.place, r.volume, r.unit, now() AS fetched_at
FROM r JOIN last l ON l.product = r.product LEFT JOIN states s ON s.state = r.state
WHERE r.month <= l.month;
LOAD INTO 's3://vent-data/serve/anp_production.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_production/' ORDER BY product, uf, place, month;

LOAD INTO 's3://vent-data/lake/anp_fuel_sales/' WITH (format = 'delta') REPLACE AS
WITH states (uf, state) AS (
  VALUES ('AC', 'ACRE'), ('AL', 'ALAGOAS'), ('AM', 'AMAZONAS'), ('AP', 'AMAPÁ'), ('BA', 'BAHIA'), ('CE', 'CEARÁ'), ('DF', 'DISTRITO FEDERAL'), ('ES', 'ESPÍRITO SANTO'), ('GO', 'GOIÁS'), ('MA', 'MARANHÃO'), ('MG', 'MINAS GERAIS'), ('MS', 'MATO GROSSO DO SUL'), ('MT', 'MATO GROSSO'), ('PA', 'PARÁ'), ('PB', 'PARAÍBA'), ('PE', 'PERNAMBUCO'), ('PI', 'PIAUÍ'), ('PR', 'PARANÁ'), ('RJ', 'RIO DE JANEIRO'), ('RN', 'RIO GRANDE DO NORTE'), ('RO', 'RONDÔNIA'), ('RR', 'RORAIMA'), ('RS', 'RIO GRANDE DO SUL'), ('SC', 'SANTA CATARINA'), ('SE', 'SERGIPE'), ('SP', 'SÃO PAULO'), ('TO', 'TOCANTINS')
),
  r AS (
    SELECT make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column4 AS state, column5 AS product, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS volume_m3 FROM (SELECT * FROM '${dir}/sales.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  )
SELECT r.month, s.uf, r.product, r.volume_m3, now() AS fetched_at
FROM r LEFT JOIN states s ON s.state = r.state
WHERE r.month <= (SELECT max(month) FROM r WHERE volume_m3 > 0);
LOAD INTO 's3://vent-data/serve/anp_fuel_sales.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_fuel_sales/' ORDER BY product, uf, month;

LOAD INTO 's3://vent-data/lake/anp_trade/' WITH (format = 'delta') REPLACE AS
WITH r AS (
  SELECT 'oil' AS kind, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS product, CASE WHEN column4 LIKE 'EXPORT%' THEN 'export' ELSE 'import' END AS flow, CAST(replace(replace(column5, '.', ''), ',', '.') AS DOUBLE) AS volume, 'm3' AS unit, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS usd FROM (SELECT * FROM '${dir}/trade_oil.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  UNION ALL
  SELECT 'fuels' AS kind, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS product, CASE WHEN column4 LIKE 'EXPORT%' THEN 'export' ELSE 'import' END AS flow, CAST(replace(replace(column5, '.', ''), ',', '.') AS DOUBLE) AS volume, 'm3' AS unit, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS usd FROM (SELECT * FROM '${dir}/trade_fuels.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  UNION ALL
  SELECT 'ethanol' AS kind, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS product, CASE WHEN column4 LIKE 'EXPORT%' THEN 'export' ELSE 'import' END AS flow, CAST(replace(replace(column5, '.', ''), ',', '.') AS DOUBLE) AS volume, 'm3' AS unit, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS usd FROM (SELECT * FROM '${dir}/trade_ethanol.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  UNION ALL
  SELECT 'gas' AS kind, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS product, CASE WHEN column4 LIKE 'EXPORT%' THEN 'export' ELSE 'import' END AS flow, CAST(replace(replace(column5, '.', ''), ',', '.') AS DOUBLE) AS volume, 'thousand m3' AS unit, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS usd FROM (SELECT * FROM '${dir}/trade_gas.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
)
SELECT month, kind, product, flow, volume, unit, usd, now() AS fetched_at
FROM r WHERE month <= (SELECT max(month) FROM r WHERE volume > 0);
LOAD INTO 's3://vent-data/serve/anp_trade.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_trade/' ORDER BY kind, product, flow, month;

LOAD INTO 's3://vent-data/lake/anp_refining/' WITH (format = 'delta') REPLACE AS
WITH states (uf, state) AS (
  VALUES ('AC', 'ACRE'), ('AL', 'ALAGOAS'), ('AM', 'AMAZONAS'), ('AP', 'AMAPÁ'), ('BA', 'BAHIA'), ('CE', 'CEARÁ'), ('DF', 'DISTRITO FEDERAL'), ('ES', 'ESPÍRITO SANTO'), ('GO', 'GOIÁS'), ('MA', 'MARANHÃO'), ('MG', 'MINAS GERAIS'), ('MS', 'MATO GROSSO DO SUL'), ('MT', 'MATO GROSSO'), ('PA', 'PARÁ'), ('PB', 'PARAÍBA'), ('PE', 'PERNAMBUCO'), ('PI', 'PIAUÍ'), ('PR', 'PARANÁ'), ('RJ', 'RIO DE JANEIRO'), ('RN', 'RIO GRANDE DO NORTE'), ('RO', 'RONDÔNIA'), ('RR', 'RORAIMA'), ('RS', 'RIO GRANDE DO SUL'), ('SC', 'SANTA CATARINA'), ('SE', 'SERGIPE'), ('SP', 'SÃO PAULO'), ('TO', 'TOCANTINS')
),
  r AS (
    SELECT 'in' AS flow, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS state, column4 AS refinery, column5 AS product, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS volume_m3 FROM (SELECT * FROM '${dir}/refinery_feed.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'out' AS flow, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS state, column4 AS refinery, column5 AS product, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS volume_m3 FROM (SELECT * FROM '${dir}/refinery_output.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  )
SELECT r.month, s.uf, r.refinery, r.flow, r.product, r.volume_m3, now() AS fetched_at
FROM r LEFT JOIN states s ON s.state = r.state
WHERE r.month <= (SELECT max(month) FROM r WHERE volume_m3 > 0);
LOAD INTO 's3://vent-data/serve/anp_refining.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_refining/' ORDER BY refinery, flow, product, month;

LOAD INTO 's3://vent-data/lake/anp_biofuels/' WITH (format = 'delta') REPLACE AS
WITH states (uf, state) AS (
  VALUES ('AC', 'ACRE'), ('AL', 'ALAGOAS'), ('AM', 'AMAZONAS'), ('AP', 'AMAPÁ'), ('BA', 'BAHIA'), ('CE', 'CEARÁ'), ('DF', 'DISTRITO FEDERAL'), ('ES', 'ESPÍRITO SANTO'), ('GO', 'GOIÁS'), ('MA', 'MARANHÃO'), ('MG', 'MINAS GERAIS'), ('MS', 'MATO GROSSO DO SUL'), ('MT', 'MATO GROSSO'), ('PA', 'PARÁ'), ('PB', 'PARAÍBA'), ('PE', 'PERNAMBUCO'), ('PI', 'PIAUÍ'), ('PR', 'PARANÁ'), ('RJ', 'RIO DE JANEIRO'), ('RN', 'RIO GRANDE DO NORTE'), ('RO', 'RONDÔNIA'), ('RR', 'RORAIMA'), ('RS', 'RIO GRANDE DO SUL'), ('SC', 'SANTA CATARINA'), ('SE', 'SERGIPE'), ('SP', 'SÃO PAULO'), ('TO', 'TOCANTINS'), ('AP', 'AMAPA'), ('DF', 'BRASILIA'), ('GO', 'GOIAS'), ('PB', 'PARAIBA'), ('PI', 'PIAUI')
),
  r AS (
    SELECT CASE column5 WHEN 'ANIDRO' THEN 'anhydrous ethanol' WHEN 'HIDRATADO' THEN 'hydrous ethanol' ELSE column5 END AS product, make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1) AS month, column3 AS region, column4 AS state, CAST(replace(replace(column6, '.', ''), ',', '.') AS DOUBLE) AS volume_m3 FROM (SELECT * FROM '${dir}/ethanol.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
    UNION ALL
    SELECT 'biodiesel', make_date(CAST(column1 AS INT), CAST((strpos('JANFEVMARABRMAIJUNJULAGOSETOUTNOVDEZ', upper(substr(column2, 1, 3))) + 2) / 3 AS INT), 1), column3, CAST(NULL AS VARCHAR), CAST(replace(replace(column4, '.', ''), ',', '.') AS DOUBLE) FROM (SELECT * FROM '${dir}/biodiesel.csv' WITH (format = 'csv', delimiter = ';', header = false)) WHERE column1 NOT LIKE '%ANO'
  )
SELECT r.month, r.product, replace(replace(r.region, 'REGIÃO ', ''), 'CENTRO OESTE', 'CENTRO-OESTE') AS region, s.uf, r.volume_m3, now() AS fetched_at
FROM r LEFT JOIN states s ON s.state = r.state
WHERE r.month <= (SELECT max(month) FROM r WHERE volume_m3 > 0);
LOAD INTO 's3://vent-data/serve/anp_biofuels.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_biofuels/' ORDER BY product, region, uf, month;
