-- What the cities of São Paulo state spend and take in, line by line since 2008, as
-- each reports it to the state audit court (TCE-SP); the capital reports to its own
-- court and is not here:
--   sp_city_spending   every line of spending: who got it, what for, how it was
--                      bought; one serving file a year
--   sp_city_suppliers  the same by year, city body and supplier: what the bodies
--                      committed to each and paid, payroll and moves between two
--                      bodies of a city left out
--   sp_city_income     what comes in, by month, body, fund and source; one file a year
-- One purchase has a line at each `stage`: `committed` (empenhado), `increased` and
-- `cancelled` (added to and taken back from what was committed), `settled`
-- (liquidado, the goods or work received) and `paid`. What was committed in the end
-- is committed + increased - cancelled; never add up the other stages. `prior_year` marks what is settled or paid
-- of an earlier year's commitment. `between_bodies` marks what one body of the city
-- pays another, which counts twice in the city's total. `description` is kept on the
-- `committed` and `increased` lines alone; join on city, body and `commitment` for the rest.
-- `supplier_id` is a company's CNPJ; a person's is masked by the court to six digits,
-- so two people may share one. Payroll often bears the body's own CNPJ. Against the Treasury's yearly accounts
-- (Siconfi), committed and paid are the same in 12 of 12 cities in 2022 and 2025; in
-- older years a few sent the court less (Santos is 11% short in 2016 and 2019).
-- The court publishes what each city sent, before auditing it. Reais of the day. The
-- files are downloaded first (windmill/fetch/sp_city_spending.ts). Data: TCE-SP.

-- The folder of the downloaded files, listed in its parts.csv; the years they hold,
-- comma-separated; and the year that comes city by city, or `none`.
PARAM dir STRING;
PARAM years STRING;
PARAM current STRING;

-- Three cities bear an older spelling in the files up to 2019.
CREATE VIEW places AS
WITH m AS (SELECT municipality_id, municipality, lower(strip_accents(replace(municipality, '''', ' '))) AS name FROM 's3://vent-data/serve/municipalities.parquet' WHERE uf = 'SP')
SELECT municipality_id, municipality, name FROM m
UNION ALL SELECT municipality_id, municipality, CASE municipality_id WHEN 3506607 THEN 'biritiba-mirim' WHEN 3516101 THEN 'florinia' ELSE 'sao luis do paraitinga' END FROM m WHERE municipality_id IN (3506607, 3516101, 3550001);

-- The supplier's kind and number come in one column or, in the yearly files since
-- 2018, in two: one loop reads each layout.
FOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'spending' AND layout = 'one') AS (file, target)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS
  SELECT CAST(d.id_despesa_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,
         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body,
         CASE d.tp_despesa WHEN 'Empenhado' THEN 'committed' WHEN 'Valor Liquidado' THEN 'settled' WHEN 'Valor Pago' THEN 'paid' WHEN 'Anulação' THEN 'cancelled' WHEN 'Reforço' THEN 'increased' ELSE lower(d.tp_despesa) END AS stage,
         trim(d.nr_empenho) AS commitment, NOT trim(d.nr_empenho) LIKE '%-' || d.ano_exercicio AS prior_year,
         CASE WHEN d.identificador_despesa LIKE 'CNPJ%' THEN 'company' WHEN d.identificador_despesa LIKE 'PESSOA F%' THEN 'person' WHEN d.identificador_despesa LIKE 'INTERNACIONAL%' THEN 'foreign' ELSE 'other' END AS supplier_kind,
         regexp_extract(d.identificador_despesa, '([0-9]+)$', 1) AS supplier_id, trim(d.ds_despesa) AS supplier,
         CAST(try_strptime(d.dt_emissao_despesa, '%d/%m/%Y') AS DATE) AS spent_on,
         CAST(replace(d.vl_despesa, ',', '.') AS DOUBLE) AS brl,
         d.ds_funcao_governo AS purpose, d.ds_subfuncao_governo AS subpurpose, d.ds_programa AS program, d.ds_acao AS action, d.ds_fonte_recurso AS fund, d.ds_modalidade_lic AS method,
         d.ds_elemento AS item, substr(d.ds_elemento, 1, 2) = '31' AS payroll, substr(d.ds_elemento, 3, 2) = '91' AS between_bodies,
         CASE WHEN d.tp_despesa IN ('Empenhado', 'Reforço') THEN nullif(trim(d.historico_despesa), '') END AS description,
         now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d
  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))
  ORDER BY municipality_id, supplier_id, spent_on, line_id;
END FOR;

FOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'spending' AND layout = 'two') AS (file, target)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS
  SELECT CAST(d.id_despesa_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,
         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body,
         CASE d.tp_despesa WHEN 'Empenhado' THEN 'committed' WHEN 'Valor Liquidado' THEN 'settled' WHEN 'Valor Pago' THEN 'paid' WHEN 'Anulação' THEN 'cancelled' WHEN 'Reforço' THEN 'increased' ELSE lower(d.tp_despesa) END AS stage,
         trim(d.nr_empenho) AS commitment, NOT trim(d.nr_empenho) LIKE '%-' || d.ano_exercicio AS prior_year,
         CASE WHEN d.tp_identificador_despesa LIKE 'CNPJ%' THEN 'company' WHEN d.tp_identificador_despesa LIKE 'PESSOA F%' THEN 'person' WHEN d.tp_identificador_despesa LIKE 'INTERNACIONAL%' THEN 'foreign' ELSE 'other' END AS supplier_kind,
         nullif(trim(d.nr_identificador_despesa), '') AS supplier_id, trim(d.ds_despesa) AS supplier,
         CAST(try_strptime(d.dt_emissao_despesa, '%d/%m/%Y') AS DATE) AS spent_on,
         CAST(replace(d.vl_despesa, ',', '.') AS DOUBLE) AS brl,
         d.ds_funcao_governo AS purpose, d.ds_subfuncao_governo AS subpurpose, d.ds_programa AS program, d.ds_acao AS action, d.ds_fonte_recurso AS fund, d.ds_modalidade_lic AS method,
         d.ds_elemento AS item, substr(d.ds_elemento, 1, 2) = '31' AS payroll, substr(d.ds_elemento, 3, 2) = '91' AS between_bodies,
         CASE WHEN d.tp_despesa IN ('Empenhado', 'Reforço') THEN nullif(trim(d.historico_despesa), '') END AS description,
         now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d
  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))
  ORDER BY municipality_id, supplier_id, spent_on, line_id;
END FOR;

-- The court renamed the income's columns in 2022: one loop reads each layout.
FOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'income' AND layout = 'one') AS (file, target)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS
  SELECT CAST(d.id_rec_arrec_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,
         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body, d.ds_fonte_recurso AS fund, d.ds_categoria AS category, d.ds_subcategoria AS subcategory, d.ds_fonte AS source,
         coalesce(nullif(d.ds_subalinea, ''), nullif(d.ds_alinea, ''), nullif(d.ds_rubrica, ''), d.ds_fonte) AS item,
         substr(d.ds_categoria, 1, 1) IN ('7', '8') AS between_bodies, CAST(replace(d.vl_arrecadacao, ',', '.') AS DOUBLE) AS brl, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d
  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))
  ORDER BY municipality_id, item, month, line_id;
END FOR;
FOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'income' AND layout = 'two') AS (file, target)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS
  SELECT CAST(d.id_rec_arrec_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,
         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body, d.ds_fonte_recurso AS fund, d.ds_categoria AS category, d.ds_subcategoria AS subcategory, d.ds_fonte AS source,
         coalesce(nullif(d.ds_tipo, ''), nullif(d.ds_d3, ''), nullif(d.ds_dd2, ''), nullif(d.ds_d1, ''), d.ds_fonte) AS item,
         substr(d.ds_categoria, 1, 1) IN ('7', '8') AS between_bodies, CAST(replace(d.vl_arrecadacao, ',', '.') AS DOUBLE) AS brl, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d
  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))
  ORDER BY municipality_id, item, month, line_id;
END FOR;

-- The current year's cities, put together in one file.
FOR EACH ROW OF (SELECT y FROM (SELECT $current AS y FROM RANGE(1)) x WHERE y <> 'none') AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/sp_city_spending/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/sp_city_spending/${y}/' ORDER BY municipality_id, supplier_id, spent_on, line_id;
  LOAD INTO 's3://vent-data/serve/sp_city_income/${y}.parquet' REPLACE AS
  SELECT * FROM 's3://vent-data/lake/sp_city_income/${y}/' ORDER BY municipality_id, item, month, line_id;
END FOR;

-- One file a year sorted by city, which cities/[municipality_id]/suppliers reads.
FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y WHERE y <> '') AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/sp_city_suppliers/${y}.parquet' REPLACE AS
  SELECT year, municipality_id, municipality, body, supplier_kind, supplier_id, max(supplier) AS supplier,
         sum(CASE stage WHEN 'committed' THEN brl WHEN 'increased' THEN brl WHEN 'cancelled' THEN -abs(brl) ELSE 0 END) AS committed_brl,
         sum(CASE WHEN stage = 'paid' THEN brl ELSE 0 END) AS paid_brl,
         sum(CASE WHEN stage = 'paid' THEN 1 ELSE 0 END) AS payments, max(CASE WHEN stage = 'paid' THEN spent_on END) AS last_paid_on, now() AS fetched_at
  FROM 's3://vent-data/serve/sp_city_spending/${y}.parquet'
  WHERE NOT payroll AND NOT between_bodies
  GROUP BY year, municipality_id, municipality, body, supplier_kind, supplier_id, CASE WHEN supplier_kind = 'company' THEN '' ELSE supplier END
  ORDER BY municipality_id, supplier_id, body;
END FOR;

LOAD INTO 's3://vent-data/serve/sp_city_suppliers.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/sp_city_suppliers/' ORDER BY supplier_id, municipality_id, year, body;
