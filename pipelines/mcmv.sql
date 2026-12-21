-- Minha Casa Minha Vida, from the Ministério das Cidades' open data, replaced
-- whole each run (the ministry republishes every file):
--   mcmv_financing  homes financed with FGTS money in each municipality and
--                   year, the amount lent and the subsidy
--   mcmv_projects   every subsidised development (OGU money): where it is, who
--                   built it, homes contracted and delivered, its value
-- The files are downloaded first (windmill/fetch/mcmv.ts): their names carry the
-- day they were made, so the links are found on the ministry's page. Codes come
-- without the check digit and are given IBGE's 7 digits from `municipalities`.
-- Numbers are written the Brazilian way (1.200 is twelve hundred), so the files
-- are read with no header: the title row then keeps every column text, and none
-- is taken for a decimal.

-- Each downloaded file's path without `.zip`; the CSV inside has its name.
PARAM financing STRING;
PARAM projects STRING;
LET financing_csv = split_part($financing, '/', -1) || '.csv';
LET projects_csv = split_part($projects, '/', -1) || '.csv';

LOAD INTO 's3://vent-data/lake/mcmv_financing/' WITH (format = 'delta') REPLACE AS
SELECT m.municipality_id, s.column4 AS uf,
       CAST(s.column5 AS INT) AS year,
       CAST(replace(s.column6, '.', '') AS INT) AS homes,
       CAST(CAST(replace(replace(s.column7, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS financed_brl,
       CAST(CAST(replace(replace(s.column8, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS subsidy_brl,
       CAST(s.column1 AS DATE) AS as_of,
       now() AS fetched_at
FROM (SELECT * FROM IDENTIFIER($financing || '.zip :: ' || $financing_csv) WITH (format = 'csv', delimiter = ';', header = false)) AS s
LEFT JOIN 's3://vent-data/lake/municipalities/' m ON m.municipality_id6 = CAST(s.column2 AS INT)
WHERE s.column2 IS DISTINCT FROM 'cod_ibge';

LOAD INTO 's3://vent-data/lake/mcmv_projects/' WITH (format = 'delta') REPLACE AS
SELECT m.municipality_id, s.column4 AS uf,
       s.column7 AS operation,
       s.column8 AS project,
       s.column10 AS programme,
       s.column11 AS status,
       s.column9 AS bank,
       CAST(try_strptime(s.column6, '%d/%m/%Y') AS DATE) AS signed_on,
       CAST(try_strptime(s.column22, '%d/%m/%Y') AS DATE) AS finished_on,
       CAST(replace(s.column12, '.', '') AS INT) AS homes,
       CAST(replace(s.column13, '.', '') AS INT) AS homes_delivered,
       CAST(CAST(replace(replace(s.column16, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS contracted_brl,
       CAST(CAST(replace(replace(s.column17, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS paid_brl,
       s.column19 AS builder,
       s.column20 AS address,
       nullif(s.column21, '0') AS cep,
       now() AS fetched_at
FROM (SELECT * FROM IDENTIFIER($projects || '.zip :: ' || $projects_csv) WITH (format = 'csv', delimiter = ';', header = false, encoding = 'latin1')) AS s
LEFT JOIN 's3://vent-data/lake/municipalities/' m ON m.municipality_id6 = CAST(replace(s.column2, '.', '') AS INT)
WHERE s.column2 IS DISTINCT FROM 'cod_ibge';

-- The serving snapshots vent reads: one Parquet file a table, replaced at once.
LOAD INTO 's3://vent-data/serve/mcmv_financing.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/mcmv_financing/' ORDER BY municipality_id, year;
LOAD INTO 's3://vent-data/serve/mcmv_projects.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/mcmv_projects/' ORDER BY municipality_id, signed_on;
