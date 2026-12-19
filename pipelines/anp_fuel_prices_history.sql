-- ANP fuel price survey, history: the semester files ANP publishes, road fuels
-- (ca-YYYY-SS.zip, one CSV inside) and bottled LPG (glp-YYYY-SS.csv), merged
-- into the table anp_fuel_prices.sql keeps current, by station, product and
-- day; a line with every field empty is skipped. Run by hand to backfill;
-- files of earlier years have other names, and the semester in progress has
-- no file yet.

-- First semester of road fuels and LPG to load, as YYYY-SS.
PARAM from_ca VARCHAR DEFAULT '2024-01';
PARAM from_glp VARCHAR DEFAULT '2023-01';

-- Road fuels.
FOR EACH ROW OF (
  WITH y AS (SELECT range AS year FROM RANGE(2023, CAST(strftime(current_date, '%Y') AS INT) + 1))
  SELECT CAST(y.year AS VARCHAR) || '-' || h.half AS semester
  FROM y CROSS JOIN (VALUES ('01'), ('02')) AS h(half)
  WHERE CAST(y.year AS VARCHAR) || '-' || h.half >= $from_ca
) AS (semester)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/anp_fuel_prices/' WITH (format = 'delta') UPSERT ON (cnpj, product, date) AS
  SELECT translate(trim("CNPJ da Revenda"), './-', '') AS cnpj,
         Produto AS product,
         CAST(strptime("Data da Coleta", '%d/%m/%Y') AS DATE) AS date,
         CAST(replace("Valor de Venda", ',', '.') AS DECIMAL(10, 3)) AS sale_price,
         CAST(replace("Valor de Compra", ',', '.') AS DECIMAL(10, 3)) AS purchase_price,
         "Unidade de Medida" AS unit,
         Bandeira AS brand,
         Revenda AS station,
         "Regiao - Sigla" AS region,
         "Estado - Sigla" AS state,
         Municipio AS city,
         Bairro AS district,
         "Nome da Rua" AS street,
         "Numero Rua" AS street_number,
         Complemento AS complement,
         Cep AS postal_code,
         now() AS fetched_at
  FROM IDENTIFIER('https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-' || $semester || '.zip') WITH (format = 'csv', delimiter = ';')
  WHERE "CNPJ da Revenda" IS NOT NULL;
END FOR;

-- Bottled LPG.
FOR EACH ROW OF (
  WITH y AS (SELECT range AS year FROM RANGE(2023, CAST(strftime(current_date, '%Y') AS INT) + 1))
  SELECT CAST(y.year AS VARCHAR) || '-' || h.half AS semester
  FROM y CROSS JOIN (VALUES ('01'), ('02')) AS h(half)
  WHERE CAST(y.year AS VARCHAR) || '-' || h.half >= $from_glp
) AS (semester)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/anp_fuel_prices/' WITH (format = 'delta') UPSERT ON (cnpj, product, date) AS
  SELECT translate(trim("CNPJ da Revenda"), './-', '') AS cnpj,
         Produto AS product,
         CAST(strptime("Data da Coleta", '%d/%m/%Y') AS DATE) AS date,
         CAST(replace("Valor de Venda", ',', '.') AS DECIMAL(10, 3)) AS sale_price,
         CAST(replace("Valor de Compra", ',', '.') AS DECIMAL(10, 3)) AS purchase_price,
         "Unidade de Medida" AS unit,
         Bandeira AS brand,
         Revenda AS station,
         "Regiao - Sigla" AS region,
         "Estado - Sigla" AS state,
         Municipio AS city,
         Bairro AS district,
         "Nome da Rua" AS street,
         "Numero Rua" AS street_number,
         Complemento AS complement,
         Cep AS postal_code,
         now() AS fetched_at
  FROM IDENTIFIER('https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/glp/glp-' || $semester || '.csv') WITH (format = 'csv', delimiter = ';')
  WHERE "CNPJ da Revenda" IS NOT NULL;
END FOR;

LOAD INTO 's3://vent-data/serve/anp_fuel_prices.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/anp_fuel_prices/';
