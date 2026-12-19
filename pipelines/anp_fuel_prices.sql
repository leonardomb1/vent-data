-- ANP fuel price survey (Levantamento de Preços de Combustíveis): the price a
-- station charged for each fuel on each day ANP surveyed it, from the files of
-- the last four weeks ANP publishes each week (gasoline and ethanol, diesel and
-- natural gas, bottled LPG), merged by station, product and day. A station is
-- a business, named with its CNPJ (as its 14 digits) and address. Prices are
-- reais per the unit ANP gives (litre, m³, 13 kg bottle); ANP writes them with
-- a decimal comma. A line with every field empty, as some files hold, is
-- skipped. Data from ANP's open-data portal (Brazilian federal open
-- data, attribution).

FOR EACH ROW OF (
  SELECT f AS file FROM (VALUES ('gasolina-etanol'), ('diesel-gnv'), ('glp')) AS t(f)
) AS (file)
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
  FROM IDENTIFIER('https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/qus/ultimas-4-semanas-' || $file || '.csv') WITH (format = 'csv', delimiter = ';')
  WHERE "CNPJ da Revenda" IS NOT NULL;
END FOR;

-- The serving snapshot vent reads: one Parquet file, rewritten whole after the
-- merge.
LOAD INTO 's3://vent-data/serve/anp_fuel_prices.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/anp_fuel_prices/';
