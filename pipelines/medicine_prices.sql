-- The most each medicine may cost in Brazil, one row a presentation: the factory
-- price (PF) and the consumer price (PMC) CMED allows, by the state's ICMS rate
-- (no tax, 0, 12, 17, 18, 20 and 22%). A PMC is null for what only hospitals
-- buy. `sold_last_year` says whether it was on sale. The list is replaced whole;
-- Delta keeps the ones before, so a price's history builds up. Data from Anvisa.

LOAD INTO 's3://vent-data/lake/medicine_prices/' WITH (format = 'delta') REPLACE AS
SELECT "CÓDIGO GGREM" AS ggrem,
       "REGISTRO" AS registry,
       CASE WHEN regexp_matches("EAN 1", '^ *[0-9]+ *$') THEN trim("EAN 1") END AS ean,
       "PRODUTO" AS product,
       "APRESENTAÇÃO" AS presentation,
       replace("SUBSTÂNCIA", ';', '; ') AS substance,
       translate("CNPJ", './-', '') AS cnpj,
       "LABORATÓRIO" AS laboratory,
       "CLASSE TERAPÊUTICA" AS therapeutic_class,
       "TIPO DE PRODUTO (STATUS DO PRODUTO)" AS kind,
       "REGIME DE PREÇO" AS price_regime,
       NULLIF(regexp_replace("TARJA", '^[- (*)]+$', ''), '') AS stripe,
       "RESTRIÇÃO HOSPITALAR" = 'Sim' AS hospital_only,
       "COMERCIALIZAÇÃO 2025" = 'Sim' AS sold_last_year,
       try_cast(replace("PF Sem Impostos", ',', '.') AS DECIMAL(12, 2)) AS pf_no_tax,
       try_cast(replace("PF 0%", ',', '.') AS DECIMAL(12, 2)) AS pf_0,
       try_cast(replace("PF 12 %", ',', '.') AS DECIMAL(12, 2)) AS pf_12,
       try_cast(replace("PF 17 %", ',', '.') AS DECIMAL(12, 2)) AS pf_17,
       try_cast(replace("PF 18 %", ',', '.') AS DECIMAL(12, 2)) AS pf_18,
       try_cast(replace("PF 20 %", ',', '.') AS DECIMAL(12, 2)) AS pf_20,
       try_cast(replace("PF 22 %", ',', '.') AS DECIMAL(12, 2)) AS pf_22,
       try_cast(replace("PMC Sem Impostos", ',', '.') AS DECIMAL(12, 2)) AS pmc_no_tax,
       try_cast(replace("PMC 0 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_0,
       try_cast(replace("PMC 12 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_12,
       try_cast(replace("PMC 17 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_17,
       try_cast(replace("PMC 18 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_18,
       try_cast(replace("PMC 20 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_20,
       try_cast(replace("PMC 22 %", ',', '.') AS DECIMAL(12, 2)) AS pmc_22,
       now() AS fetched_at
FROM 'https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
WHERE "CÓDIGO GGREM" IS NOT NULL;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/medicine_prices.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/medicine_prices/' ORDER BY product, presentation, ggrem;
