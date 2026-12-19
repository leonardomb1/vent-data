-- Tesouro Direto: every government bond's buy and sell rates and prices, each
-- day since 2002, replaced whole each run from the Tesouro Transparente file
-- (semicolon-separated, decimal commas).

LOAD INTO 's3://vent-data/lake/tesouro/' WITH (format = 'delta') REPLACE AS
SELECT "Tipo Titulo" AS bond,
       CAST(strptime("Data Vencimento", '%d/%m/%Y') AS DATE) AS maturity,
       CAST(strptime("Data Base", '%d/%m/%Y') AS DATE) AS date,
       CAST(replace(CAST("Taxa Compra Manha" AS VARCHAR), ',', '.') AS DOUBLE) AS buy_rate_pct,
       CAST(replace(CAST("Taxa Venda Manha" AS VARCHAR), ',', '.') AS DOUBLE) AS sell_rate_pct,
       CAST(replace(CAST("PU Compra Manha" AS VARCHAR), ',', '.') AS DOUBLE) AS buy_price,
       CAST(replace(CAST("PU Venda Manha" AS VARCHAR), ',', '.') AS DOUBLE) AS sell_price,
       now() AS fetched_at
FROM 'https://www.tesourotransparente.gov.br/ckan/dataset/df56aa42-484a-4a59-8184-7676580c81e3/resource/796d2059-14e9-44e3-80c9-2d9e30b405c1/download/PrecoTaxaTesouroDireto.csv' WITH (delimiter = ';');

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/tesouro.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/tesouro/';
