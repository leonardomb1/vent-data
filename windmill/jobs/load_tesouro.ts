// f/data/load_tesouro: Tesouro Direto bond rates and prices since 2002 (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/tesouro.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- Tesouro Direto: every government bond's buy and sell rates and prices, each\n-- day since 2002, replaced whole each run from the Tesouro Transparente file\n-- (semicolon-separated, decimal commas).\n\nLOAD INTO 's3://vent-data/lake/tesouro/' WITH (format = 'delta') REPLACE AS\nSELECT \"Tipo Titulo\" AS bond,\n       CAST(strptime(\"Data Vencimento\", '%d/%m/%Y') AS DATE) AS maturity,\n       CAST(strptime(\"Data Base\", '%d/%m/%Y') AS DATE) AS date,\n       CAST(replace(CAST(\"Taxa Compra Manha\" AS VARCHAR), ',', '.') AS DOUBLE) AS buy_rate_pct,\n       CAST(replace(CAST(\"Taxa Venda Manha\" AS VARCHAR), ',', '.') AS DOUBLE) AS sell_rate_pct,\n       CAST(replace(CAST(\"PU Compra Manha\" AS VARCHAR), ',', '.') AS DOUBLE) AS buy_price,\n       CAST(replace(CAST(\"PU Venda Manha\" AS VARCHAR), ',', '.') AS DOUBLE) AS sell_price,\n       now() AS fetched_at\nFROM 'https://www.tesourotransparente.gov.br/ckan/dataset/df56aa42-484a-4a59-8184-7676580c81e3/resource/796d2059-14e9-44e3-80c9-2d9e30b405c1/download/PrecoTaxaTesouroDireto.csv' WITH (delimiter = ';');\n\n-- The serving snapshot vent reads: one Parquet file a table, rewritten whole\n-- after the merge (an R2 object is replaced at once, so a reader sees the old\n-- file or the new one).\nLOAD INTO 's3://vent-data/serve/tesouro.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/tesouro/';\n";

export async function main() {
  return await runPipeline("tesouro", SQL, {});
}
