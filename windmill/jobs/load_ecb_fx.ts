// f/data/load_ecb_fx: European Central Bank: euro reference rates (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/ecb_fx.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- The European Central Bank's euro reference rates: what one euro was worth in some\n-- 40 currencies each business day since 1999. Set around 14:15 in Frankfurt, for\n-- information and not for transactions. The file is whole, so the table is\n-- replaced. Free with the ECB credited.\n\nLOAD INTO 's3://vent-data/lake/ecb_fx/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(u.\"Date\" AS DATE) AS date, u.currency, CAST(u.per_euro AS DOUBLE) AS per_euro, now() AS fetched_at\nFROM (SELECT * FROM 'https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip :: eurofxref-hist.csv' WITH (format = 'csv', all_varchar = true)) f\nUNPIVOT (per_euro FOR currency IN (USD, JPY, BGN, CYP, CZK, DKK, EEK, GBP, HUF, LTL, LVL, MTL, PLN, ROL, RON, SEK, SIT, SKK, CHF, ISK, NOK, HRK, RUB, TRL, TRY, AUD, BRL, CAD, CNY, HKD, IDR, ILS, INR, KRW, MXN, MYR, NZD, PHP, SGD, THB, ZAR)) AS u\nWHERE u.per_euro <> 'N/A' AND trim(u.per_euro) <> '';\nLOAD INTO 's3://vent-data/serve/ecb_fx.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/ecb_fx/' ORDER BY currency, date;\n";

export async function main() {
  return await runPipeline("ecb_fx", SQL, {});
}
