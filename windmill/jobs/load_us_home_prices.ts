// f/data/load_us_home_prices: FHFA: US home price indices (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_home_prices.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- FHFA's House Price Index: US home prices by region, state, metro area and Puerto\n-- Rico, by month since 1991 and quarter since 1975. An index, not a price: 100 at\n-- each series' start. The file is whole, so the table is replaced. US government\n-- work, public domain.\n\nLOAD INTO 's3://vent-data/lake/us_home_prices/' WITH (format = 'delta') REPLACE AS\nSELECT h.level, h.place_name AS place, h.place_id, h.hpi_type AS kind, h.hpi_flavor AS sales, h.frequency,\n       make_date(CAST(h.yr AS INT), CASE WHEN h.frequency = 'monthly' THEN CAST(h.period AS INT) ELSE CAST(h.period AS INT) * 3 - 2 END, 1) AS date,\n       CAST(NULLIF(h.index_nsa, '') AS DOUBLE) AS index, CAST(NULLIF(h.index_sa, '') AS DOUBLE) AS index_seasonally_adjusted,\n       now() AS fetched_at\nFROM (SELECT * FROM 'https://www.fhfa.gov/hpi/download/monthly/hpi_master.csv' WITH (format = 'csv', all_varchar = true)) h;\nLOAD INTO 's3://vent-data/serve/us_home_prices.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_home_prices/' ORDER BY level, place, kind, sales, frequency, date;\n";

export async function main() {
  return await runPipeline("us_home_prices", SQL, {});
}
