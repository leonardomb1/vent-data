// f/data/load_holidays: Brazil national holidays this year and next (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/holidays.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- Brazil's national holidays (BrasilAPI), this year and the next, merged by date\n-- and name.\n\nLET this_year = strftime(current_date, '%Y');\nLET next_year = strftime(current_date + INTERVAL 1 YEAR, '%Y');\n\nLOAD INTO 's3://vent-data/lake/holidays/' WITH (format = 'delta') UPSERT ON (date, name) AS\nSELECT CAST(date AS DATE) AS date, name, type, now() AS fetched_at\nFROM 'https://brasilapi.com.br/api/feriados/v1/${this_year}' WITH (format = 'json')\nUNION ALL\nSELECT CAST(date AS DATE), name, type, now()\nFROM 'https://brasilapi.com.br/api/feriados/v1/${next_year}' WITH (format = 'json');\n\n-- The serving snapshot vent reads: one Parquet file a table, rewritten whole\n-- after the merge (an R2 object is replaced at once, so a reader sees the old\n-- file or the new one).\nLOAD INTO 's3://vent-data/serve/holidays.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/holidays/';\n";

export async function main() {
  return await runPipeline("holidays", SQL, {});
}
