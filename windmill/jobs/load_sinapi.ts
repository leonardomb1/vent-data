// f/data/load_sinapi: SINAPI: construction cost per square metre by state, monthly (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/sinapi.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- SINAPI: what a square metre costs to build in each state and the country, each\n-- month, in reais, and its materials and labour parts (IBGE, SIDRA table 2296).\n-- Merged by month and state. The projects priced are those of the state capitals.\n\n-- Months to refetch; 500 fetches the whole series, from 1986.\nPARAM months INT DEFAULT 6;\n\nLOAD INTO 's3://vent-data/lake/sinapi/' WITH (format = 'delta') UPSERT ON (month, state_id) AS\nSELECT CAST(strptime(D2C || '01', '%Y%m%d') AS DATE) AS month,\n       CAST(D1C AS INT) AS state_id,\n       any_value(D1N) AS state,\n       max(CASE WHEN D3C = '48' THEN try_cast(V AS DECIMAL(12, 2)) END) AS cost_m2_brl,\n       max(CASE WHEN D3C = '2119' THEN try_cast(V AS DECIMAL(12, 2)) END) AS materials_m2_brl,\n       max(CASE WHEN D3C = '2120' THEN try_cast(V AS DECIMAL(12, 2)) END) AS labour_m2_brl,\n       now() AS fetched_at\nFROM 'https://servicodados.ibge.gov.br/api/v3/agregados/2296/periodos/-${months}/variaveis/48%7C2119%7C2120?localidades=N1%5Ball%5D%7CN3%5Ball%5D&view=flat' WITH (format = 'json')\nWHERE NC IN ('1', '3')\nGROUP BY D2C, D1C;\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once.\nLOAD INTO 's3://vent-data/serve/sinapi.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/sinapi/' ORDER BY state_id, month;\n";

export async function main(months: number = 6) {
  return await runPipeline("sinapi", SQL, { months });
}
