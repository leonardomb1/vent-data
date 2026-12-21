// f/data/load_municipalities: IBGE's municipalities with their states and regions (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/municipalities.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";

const SQL = "-- IBGE's list of every Brazilian municipality with the state and the IBGE\n-- regions it belongs to. `municipality_id` is IBGE's 7-digit code, the key the\n-- other municipality tables join on; `municipality_id6` is the same without its\n-- check digit, as some ministries write it. Data from IBGE's localidades API.\nLOAD INTO 's3://vent-data/lake/municipalities/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(\"municipio-id\" AS INT) AS municipality_id,\n       CAST(substr(CAST(\"municipio-id\" AS VARCHAR), 1, 6) AS INT) AS municipality_id6,\n       \"municipio-nome\" AS municipality,\n       \"UF-sigla\" AS uf,\n       \"UF-nome\" AS state,\n       \"regiao-nome\" AS region,\n       CAST(\"regiao-imediata-id\" AS INT) AS immediate_region_id,\n       \"regiao-imediata-nome\" AS immediate_region,\n       CAST(\"regiao-intermediaria-id\" AS INT) AS intermediate_region_id,\n       \"regiao-intermediaria-nome\" AS intermediate_region,\n       now() AS fetched_at\nFROM 'https://servicodados.ibge.gov.br/api/v1/localidades/municipios?view=nivelado' WITH (format = 'json');\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once.\nLOAD INTO 's3://vent-data/serve/municipalities.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/municipalities/' ORDER BY municipality_id;\n";

export async function main() {
  return await runPipeline("municipalities", SQL, {});
}
