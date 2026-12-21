// f/data/load_faostat: FAO: farm production and producer prices of every country (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/faostat.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** FAOSTAT's bulk files of farm production and producer prices. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_faostat_${process.pid}`;
  for (const [name, to] of [["Production_Crops_Livestock", "production"], ["Prices", "prices"]]) {
    const url = `https://bulks-faostat.fao.org/production/${name}_E_All_Data_(Normalized).zip`;
    const r = await fetch(url, { signal: AbortSignal.timeout(300_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
    await Bun.write(`${dir}/${to}.zip`, r);
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- FAO, the UN's food agency (FAOSTAT), by country and year:\n--   fao_production  crops and livestock since 1961: area, output, yield, animals\n--   fao_prices      what farmers were paid since 1991, by year and month\n-- `is_group` marks regions and world totals, and China as FAO adds it up\n-- (mainland, Hong Kong, Macao and Taiwan), which must not be added to countries.\n-- `quality` says whether a figure is official or FAO's estimate. The files are\n-- whole, so the tables are replaced; they are downloaded first\n-- (windmill/fetch/faostat.ts). FAO, CC BY 4.0, and not to be used to promote a\n-- business.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/fao_production.parquet' REPLACE AS\nSELECT f.\"Item\" AS product, f.\"Area\" AS country, f.\"Element\" AS measure, CAST(f.\"Year\" AS INT) AS year,\n       CAST(f.\"Value\" AS DOUBLE) AS value, f.\"Unit\" AS unit, CASE f.\"Flag\" WHEN 'A' THEN 'official' WHEN 'E' THEN 'estimated' WHEN 'I' THEN 'imputed' WHEN 'X' THEN 'other organisation' ELSE f.\"Flag\" END AS quality,\n       CAST(f.\"Area Code\" AS INT) >= 5000 OR f.\"Area Code\" = '351' AS is_group,\n       replace(f.\"Area Code (M49)\", '''', '') AS m49, CAST(f.\"Item Code\" AS INT) AS item_code, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/production.zip :: Production_Crops_Livestock_E_All_Data_(Normalized).csv' WITH (format = 'csv', all_varchar = true, encoding = 'utf8')) f\nWHERE f.\"Value\" <> ''\nORDER BY product, country, measure, year;\n\nLOAD INTO 's3://vent-data/serve/fao_prices.parquet' REPLACE AS\nSELECT f.\"Item\" AS product, f.\"Area\" AS country, f.\"Element\" AS measure, CAST(f.\"Year\" AS INT) AS year,\n       CASE WHEN f.\"Months\" = 'Annual value' THEN 'year' ELSE f.\"Months\" END AS month,\n       CAST(f.\"Value\" AS DOUBLE) AS value, f.\"Unit\" AS unit, CASE f.\"Flag\" WHEN 'A' THEN 'official' WHEN 'E' THEN 'estimated' WHEN 'I' THEN 'imputed' WHEN 'X' THEN 'other organisation' ELSE f.\"Flag\" END AS quality,\n       replace(f.\"Area Code (M49)\", '''', '') AS m49, CAST(f.\"Item Code\" AS INT) AS item_code, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/prices.zip :: Prices_E_All_Data_(Normalized).csv' WITH (format = 'csv', all_varchar = true, encoding = 'utf8')) f\nWHERE f.\"Value\" <> ''\nORDER BY product, country, measure, year, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("faostat", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
