// f/data/load_usda_psd: USDA PSD: world supply and use of farm commodities (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/usda_psd.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** USDA's Production, Supply and Distribution database, one zip, downloaded
 * because it is read whole. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_usda_psd_${process.pid}`;
  const r = await fetch("https://apps.fas.usda.gov/psdonline/downloads/psd_alldata_csv.zip");
  if (!r.ok) throw new Error(`HTTP ${r.status} from USDA's PSD download`);
  await Bun.write(`${dir}/psd.zip`, await r.arrayBuffer());
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- USDA's Production, Supply and Distribution (PSD): for each farm commodity,\n-- country and marketing year, area, yield, output, trade, use and stocks, since\n-- 1960, with USDA's forecast for the year ahead. The file is whole and holds the\n-- latest figure only, so the table is replaced. It is downloaded first\n-- (windmill/fetch/usda_psd.ts). A marketing year is not the calendar year and\n-- starts in another month for each crop and country; `updated` is the month USDA\n-- last changed the row. US government work, public domain.\n\n-- The folder of the downloaded file.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/usda_psd/' WITH (format = 'delta') REPLACE AS\nSELECT trim(p.Commodity_Description) AS commodity,\n       trim(p.Country_Name) AS country,\n       p.Country_Code AS country_code,\n       CAST(p.Market_Year AS INT) AS market_year,\n       trim(p.Attribute_Description) AS measure,\n       CAST(p.Value AS DOUBLE) AS value,\n       translate(p.Unit_Description, '()', '') AS unit,\n       CASE WHEN CAST(p.Month AS INT) BETWEEN 1 AND 12 THEN make_date(CAST(p.Calendar_Year AS INT), CAST(p.Month AS INT), 1) END AS updated,\n       p.Commodity_Code AS commodity_code,\n       now() AS fetched_at\nFROM (SELECT * FROM '${dir}/psd.zip :: psd_alldata.csv' WITH (format = 'csv', all_varchar = true)) p;\n\nLOAD INTO 's3://vent-data/serve/usda_psd.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/usda_psd/' ORDER BY commodity, country, market_year, measure;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("usda_psd", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
