// f/data/load_norway_petroleum: Norway's oil and gas by field, and its reservoirs (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/norway_petroleum.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The Norwegian Offshore Directorate's FactPages, a CSV a table, and the water in
 * the reservoirs of Norway's power plants (NVE). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_norway_petroleum_${process.pid}`;
  const get = async (url: string, name: string, least: number) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const body = await r.arrayBuffer();
        if (body.byteLength < least) throw new Error(`${body.byteLength} bytes only`);
        await Bun.write(`${dir}/${name}`, body);
        return;
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 8000);
      }
    }
  };
  for (const [table, least] of [["field_production_monthly", 1.5e6], ["field", 2e4], ["field_reserves", 1e5], ["field_licensee_hst", 1e6], ["wellbore_exploration_all", 1e6]] as const)
    await get(`https://factpages.sodir.no/public?/Factpages/external/tableview/${table}&rs:Command=Render&rc:Toolbar=false&rc:Parameters=f&IpAddress=not_used&CultureCode=en&rs:Format=CSV&Top100=false`, `${table}.csv`, least);
  await get("https://biapi.nve.no/magasinstatistikk/api/Magasinstatistikk/HentOffentligData", "reservoirs.json", 1e6);
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- Norway's oil and gas, field by field, and the water behind its power plants:\n--   norway_oil_production  each field's oil, gas, NGL and condensate sold a month,\n--                          and the water that came up, since 1971\n--   norway_oil_fields      each field: operator, status, what it held and what is left\n--   norway_oil_owners      who owns how much of each field today\n--   norway_oil_wells       every exploration well: where, when, by whom, what it found\n--   norway_reservoirs      how full the reservoirs are, week by week since 1995, by\n--                          power price area and in all Norway\n-- Oil, NGL and condensate in millions of m3, gas in billions of m3; oil\n-- equivalents add them up. All are replaced whole. Downloaded first (windmill/\n-- fetch/norway_petroleum.ts). NLOD, Norwegian Offshore Directorate and NVE.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/norway_oil_production.parquet' REPLACE AS\nSELECT p.prfInformationCarrier AS field, CAST(p.prfNpdidInformationCarrier AS BIGINT) AS field_id, CAST(p.prfYear || '-' || lpad(p.prfMonth, 2, '0') || '-01' AS DATE) AS month,\n       CAST(p.prfPrdOilNetMillSm3 AS DOUBLE) AS oil_million_m3, CAST(p.prfPrdGasNetBillSm3 AS DOUBLE) AS gas_billion_m3, CAST(p.prfPrdNGLNetMillSm3 AS DOUBLE) AS ngl_million_m3,\n       CAST(p.prfPrdCondensateNetMillSm3 AS DOUBLE) AS condensate_million_m3, CAST(p.prfPrdOeNetMillSm3 AS DOUBLE) AS oil_equivalent_million_m3, CAST(p.prfPrdProducedWaterInFieldMillSm3 AS DOUBLE) AS water_million_m3, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/field_production_monthly.csv' WITH (format = 'csv', all_varchar = true)) p\nORDER BY field, month;\n\nLOAD INTO 's3://vent-data/serve/norway_oil_fields.parquet' REPLACE AS\nSELECT f.fldName AS field, CAST(f.fldNpdidField AS BIGINT) AS field_id, NULLIF(f.cmpLongName, '') AS operator, f.fldCurrentActivitySatus AS status, f.fldMainArea AS sea, NULLIF(f.fldHcType, '') AS holds, NULLIF(f.fldMainSupplyBase, '') AS supply_base,\n       f.wlbName AS discovery_well, TRY_CAST(strptime(f.wlbCompletionDate, '%d.%m.%Y') AS DATE) AS discovered,\n       CAST(r.fldRecoverableOil AS DOUBLE) AS oil_million_m3, CAST(r.fldRecoverableGas AS DOUBLE) AS gas_billion_m3, CAST(r.fldRecoverableOE AS DOUBLE) AS oil_equivalent_million_m3,\n       CAST(r.fldRemainingOil AS DOUBLE) AS oil_left_million_m3, CAST(r.fldRemainingGas AS DOUBLE) AS gas_left_billion_m3, CAST(r.fldRemainingOE AS DOUBLE) AS oil_equivalent_left_million_m3, CAST(r.fldVersion AS INT) AS reserves_year, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/field.csv' WITH (format = 'csv', all_varchar = true)) f\nLEFT JOIN (SELECT * FROM (SELECT * FROM '${dir}/field_reserves.csv' WITH (format = 'csv', all_varchar = true)) x QUALIFY row_number() OVER (PARTITION BY fldNpdidField ORDER BY CAST(fldVersion AS INT) DESC) = 1) r ON r.fldNpdidField = f.fldNpdidField\nORDER BY field;\n\nLOAD INTO 's3://vent-data/serve/norway_oil_owners.parquet' REPLACE AS\nSELECT o.fldName AS field, CAST(o.fldNpdidField AS BIGINT) AS field_id, o.cmpLongName AS company, CAST(o.fldCompanyShare AS DOUBLE) AS share_pct, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/field_licensee_hst.csv' WITH (format = 'csv', all_varchar = true)) o\nWHERE COALESCE(o.fldLicenseeTo, '') = '' AND COALESCE(o.fldOwnerTo, '') = ''\nORDER BY field, share_pct DESC;\n\nLOAD INTO 's3://vent-data/serve/norway_oil_wells.parquet' REPLACE AS\nSELECT w.wlbWellboreName AS well, NULLIF(w.wlbDrillingOperator, '') AS operator, w.wlbPurpose AS purpose, NULLIF(w.wlbStatus, '') AS status, NULLIF(w.wlbContent, '') AS found, NULLIF(w.wlbField, '') AS field, NULLIF(w.wlbDiscovery, '') AS discovery,\n       w.wlbMainArea AS sea, TRY_CAST(strptime(w.wlbEntryDate, '%d.%m.%Y') AS DATE) AS started, TRY_CAST(strptime(w.wlbCompletionDate, '%d.%m.%Y') AS DATE) AS completed, TRY_CAST(w.wlbTotalDepth AS DOUBLE) AS depth_m, TRY_CAST(w.wlbWaterDepth AS DOUBLE) AS water_depth_m,\n       TRY_CAST(w.wlbNsDecDeg AS DOUBLE) AS latitude, TRY_CAST(w.wlbEwDecDeg AS DOUBLE) AS longitude, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/wellbore_exploration_all.csv' WITH (format = 'csv', all_varchar = true)) w\nORDER BY started, well;\n\nLOAD INTO 's3://vent-data/serve/norway_reservoirs.parquet' REPLACE AS\nSELECT CASE n.omrType WHEN 'NO' THEN 'NO' WHEN 'EL' THEN 'NO' || CAST(n.omrnr AS VARCHAR) ELSE 'basin ' || CAST(n.omrnr AS VARCHAR) END AS area, CAST(n.dato_Id AS DATE) AS date, CAST(n.iso_aar AS INT) AS iso_year, CAST(n.iso_uke AS INT) AS iso_week,\n       CAST(n.fyllingsgrad AS DOUBLE) * 100 AS full_pct, CAST(n.fylling_TWh AS DOUBLE) AS stored_twh, CAST(n.kapasitet_TWh AS DOUBLE) AS capacity_twh, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/reservoirs.json' WITH (format = 'json')) n\nORDER BY area, date;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("norway_petroleum", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
