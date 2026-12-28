// f/data/load_france_power: France's power by half-hour, RTE's eco2mix (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/france_power.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** RTE's éCO2mix: the checked figures since 2012, and those of the last weeks as
 * they come. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_power_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  for (const [name, set, least] of [["checked", "eco2mix-national-cons-def", 1e7], ["recent", "eco2mix-national-tr", 5e4]] as const) {
    const p = Bun.spawnSync(["curl", "-fsS", "--retry", "4", "--retry-all-errors", "-m", "900", "-o", `${dir}/${name}.parquet`, `https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/${set}/exports/parquet`]);
    if (p.exitCode !== 0) throw new Error(`${set}: ${p.stderr.toString().trim()}`);
    if (Bun.file(`${dir}/${name}.parquet`).size < least) throw new Error(`${set} is cut short`);
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- France's power, half-hour by half-hour since 2012: what it uses, what makes it,\n-- what crosses its borders and how much CO2 each kWh costs (RTE's éCO2mix):\n--   france_power  megawatts at each time; the hour is France's\n-- Imports are positive and exports negative; pumping is water lifted to be used\n-- later. The figures of the last weeks come a quarter of an hour apart, straight\n-- from the meters, and are checked later (checked = false until then): take an\n-- average, not a sum. Downloaded first (windmill/fetch/france_power.ts). Licence\n-- Ouverte 2.0, RTE.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLET last_checked = (SELECT max(CAST(date AS DATE)) FROM '${dir}/checked.parquet' WHERE consommation IS NOT NULL);\n\nLOAD INTO 's3://vent-data/serve/france_power.parquet' REPLACE AS\nSELECT p.*, now() AS fetched_at FROM (\n  SELECT CAST(date AS DATE) AS date, heure AS time, TRY_CAST(consommation AS INT) AS used_mw, TRY_CAST(nucleaire AS INT) AS nuclear_mw, TRY_CAST(eolien AS INT) AS wind_mw, TRY_CAST(solaire AS INT) AS solar_mw, TRY_CAST(hydraulique AS INT) AS hydro_mw, TRY_CAST(gaz AS INT) AS gas_mw, TRY_CAST(charbon AS INT) AS coal_mw, TRY_CAST(fioul AS INT) AS oil_mw, TRY_CAST(bioenergies AS INT) AS bioenergy_mw, TRY_CAST(pompage AS INT) AS pumping_mw, TRY_CAST(ech_physiques AS INT) AS net_imports_mw, TRY_CAST(ech_comm_angleterre AS INT) AS from_britain_mw, TRY_CAST(ech_comm_espagne AS INT) AS from_spain_mw, TRY_CAST(ech_comm_italie AS INT) AS from_italy_mw, TRY_CAST(ech_comm_suisse AS INT) AS from_switzerland_mw, TRY_CAST(ech_comm_allemagne_belgique AS INT) AS from_germany_belgium_mw, TRY_CAST(taux_co2 AS INT) AS co2_g_kwh, true AS checked\n  FROM '${dir}/checked.parquet' WHERE consommation IS NOT NULL\n  UNION ALL\n  SELECT CAST(date AS DATE) AS date, heure AS time, TRY_CAST(consommation AS INT) AS used_mw, TRY_CAST(nucleaire AS INT) AS nuclear_mw, TRY_CAST(eolien AS INT) AS wind_mw, TRY_CAST(solaire AS INT) AS solar_mw, TRY_CAST(hydraulique AS INT) AS hydro_mw, TRY_CAST(gaz AS INT) AS gas_mw, TRY_CAST(charbon AS INT) AS coal_mw, TRY_CAST(fioul AS INT) AS oil_mw, TRY_CAST(bioenergies AS INT) AS bioenergy_mw, TRY_CAST(pompage AS INT) AS pumping_mw, TRY_CAST(ech_physiques AS INT) AS net_imports_mw, TRY_CAST(ech_comm_angleterre AS INT) AS from_britain_mw, TRY_CAST(ech_comm_espagne AS INT) AS from_spain_mw, TRY_CAST(ech_comm_italie AS INT) AS from_italy_mw, TRY_CAST(ech_comm_suisse AS INT) AS from_switzerland_mw, TRY_CAST(ech_comm_allemagne_belgique AS INT) AS from_germany_belgium_mw, TRY_CAST(taux_co2 AS INT) AS co2_g_kwh, false AS checked\n  FROM '${dir}/recent.parquet' WHERE consommation IS NOT NULL AND CAST(date AS DATE) > $last_checked\n) p\nORDER BY date, time;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("france_power", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
