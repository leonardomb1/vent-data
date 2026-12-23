// f/data/load_kp_index: GFZ: the Kp index since 1932 (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/kp_index.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The Kp and ap index of every three hours since 1932, from GFZ Potsdam's file. Its
 * other file adds sunspot numbers, whose licence bars commercial use: not taken. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const file = `/tmp/vent_data_kp_index_${process.pid}.csv`;
  for (let tries = 1; ; tries++) {
    try {
      const r = await fetch("https://kp.gfz.de/app/files/Kp_ap_since_1932.txt", { signal: AbortSignal.timeout(120_000) });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const rows = (await r.text()).split("\n").filter((l) => /^\d{4} /.test(l)).map((l) => l.trim().split(/\s+/));
      if (rows.length < 277_000 || rows.some((x) => x.length !== 10)) throw new Error(`${rows.length} rows, or another layout`);
      await Bun.write(file, ["starts_at,kp,ap,definitive", ...rows.map((x) => `${x[0]}-${x[1]}-${x[2]} ${x[3].slice(0, 2)}:00:00,${x[7]},${x[8]},${x[9]}`)].join("\n") + "\n");
      return { params: { file }, clean: [file] };
    } catch (e) {
      if (tries === 4) throw new Error(`GFZ's Kp: ${(e as Error).message}`);
      await Bun.sleep(tries * 20_000);
    }
  }
}

const SQL = "-- The Kp index, how disturbed the Earth's magnetic field is, each three hours since\n-- 1932: 0 quiet to 9 an extreme storm, in thirds. From 5 on it is a storm: `storm_g`\n-- is NOAA's scale, G1 to G5. `ap` is the same on a straight scale, in nanotesla, fit\n-- to average. The last weeks are `definitive` false: they may change. From GFZ Helmholtz\n-- Centre for Geosciences, CC BY 4.0; cite Matzka et al. (2021),\n-- doi:10.1029/2020SW002641. The file is downloaded first (windmill/fetch/kp_index.ts).\n\nPARAM file STRING;\n\nLOAD INTO 's3://vent-data/serve/kp_index.parquet' REPLACE AS\nSELECT CAST(starts_at AS TIMESTAMP) AS starts_at, CAST(kp AS DOUBLE) AS kp, nullif(CAST(ap AS INT), -1) AS ap,\n       CASE WHEN CAST(kp AS DOUBLE) >= 9 THEN 5 WHEN CAST(kp AS DOUBLE) >= 8 THEN 4 WHEN CAST(kp AS DOUBLE) >= 7 THEN 3 WHEN CAST(kp AS DOUBLE) >= 6 THEN 2 WHEN CAST(kp AS DOUBLE) >= 5 THEN 1 ELSE 0 END AS storm_g, definitive = '1' AS definitive, now() AS fetched_at\nFROM '${file}' WITH (all_varchar = true)\nWHERE CAST(kp AS DOUBLE) >= 0\nORDER BY starts_at;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("kp_index", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
