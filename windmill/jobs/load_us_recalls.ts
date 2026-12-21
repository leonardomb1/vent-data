// f/data/load_us_recalls: FDA: foods, drugs and devices recalled in the US (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_recalls.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** openFDA's three files of recalls, whole and one by one: its server answers
 * "busy" to a file read in parts. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_recalls_${process.pid}`;
  for (const kind of ["food", "drug", "device"]) {
    const list = (await (await fetch("https://api.fda.gov/download.json")).json()).results[kind].enforcement.partitions as { file: string }[];
    if (list.length !== 1) throw new Error(`openFDA now splits ${kind} recalls in ${list.length} files: read them all`);
    for (let tries = 1; ; tries++) {
      const r = await fetch(list[0].file, { signal: AbortSignal.timeout(300_000) });
      if (r.ok) { await Bun.write(`${dir}/${kind}.zip`, await r.arrayBuffer()); break; }
      if (tries === 4) throw new Error(`HTTP ${r.status} from ${list[0].file}`);
      await Bun.sleep(tries * 10_000);
    }
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- FDA: foods, drugs and medical devices recalled in the US since 2004 (devices\n-- 2002): who, what, why, where it was sold and how grave it is (Class I may kill,\n-- III is unlikely to harm). The files are whole, so the table is replaced. They are\n-- downloaded first (windmill/fetch/us_recalls.ts). openFDA,\n-- CC0; not to be relied on for medical decisions.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/us_recalls/' WITH (format = 'delta') REPLACE AS\nWITH f AS (\n  SELECT 'food' AS kind, r FROM (SELECT results FROM '${dir}/food.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r\n  UNION ALL\n  SELECT 'drug' AS kind, r FROM (SELECT results FROM '${dir}/drug.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r\n  UNION ALL\n  SELECT 'device' AS kind, r FROM (SELECT results FROM '${dir}/device.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r\n)\nSELECT kind, NULLIF(trim(json_get(r, 'recall_number')), '') AS recall_id, NULLIF(trim(json_get(r, 'recalling_firm')), '') AS firm, NULLIF(trim(json_get(r, 'product_description')), '') AS product, NULLIF(trim(json_get(r, 'reason_for_recall')), '') AS reason,\n       NULLIF(trim(json_get(r, 'classification')), '') AS class, NULLIF(trim(json_get(r, 'status')), '') AS status, NULLIF(trim(json_get(r, 'voluntary_mandated')), '') AS started_by,\n       NULLIF(trim(json_get(r, 'distribution_pattern')), '') AS sold_in, NULLIF(trim(json_get(r, 'product_quantity')), '') AS quantity,\n       NULLIF(trim(json_get(r, 'city')), '') AS city, NULLIF(trim(json_get(r, 'state')), '') AS state, NULLIF(trim(json_get(r, 'country')), '') AS country,\n       CAST(try_strptime(json_get(r, 'recall_initiation_date'), '%Y%m%d') AS DATE) AS started_on, CAST(try_strptime(json_get(r, 'report_date'), '%Y%m%d') AS DATE) AS reported_on, CAST(try_strptime(json_get(r, 'termination_date'), '%Y%m%d') AS DATE) AS ended_on, now() AS fetched_at\nFROM f;\nLOAD INTO 's3://vent-data/serve/us_recalls.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_recalls/' ORDER BY reported_on, recall_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_recalls", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
