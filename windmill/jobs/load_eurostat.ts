// f/data/load_eurostat: Eurostat: 28 datasets of Europe's countries and regions (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/eurostat.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Eurostat's tables, each a sheet with a column a period, turned into rows here
 * because their columns differ and grow. Eurostat lets others sell only the
 * figures of EU, EFTA and candidate countries (and its own totals of them), so
 * every other place is dropped: the United Kingdom, the United States, Japan,
 * Kosovo and the rest, and the old totals of an EU that had the United Kingdom. */
const TABLES = ["prc_hicp_minr", "une_rt_m", "lfst_r_lfu3rt", "namq_10_gdp", "nama_10_pc", "nama_10r_3gdp", "nama_10r_2hhinc", "prc_ppp_ind_1", "ilc_di03", "earn_mw_cur", "lc_lci_lev",
  "demo_r_pjanaggr3", "migr_pop1ctz", "prc_hpi_q", "nrg_pc_202", "nrg_pc_203", "nrg_pc_204", "nrg_pc_205", "nrg_cb_em", "nrg_ind_ren", "sts_inpr_m", "sts_trtu_m", "sts_rb_q",
  "ei_bsco_m", "gov_10dd_edpt1", "tour_occ_nim", "road_eqr_carpda", "crim_off_cat"];
const COUNTRIES = new Set(("AT BE BG CY CZ DE DK EE EL ES FI FR HR HU IE IT LT LU LV MT NL PL PT RO SE SI SK " + "CH IS LI NO " + "AL BA GE MD ME MK RS TR UA").split(" "));
const TOTALS = /^(EU|EU27_2020|EA|EA\d\d|EEA|EFTA)$/;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_eurostat_${process.pid}`;
  const api = "https://ec.europa.eu/eurostat/api/dissemination";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return new Uint8Array(await r.arrayBuffer());
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const text = (b: Uint8Array) => new TextDecoder().decode(b[0] === 0x1f && b[1] === 0x8b ? Bun.gunzipSync(b as Uint8Array<ArrayBuffer>) : b);
  const quote = (s: string) => `"${s.replaceAll('"', '""')}"`;
  const names = new Map<string, Map<string, string>>();
  const labels = async (list: string) => {
    if (!names.has(list)) names.set(list, new Map(text(await get(`${api}/sdmx/2.1/codelist/ESTAT/${list.toUpperCase()}?format=TSV&lang=en`)).split(/\r?\n/).filter(Boolean).map((l) => { const t = l.indexOf("\t"); return [l.slice(0, t), l.slice(t + 1).trim()]; })));
    return names.get(list)!;
  };
  const toc = new Map(text(await get(`${api}/catalogue/toc/txt?lang=en`)).split(/\r?\n/).map((l) => l.split("\t").map((c) => c.replaceAll('"', "").trim())).filter((c) => c[2] === "dataset").map((c) => [c[1], { title: c[0], updated: c[3].split(".").reverse().join("-") }]));
  await (await import("node:fs/promises")).mkdir(dir);
  const series = ["dataset,dataset_title,updated,series,name"];
  const places = new Set<string>();
  for (const table of TABLES) {
    const about = toc.get(table);
    if (!about) throw new Error(`Eurostat has no table ${table} any more: find what replaced it`);
    const lines = text(await get(`${api}/sdmx/2.1/data/${table}?format=TSV&compressed=true`)).split(/\r?\n/);
    const head = lines[0].split("\t");
    const dims = head[0].split("\\")[0].split(",");
    if (dims.at(-1) !== "geo") throw new Error(`${table}: its last dimension is ${dims.at(-1)}, not the place`);
    const periods = head.slice(1).map((p) => p.trim());
    const lists = await Promise.all(dims.slice(0, -1).map(labels));
    const seen = new Set<string>();
    const out = Bun.file(`${dir}/${table}.csv`).writer({ highWaterMark: 1 << 22 });
    out.write("series,geo,period,value,flag\n");
    let rows = 0;
    for (const l of lines.slice(1)) {
      if (!l) continue;
      const cells = l.split("\t");
      const codes = cells[0].trim().split(",");
      const geo = codes.pop()!;
      if (!TOTALS.test(geo) && !(COUNTRIES.has(geo.slice(0, 2)) && /^[A-Z]{2}[A-Z0-9]{0,3}$/.test(geo))) continue;
      const key = codes.join(".");
      let any = false;
      for (let i = 0; i < periods.length; i++) {
        const [value, flag = ""] = cells[i + 1].trim().split(" ");
        if (value === ":" || value === "") continue;
        if (Number.isNaN(Number(value))) throw new Error(`${table}: '${cells[i + 1]}' is no figure`);
        out.write(`${key},${geo},${periods[i]},${value},${flag.replace(/@./, "")}\n`);
        any = true;
        rows++;
      }
      if (any) { seen.add(key); places.add(geo); }
    }
    await out.end();
    if (rows < 500) throw new Error(`${table}: ${rows} figures only`);
    for (const key of seen) series.push([table, quote(about.title), about.updated, key, quote(key.split(".").map((c, i) => lists[i].get(c) ?? c).join("; "))].join(","));
    console.error(`${table}: ${rows} figures in ${seen.size} series`);
  }
  await Bun.write(`${dir}/series.csv`, series.join("\n") + "\n");
  const geo = await labels("geo");
  await Bun.write(`${dir}/places.csv`, "geo,name\n" + [...places].map((g) => `${g},${quote(geo.get(g) ?? g)}`).join("\n") + "\n");
  return { params: { dir, tables: TABLES.join(",") }, clean: [dir] };
}

const SQL = "-- Eurostat's figures of Europe's countries and regions, comparable between them:\n-- prices, jobs, GDP, incomes, wages, people, house and energy prices, industry,\n-- shops, bankruptcies, public debt, tourism, cars, crime:\n--   eurostat_data    the values, a file a dataset\n--   eurostat_series  what each series of a dataset measures, in words\n--   eurostat_places  countries, their regions (NUTS) and the groups of countries\n-- A series is its dataset's codes joined by dots (M.I15.CP01: monthly, 2015 = 100,\n-- food). Only EU, EFTA (Norway, Switzerland, Iceland, Liechtenstein) and candidate\n-- countries are here: Eurostat lets nobody sell the others' figures. The datasets\n-- are listed, downloaded and turned into rows by windmill/fetch/eurostat.ts, whole,\n-- so all is replaced. Reuse with the source credited and changes stated.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n-- The datasets, comma-separated.\nPARAM tables STRING;\n\nFOR EACH ROW OF (SELECT t FROM (SELECT $tables AS all_tables FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_tables, ',')) AS t) AS (t)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/eurostat_data/${t}.parquet' REPLACE AS\n  SELECT $t AS dataset, d.series, d.geo, d.period,\n         CAST(CASE WHEN d.period LIKE '%-Q%' THEN substr(d.period, 1, 4) || CASE substr(d.period, 7, 1) WHEN '1' THEN '-01-01' WHEN '2' THEN '-04-01' WHEN '3' THEN '-07-01' ELSE '-10-01' END\n                   WHEN d.period LIKE '%-S%' THEN substr(d.period, 1, 4) || CASE substr(d.period, 7, 1) WHEN '1' THEN '-01-01' ELSE '-07-01' END\n                   WHEN length(d.period) = 7 THEN d.period || '-01'\n                   ELSE d.period || '-01-01' END AS DATE) AS date,\n         CAST(d.value AS DOUBLE) AS value, NULLIF(d.flag, '') AS flag, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${t}.csv' WITH (format = 'csv', all_varchar = true)) d\n  ORDER BY series, geo, date;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/eurostat_series.parquet' REPLACE AS\nSELECT s.dataset, trim(s.dataset_title) AS dataset_title, s.series, s.name, CAST(s.updated AS DATE) AS updated, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', all_varchar = true)) s\nORDER BY dataset, series;\n\nLOAD INTO 's3://vent-data/serve/eurostat_places.parquet' REPLACE AS\nSELECT p.geo, p.name, CASE WHEN p.geo IN ('EU', 'EA', 'EU27_2020', 'EEA', 'EFTA') OR regexp_matches(p.geo, '^EA[0-9]') THEN 'group' WHEN length(p.geo) = 2 THEN 'country' WHEN length(p.geo) = 3 THEN 'large region' WHEN length(p.geo) = 4 THEN 'region' ELSE 'small region' END AS level,\n       CASE WHEN p.geo IN ('EU', 'EA', 'EU27_2020', 'EEA', 'EFTA') OR regexp_matches(p.geo, '^EA[0-9]') THEN NULL ELSE substr(p.geo, 1, 2) END AS country, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/places.csv' WITH (format = 'csv', all_varchar = true)) p\nORDER BY geo;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("eurostat", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
