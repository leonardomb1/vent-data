// f/data/load_spain_statistics: Spain's statistics institute: 16 tables (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/spain_statistics.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Spain's statistics institute's (INE) tables, a CSV a table in Spanish, turned
 * into rows of one shape: a series' name, a place, a period and a figure. The atlas
 * of incomes, a table of hundreds of megabytes down to the street block, is kept to
 * its municipalities as it comes. */
const TABLES: Record<string, string> = {
  "76136": "Consumer prices by region", "80270": "House prices by region", "6150": "Homes sold by province", "59060": "Rents paid by municipality (index)", "39363": "Tourist flats by municipality",
  "29005": "People by municipality", "65349": "Work and unemployment rates by province", "82329": "Companies by municipality and activity", "2074": "Hotel guests and nights by province", "23984": "Tourists by country of residence",
  "10823": "Tourists by region", "28191": "Pay by region", "28193": "Pay by occupation", "13912": "Companies created and dissolved by region", "24457": "Interest on new mortgages", "30824": "Incomes by municipality",
};
const PLACE = /^(total(es)? (nacional|territorial(es)?)|nacional|comunidades( y ciudades)? aut[oó]nomas|provincias|municipios?|distritos|secciones|país de residencia)$/i;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_spain_statistics_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const q = (s: string) => `"${s.replaceAll('"', '""')}"`;
  const when = (t: string): [string, string] | null => {
    let m: RegExpMatchArray | null;
    if (/^\d{4}$/.test(t)) return [t, `${t}-01-01`];
    if ((m = t.match(/^(\d{4})M(\d\d)$/))) return [`${m[1]}-${m[2]}`, `${m[1]}-${m[2]}-01`];
    if ((m = t.match(/^(\d{4})T([1-4])$/))) return [`${m[1]}-Q${m[2]}`, `${m[1]}-${String(Number(m[2]) * 3 - 2).padStart(2, "0")}-01`];
    return null;
  };
  const out = Bun.file(`${dir}/data.csv`).writer({ highWaterMark: 1 << 22 });
  out.write("dataset,series,place_id,place,level,period,date,value\n");
  const titles = ["dataset,title"];
  for (const [table, title] of Object.entries(TABLES)) {
    for (let tries = 1; ; tries++) {
      const p = Bun.spawnSync(["curl", "-fsSL", "-m", "1500", "-A", "Mozilla/5.0 (X11; Linux x86_64)", "-o", `${dir}/${table}.csv`, `https://www.ine.es/jaxiT3/files/t/es/csv_bdsc/${table}.csv`]);
      if (p.exitCode === 0) break;
      if (tries === 4) throw new Error(`INE's table ${table}: ${p.stderr.toString().trim()}`);
      await Bun.sleep(tries * 15_000);
    }
    let head: string[] = [], where: number[] = [], what: number[] = [], rows = 0, odd = 0, left = "";
    const line = (l: string) => {
      const c = l.split(";");
      if (!head.length) {
        head = c.map((h) => h.replace(/^\uFEFF/, "").trim());
        if (head.at(-1) !== "Total" || head.at(-2) !== "Periodo") throw new Error(`INE's table ${table} has columns ${head.join("; ")}`);
        head.slice(0, -2).forEach((h, i) => (PLACE.test(h) ? where : what).push(i));
        return;
      }
      if (c.length < head.length) return;
      if (table === "30824" && where.some((i) => /^(distritos|secciones)$/i.test(head[i]) && c[i].trim())) return;
      const value = c[c.length - 1].trim().replaceAll(".", "").replace(",", ".");
      if (value === "" || Number.isNaN(Number(value))) return;
      const t = when(c[c.length - 2].trim());
      if (!t) { odd++; return; }
      const at = where.filter((i) => c[i].trim()).at(-1);
      const name = at === undefined ? "Total Nacional" : c[at].trim();
      const id = name.match(/^(\d{2,5}) (.+)$/);
      const h = at === undefined ? "" : head[at].toLowerCase();
      const level = /^total|^nacional$/i.test(name) ? "country" : h.startsWith("muni") ? "municipality" : h.startsWith("prov") ? "province" : h.startsWith("comun") ? "region" : h.startsWith("país") ? "country of residence" : "country";
      out.write(`${table},${q(what.map((i) => c[i].trim()).filter(Boolean).join("; ") || "Total")},${id?.[1] ?? ""},${q(level === "country" ? "España" : id?.[2] ?? name)},${level},${t[0]},${t[1]},${value}\n`);
      rows++;
    };
    const decoder = new TextDecoder();
    for await (const b of Bun.file(`${dir}/${table}.csv`).stream()) {
      const parts = (left + decoder.decode(b, { stream: true })).split(/\r?\n/);
      left = parts.pop()!;
      for (const l of parts) line(l);
    }
    if (left) line(left);
    await Bun.file(`${dir}/${table}.csv`).delete();
    if (rows < 100 || odd > rows / 10) throw new Error(`INE's table ${table}: ${rows} figures, ${odd} of an unknown period`);
    titles.push(`${table},${q(title)}`);
    console.error(`${table} ${title}: ${rows} figures`);
    await Bun.sleep(1000);
  }
  await out.end();
  await Bun.write(`${dir}/titles.csv`, titles.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- The main figures of Spain's statistics institute (INE), down to its provinces and\n-- municipalities where it has them: consumer and house prices, homes sold, rents,\n-- tourist flats, people, work, companies, hotels, tourists, pay, mortgages, incomes:\n-- spain_data    the values; a series is named in INE's Spanish words\n-- spain_series  the series of each dataset, how far they reach and at what level\n-- The datasets are INE's table numbers, listed and turned into rows by windmill/\n-- fetch/spain_statistics.ts, whole, so all is replaced. CC BY 4.0, INE (www.ine.es);\n-- made from its data.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/spain_data.parquet' REPLACE AS\nSELECT d.dataset, d.series, NULLIF(d.place_id, '') AS place_id, d.place, d.level, d.period, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', all_varchar = true)) d\nORDER BY dataset, series, place, date;\n\nLOAD INTO 's3://vent-data/serve/spain_series.parquet' REPLACE AS\nSELECT d.dataset, t.title, d.series, count(DISTINCT d.place) AS places, string_agg(DISTINCT d.level, ', ') AS levels, min(d.period) AS first_period, max(d.period) AS last_period, now() AS fetched_at\nFROM 's3://vent-data/serve/spain_data.parquet' d JOIN (SELECT * FROM '${dir}/titles.csv' WITH (format = 'csv', all_varchar = true)) t ON t.dataset = d.dataset\nGROUP BY d.dataset, t.title, d.series\nORDER BY dataset, series;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("spain_statistics", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
