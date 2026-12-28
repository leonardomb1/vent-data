// f/data/load_norway_statistics: Statistics Norway: prices, homes, people, work, pay, power, fish (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/norway_statistics.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Statistics Norway's tables, asked of its API as cubes (json-stat2) and turned
 * into rows here. A dimension with a list of codes is asked for those alone. */
const ALL = "*";
const TABLES: Record<string, Record<string, string>> = {
  "14700": {}, // consumer prices by good and service, month by month
  "07221": {}, // prices of existing homes, by quarter
  "13500": {}, // price of a square metre of new houses, by year
  "09895": {}, // rents
  "11342": {}, // people and area of each municipality
  "13760": { Justering: "S,IS" }, // work and unemployment, by month
  "11418": { MaaleMetode: "01,02", Sektor: "ALLE", Kjonn: ALL, AvtaltVanlig: "0", ContentsCode: "Manedslonn" }, // pay by occupation
  "14491": {}, // electricity prices by contract
  "09387": {}, // electricity, grid and taxes for homes
  "14093": {}, // electricity made, by month
  "08655": {}, // cost of building flats
  "03024": {}, // salmon exports, by week
  "14720": {}, // fish exports by country
};

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_norway_statistics_${process.pid}`;
  const api = "https://data.ssb.no/api/pxwebapi/v2/tables";
  const quote = (s: string) => `"${s.replaceAll('"', '""')}"`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} ${(await r.text()).slice(0, 200)}`);
        return (await r.json()) as any;
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 8000);
      }
    }
  };
  const when = (t: string) => {
    const m = t.match(/^(\d{4})(?:([MKU])(\d\d?))?$/);
    if (!m) throw new Error(`a period '${t}'`);
    const [, y, kind, n] = m;
    if (!kind) return [y, `${y}-01-01`];
    if (kind === "M") return [`${y}-${n}`, `${y}-${n}-01`];
    if (kind === "K") return [`${y}-Q${n}`, `${y}-${String(Number(n) * 3 - 2).padStart(2, "0")}-01`];
    const jan4 = new Date(Date.UTC(Number(y), 0, 4));
    jan4.setUTCDate(jan4.getUTCDate() - ((jan4.getUTCDay() + 6) % 7) + (Number(n) - 1) * 7);
    return [`${y}-W${n.padStart(2, "0")}`, jan4.toISOString().slice(0, 10)];
  };
  const data = ["dataset,series,region,period,date,value"], series = ["dataset,dataset_title,updated,series,name,unit"], places = new Map<string, string>();
  for (const [table, only] of Object.entries(TABLES)) {
    const about = await get(`${api}/${table}/metadata?lang=en`);
    const codes = (d: string) => only[d] && only[d] !== ALL ? only[d].split(",").filter((c) => c in about.dimension[d].category.index) : (Object.entries(about.dimension[d].category.index) as [string, number][]).sort((a, b) => a[1] - b[1]).map((c) => c[0]);
    const others = about.id.filter((d: string) => d !== "Tid");
    const cells = others.reduce((n: number, d: string) => n * codes(d).length, 1);
    const times = codes("Tid"), at = Math.max(1, Math.floor(600_000 / cells));
    const seen = new Set<string>();
    let rows = 0;
    for (let i = 0; i < times.length; i += at) {
      const ask = new URLSearchParams({ lang: "en", outputFormat: "json-stat2" });
      for (const d of others) ask.set(`valueCodes[${d}]`, only[d] && only[d] !== ALL ? codes(d).join(",") : "*");
      const some = times.slice(i, i + at);
      ask.set("valueCodes[Tid]", some.length === times.length ? "*" : some.join(","));
      const c = await get(`${api}/${table}/data?${ask}`);
      const dims: { id: string; codes: string[] }[] = c.id.map((d: string) => ({ id: d, codes: (Object.entries(c.dimension[d].category.index) as [string, number][]).sort((a, b) => a[1] - b[1]).map((x) => x[0]) }));
      const label = (d: string, k: string) => String(c.dimension[d].category.label?.[k] ?? k).trim();
      const pick = new Array(dims.length).fill(0);
      for (let n = 0; n < c.value.length; n++) {
        const v = c.value[n];
        if (v !== null) {
          const key: string[] = [], name: string[] = [];
          let region = "0", time = "", unit = "";
          dims.forEach((d, j) => {
            const k = d.codes[pick[j]];
            if (d.id === "Tid") time = k;
            else if (/^(Region|Land|Prisomraade|Prissone)/.test(d.id)) { region = `${d.id === "Region" ? "" : d.id === "Land" ? "country:" : "area:"}${k}`; places.set(region, label(d.id, k)); }
            else {
              if (d.codes.length > 1 || d.id === "ContentsCode") name.push(label(d.id, k));
              key.push(k);
              if (d.id === "ContentsCode") unit = c.dimension[d.id].category.unit?.[k]?.base ?? "";
            }
          });
          const id = key.join(":"), [period, date] = when(time);
          data.push(`${table},${id},${region},${period},${date},${v}`);
          if (!seen.has(id)) { seen.add(id); series.push([table, quote(about.label.replace(/^\d+: /, "")), String(about.updated).slice(0, 10), id, quote(name.join("; ")), quote(unit)].join(",")); }
          rows++;
        }
        for (let j = dims.length - 1; j >= 0 && ++pick[j] === dims[j].codes.length; j--) pick[j] = 0;
      }
      await Bun.sleep(1500);
    }
    if (rows < 50) throw new Error(`Statistics Norway's ${table}: ${rows} figures only`);
    console.error(`${table}: ${rows} figures in ${seen.size} series`);
  }
  places.set("0", "The whole country");
  await Bun.write(`${dir}/data.csv`, data.join("\n") + "\n");
  await Bun.write(`${dir}/series.csv`, series.join("\n") + "\n");
  await Bun.write(`${dir}/places.csv`, "region,name\n" + [...places].map(([k, v]) => `${k},${quote(v)}`).join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- Statistics Norway's main figures, from its API: consumer prices, homes and\n-- rents, people by municipality, work, pay by occupation, electricity, building\n-- costs, exports of salmon and other fish:\n--   norway_data    the values\n--   norway_series  what each series of a dataset measures, and its unit\n--   norway_places  municipalities and counties (a code), partner countries\n--                  (country:) and power price areas (area:); 0 or TOTAL is all Norway\n-- A series is its dataset's codes joined by colons. The datasets are listed, asked\n-- for and turned into rows by windmill/fetch/norway_statistics.ts, whole, so all is\n-- replaced. CC BY 4.0, Statistics Norway.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/norway_data.parquet' REPLACE AS\nSELECT d.dataset, d.series, d.region, d.period, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', all_varchar = true)) d\nWHERE NOT (d.dataset = '11342' AND d.value = '0')\nORDER BY dataset, series, region, date;\n\nLOAD INTO 's3://vent-data/serve/norway_series.parquet' REPLACE AS\nSELECT s.dataset, regexp_replace(s.dataset_title, ' [0-9]{4}[A-Z0-9]*-[0-9]{4}[A-Z0-9]*$', '') AS dataset_title, s.series, s.name, s.unit, CAST(s.updated AS DATE) AS updated, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', all_varchar = true)) s\nORDER BY dataset, series;\n\nLOAD INTO 's3://vent-data/serve/norway_places.parquet' REPLACE AS\nSELECT p.region, p.name, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/places.csv' WITH (format = 'csv', all_varchar = true)) p\nORDER BY region;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("norway_statistics", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
