// f/data/load_france_fuel: France: fuel prices by station now, by department since 2007 (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/france_fuel.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** What France's stations charge: the feed of now, and the year's file of every
 * change (FRANCE_FUEL_YEARS=2007..2025 loads other years; in January last year's
 * too, and the new one once it is there), which is read here as the
 * year is one XML of hundreds of megabytes. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_fuel_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const base = "https://donnees.roulez-eco.fr/opendata";
  const unpack = async (path: string, name: string) => {
    for (const [cmd, what] of [[["curl", "-fsSL", "--retry", "5", "--retry-all-errors", "-m", "900", "-o", `${dir}/${name}.zip`, `${base}/${path}`], "download"], [["python3", "-I", "-c", "import sys,zipfile;z=zipfile.ZipFile(sys.argv[1]);n=z.namelist();assert len(n)==1;open(sys.argv[2],'wb').write(z.read(n[0]))", `${dir}/${name}.zip`, `${dir}/${name}.xml`], "unzip"]] as [string[], string][]) {
      const p = Bun.spawnSync(cmd);
      if (p.exitCode !== 0) throw new Error(`${path}: ${what}: ${p.stderr.toString().slice(-300)}`);
    }
    return new TextDecoder("latin1").decode(await Bun.file(`${dir}/${name}.xml`).arrayBuffer());
  };
  const q = (s: string) => `"${s.replaceAll("&amp;", "&").replaceAll("&apos;", "'").replaceAll("&quot;", '"').replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll('"', '""').replace(/\s+/g, " ").trim()}"`;
  const at = (head: string, k: string) => head.match(new RegExp(` ${k}="([^"]*)"`))?.[1] ?? "";
  const stations = function* (xml: string) {
    for (let i = xml.indexOf("<pdv "); i >= 0; ) {
      const end = xml.indexOf("</pdv>", i), close = xml.indexOf(">", i);
      if (end < 0) break;
      yield [xml.slice(i, close), xml.slice(close + 1, end)];
      i = xml.indexOf("<pdv ", end);
    }
  };
  const PRICE = /<prix nom="([^"]*)" id="\d+" maj="([^"]*)" valeur="([^"]*)"/g;
  const now = ["station,postal_code,road,latitude,longitude,address,city,open_24h,fuel,updated,price"];
  for (const [head, body] of stations(await unpack("instantane", "now")))
    for (const m of body.matchAll(PRICE))
      now.push([at(head, "id"), at(head, "cp"), at(head, "pop"), at(head, "latitude"), at(head, "longitude"), q(body.match(/<adresse>([^<]*)/)?.[1] ?? ""), q(body.match(/<ville>([^<]*)/)?.[1] ?? ""), /automate-24-24="1"/.test(body), m[1], m[2].replace("T", " "), m[3]].join(","));
  if (now.length < 20_000) throw new Error(`${now.length} prices in the feed, 30,000 expected`);
  await Bun.write(`${dir}/now.csv`, now.join("\n") + "\n");
  const today = new Date(), january = today.getUTCMonth() === 0, year = today.getUTCFullYear();
  const [first, last = first] = (process.env.FRANCE_FUEL_YEARS ?? (january ? `${year - 1}..${year}` : `${year}`)).split("..");
  const years: string[] = [];
  for (let y = Number(first); y <= Number(last); y++) {
    if (january && y === year && !(await fetch(`${base}/annee/${y}`, { signal: AbortSignal.timeout(120_000) })).headers.get("content-type")?.includes("zip")) continue; // a year not there is a page
    const out = Bun.file(`${dir}/${y}.csv`).writer({ highWaterMark: 1 << 22 });
    out.write("station,postal_code,fuel,updated,price\n");
    let n = 0;
    for (const [head, body] of stations(await unpack(`annee/${y}`, "year")))
      for (const m of body.matchAll(PRICE)) { out.write(`${at(head, "id")},${at(head, "cp")},${m[1]},${m[2].replace("T", " ")},${m[3]}\n`); n++; }
    await out.end();
    if (n === 0 && january && y === year) continue;
    if (n < 5000 && !(january && y === year)) throw new Error(`${y}: ${n} prices only`);
    years.push(String(y));
    console.error(`${y}: ${n} prices`);
  }
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}

const SQL = "-- What fuel costs in France, from the prices stations must report to the State:\n--   france_fuel_prices   what each station charges now for each fuel\n--   france_fuel_history  each department's average by month and fuel since 2007\n-- Gazole is diesel, SP95 and SP98 petrol, E10 petrol with 10% ethanol, E85 with up\n-- to 85%, GPLc LPG. The source names no brand. The history averages each station's\n-- month, then the stations, so one that changes its price daily weighs as much as\n-- one that does not. Euros a litre. Downloaded first (windmill/fetch/\n-- france_fuel.ts). Licence Ouverte, Ministry of the Economy.\n\n-- The folder of the files, and the years to put in the history.\nPARAM dir STRING;\nPARAM years STRING;\n\nLOAD INTO 's3://vent-data/serve/france_fuel_prices.parquet' REPLACE AS\nSELECT CAST(n.station AS BIGINT) AS station_id, n.fuel, CAST(n.price AS DOUBLE) AS eur_litre, CAST(n.updated AS TIMESTAMP) AS updated, n.address, n.city, n.postal_code, CASE WHEN n.postal_code LIKE '97%' THEN substr(n.postal_code, 1, 3) ELSE substr(n.postal_code, 1, 2) END AS department,\n       n.road = 'A' AS motorway, n.open_24h = 'true' AS open_24h, TRY_CAST(n.latitude AS DOUBLE) / 100000 AS latitude, TRY_CAST(n.longitude AS DOUBLE) / 100000 AS longitude, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/now.csv' WITH (format = 'csv', all_varchar = true)) n\nORDER BY department, fuel, eur_litre;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/france_fuel/${y}.parquet' REPLACE AS\n  WITH p AS (\n    SELECT station, fuel, CASE WHEN postal_code LIKE '97%' THEN substr(postal_code, 1, 3) ELSE substr(postal_code, 1, 2) END AS department, CAST(substr(updated, 1, 7) || '-01' AS DATE) AS month, CASE WHEN CAST(price AS DOUBLE) > 20 THEN CAST(price AS DOUBLE) / 1000 ELSE CAST(price AS DOUBLE) END AS price\n    FROM (SELECT * FROM '${dir}/${y}.csv' WITH (format = 'csv', all_varchar = true)) r WHERE TRY_CAST(price AS DOUBLE) > 0\n  )\n  SELECT month, department, fuel, avg(price) AS eur_litre, count(*) AS stations, now() AS fetched_at\n  FROM (SELECT station, fuel, department, month, avg(price) AS price FROM p WHERE price BETWEEN 0.3 AND 4 GROUP BY station, fuel, department, month) m\n  GROUP BY month, department, fuel;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/france_fuel_history.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/france_fuel/' ORDER BY fuel, department, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("france_fuel", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
