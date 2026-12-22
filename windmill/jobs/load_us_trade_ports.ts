// f/data/load_us_trade_ports: US Census: foreign trade by port, the last three months (replace the months).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_trade_ports.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The US Census Bureau's monthly files of trade by port, exports and imports: the
 * last three months it has, or those of US_PORT_MONTHS (`2025-01..2025-06`; from
 * 2013-01 on), and the ports' names (Schedule D). Some 40 MB a month, asked one by
 * one with the pause its robots.txt wants. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_trade_ports_${process.pid}`;
  const url = (ym: string, flow: "ex" | "im") => `https://www.census.gov/trade/downloads/${ym.slice(0, 4)}/Port/${flow}_hs6_m/PORTHS6${flow === "ex" ? "XM" : "MM"}${ym.slice(2, 4)}${ym.slice(5, 7)}.ZIP`;
  const next = (ym: string, by: number) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + by, 1)).toISOString().slice(0, 7);
  const there = async (ym: string) => {
    const r = await fetch(url(ym, "im"), { method: "HEAD", signal: AbortSignal.timeout(60_000) });
    if (r.status === 404) return false;
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url(ym, "im")}`);
    return true;
  };
  let months: string[] = [];
  if (process.env.US_PORT_MONTHS) {
    const [first, last] = process.env.US_PORT_MONTHS.split("..");
    for (let m = first; m <= (last ?? first); m = next(m, 1)) months.push(m);
  } else {
    for (let m = next(new Date().toISOString().slice(0, 7), -1), i = 0; months.length < 3 && i < 8; m = next(m, -1), i++) if (await there(m)) months.unshift(m);
    if (!months.length) throw new Error("no month of US trade in the last eight: the Census moved its files");
  }
  /** Checks that a zip came whole and writes the names inside in capitals, as the
   * Census does in some years and not in others. */
  const named = (body: Uint8Array) => {
    const view = new DataView(body.buffer, body.byteOffset, body.length);
    const end = body.length - 22;
    if (end < 0 || view.getUint32(end, true) !== 0x06054b50) throw new Error(`cut short at ${body.length} bytes`);
    const upper = (at: number, length: number) => {
      for (let i = at; i < at + length; i++) if (body[i] >= 97 && body[i] <= 122) body[i] -= 32;
    };
    for (let at = view.getUint32(end + 16, true), n = view.getUint16(end + 10, true); n > 0; n--) {
      const length = view.getUint16(at + 28, true), local = view.getUint32(at + 42, true);
      upper(at + 46, length);
      upper(local + 30, view.getUint16(local + 26, true));
      at += 46 + length + view.getUint16(at + 30, true) + view.getUint16(at + 32, true);
    }
  };
  for (const ym of months) for (const flow of ["ex", "im"] as const) {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url(ym, flow), { signal: AbortSignal.timeout(900_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const body = new Uint8Array(await r.arrayBuffer());
        named(body);
        await Bun.write(`${dir}/${flow}_${ym}.zip`, body);
        await Bun.sleep(3000);
        break;
      } catch (e) {
        if (tries === 4) throw new Error(`${url(ym, flow)}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  }
  const names = await (await fetch("https://www.census.gov/foreign-trade/schedules/d/dist3.txt")).text();
  const ports = [...names.matchAll(/^,"(\d{4})","([^"]+)"/gm)].map((m) => `${m[1]}\t${m[2].trim()}`);
  if (ports.length < 300) throw new Error(`${ports.length} US ports in Schedule D, over 400 expected`);
  await Bun.write(`${dir}/ports.csv`, ["port_code\tport", ...ports].join("\n") + "\n");
  return { params: { dir, months: months.join(",") }, clean: [dir] };
}

const SQL = "-- US foreign trade in goods by port, month by month since 2013, from the Census\n-- Bureau: airports, seaports and border crossings:\n--   us_trade_ports       each month's exports and imports by port, product (6 digits)\n--                        and country: dollars, and what came or went by sea and air;\n--                        one file a year\n--   us_trade_port_names  the ports' codes (Schedule D)\n-- What is neither by sea nor by air crossed by land, pipeline or post. The files\n-- are downloaded first (windmill/fetch/us_trade_ports.ts). US government work,\n-- public domain.\n\n-- The folder of the downloaded files and their months, comma-separated.\nPARAM dir STRING;\nPARAM months STRING;\n\nFOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/us_trade_ports/${ym}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT 'export' AS flow, rec FROM lines('${dir}/ex_${ym}.zip')\n    UNION ALL SELECT 'import', rec FROM lines('${dir}/im_${ym}.zip')\n  )\n  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, flow, substr(rec, 11, 4) AS port_code, substr(rec, 1, 6) AS hs6, substr(rec, 7, 4) AS country_code,\n         CAST(substr(rec, 21, 15) AS BIGINT) AS usd, CAST(substr(rec, 66, 15) AS BIGINT) AS sea_usd, CAST(substr(rec, 81, 15) AS BIGINT) AS sea_kg, CAST(substr(rec, 36, 15) AS BIGINT) AS air_usd, CAST(substr(rec, 51, 15) AS BIGINT) AS air_kg, now() AS fetched_at\n  FROM t WHERE CAST(substr(rec, 21, 15) AS BIGINT) > 0;\nEND FOR;\n\nFOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/us_trade_ports/${y}.parquet' REPLACE AS\n  SELECT * FROM 's3://vent-data/lake/us_trade_ports/' WHERE year = CAST($y AS INT) ORDER BY port_code, flow, hs6, month, country_code;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/us_trade_port_names.parquet' REPLACE AS\nSELECT p.port_code, p.port, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/ports.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) p\nORDER BY port_code;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_trade_ports", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
