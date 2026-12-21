// f/data/load_us_trade: US Census: foreign trade by product and country, the last three months (replace the months).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_trade.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The US Census Bureau's full monthly trade files, exports and imports: the last
 * three months it has, as it corrects them, or those of US_TRADE_MONTHS
 * (`2025-01` or `2025-01..2025-06`; from 2013-01 on). Some 400 MB a month. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_trade_${process.pid}`;
  const url = (ym: string, flow: "ex" | "im") => `https://www.census.gov/trade/downloads/${ym.slice(0, 4)}/Merch/${flow}_m/${flow === "ex" ? "EXDB" : "IMDB"}${ym.slice(2, 4)}${ym.slice(5, 7)}.ZIP`;
  const next = (ym: string, by: number) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + by, 1)).toISOString().slice(0, 7);
  const there = async (ym: string) => {
    const r = await fetch(url(ym, "im"), { method: "HEAD", signal: AbortSignal.timeout(60_000) });
    if (r.status === 404) return false;
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url(ym, "im")}`);
    return true;
  };
  let months: string[] = [];
  if (process.env.US_TRADE_MONTHS) {
    const [first, last] = process.env.US_TRADE_MONTHS.split("..");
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
  return { params: { dir, months: months.join(","), latest: months.at(-1)! }, clean: [dir] };
}

const SQL = "-- US foreign trade in goods, month by month, from the Census Bureau's full files,\n-- which begin in 2013:\n--   us_trade_monthly        exports and imports by product (10 digits: Schedule B\n--                           for exports, HTS for imports) and country: dollars,\n--                           quantity, weight, and the duty charged; one file a year\n--   us_trade_products       the same by month and product (6 digits, which every\n--                           country shares, Brazil's NCM too), all years\n--   us_trade_countries      the same by month and country alone\n--   us_trade_codes          what each code of 2, 4 and 6 digits is\n--   us_trade_country_names  the Census's country codes\n-- Exports count foreign goods sent on; imports are all goods as they arrive\n-- (general imports), valued without freight. Duty falls on what is released for\n-- use (`released_usd`), so the average rate is duty over that. Weight is only of\n-- goods that came or went by air or sea. The months' files are downloaded first\n-- (windmill/fetch/us_trade.ts). US government work, public domain.\n\n-- The folder of the downloaded files, their months, comma-separated, and the last.\nPARAM dir STRING;\nPARAM months STRING;\nPARAM latest STRING;\n\nFOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/us_trade/${ym}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT 'export' AS flow, substr(rec, 2, 10) AS code, substr(rec, 12, 4) AS country_code, CAST(substr(rec, 69, 15) AS BIGINT) AS usd, CAST(substr(rec, 39, 15) AS BIGINT) AS quantity,\n           CAST(substr(rec, 99, 15) AS BIGINT) + CAST(substr(rec, 129, 15) AS BIGINT) AS air_sea_kg, CAST(NULL AS BIGINT) AS released_usd, CAST(NULL AS BIGINT) AS duty_usd\n    FROM lines('${dir}/ex_${ym}.zip :: EXP_DETL.TXT')\n    UNION ALL\n    SELECT 'import', substr(rec, 1, 10), substr(rec, 11, 4), CAST(substr(rec, 179, 15) AS BIGINT), CAST(substr(rec, 149, 15) AS BIGINT), CAST(substr(rec, 239, 15) AS BIGINT) + CAST(substr(rec, 284, 15) AS BIGINT), CAST(substr(rec, 74, 15) AS BIGINT), CAST(substr(rec, 104, 15) AS BIGINT)\n    FROM lines('${dir}/im_${ym}.zip :: IMP_DETL.TXT')\n  )\n  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, flow, code, country_code,\n         sum(usd) AS usd, sum(quantity) AS quantity, sum(air_sea_kg) AS air_sea_kg, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd,\n         now() AS fetched_at\n  FROM t\n  GROUP BY flow, code, country_code\n  HAVING sum(usd) > 0 OR sum(released_usd) > 0;\nEND FOR;\n\nFOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/us_trade_monthly/${y}.parquet' REPLACE AS\n  SELECT * FROM 's3://vent-data/lake/us_trade/' WHERE year = CAST($y AS INT) ORDER BY code, flow, month, country_code;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/us_trade_products.parquet' REPLACE AS\nSELECT substr(code, 1, 6) AS hs6, flow, month, sum(usd) AS usd, sum(air_sea_kg) AS air_sea_kg, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd,\n       max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/us_trade_monthly/'\nGROUP BY substr(code, 1, 6), flow, month\nORDER BY hs6, flow, month;\n\nLOAD INTO 's3://vent-data/serve/us_trade_countries.parquet' REPLACE AS\nSELECT country_code, flow, month, sum(usd) AS usd, sum(released_usd) AS released_usd, sum(duty_usd) AS duty_usd, max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/us_trade_monthly/'\nGROUP BY country_code, flow, month\nORDER BY country_code, flow, month;\n\nLOAD INTO 's3://vent-data/serve/us_trade_codes.parquet' REPLACE AS\nSELECT trim(substr(rec, 1, 6)) AS code, length(trim(substr(rec, 1, 6))) AS digits, trim(substr(rec, 7, 150)) AS name, now() AS fetched_at\nFROM lines('${dir}/ex_${latest}.zip :: HSDESC.TXT')\nWHERE trim(rec) <> ''\nORDER BY code;\n\nLOAD INTO 's3://vent-data/serve/us_trade_country_names.parquet' REPLACE AS\nSELECT substr(rec, 1, 4) AS country_code, trim(substr(rec, 12, 50)) AS country, now() AS fetched_at\nFROM lines('${dir}/ex_${latest}.zip :: COUNTRY.TXT')\nWHERE trim(rec) <> ''\nORDER BY country_code;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_trade", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
