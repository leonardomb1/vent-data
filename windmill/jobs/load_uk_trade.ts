// f/data/load_uk_trade: HMRC: UK trade by product and country, the last three months (replace the months).
// The SQL is a copy of ~/remote/vent-data/pipelines/uk_trade.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The UK's trade in goods from HM Revenue & Customs' API: the last three months it
 * has, or those of UK_TRADE_MONTHS (`2025-01..2025-06`; from 2000-01 on), added up
 * over ports. Each month is then checked against the API's own totals. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const api = "https://api.uktradeinfo.com/";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        await Bun.sleep(1000);
        return (await r.json()) as { value: Record<string, number | string | null>[]; "@odata.nextLink"?: string };
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 10_000);
      }
    }
  };
  const apply = (s: string) => `${api}OTS?$apply=${encodeURIComponent(s)}`;
  const next = (ym: string, by: number) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + by, 1)).toISOString().slice(0, 7);
  const totals = async (ym: string) => (await get(apply(`filter(MonthId eq ${ym.replace("-", "")})/groupby((MonthId,FlowTypeId),aggregate(Value with sum as V))`))).value;
  const months: string[] = [];
  if (process.env.UK_TRADE_MONTHS) {
    const [first, last] = process.env.UK_TRADE_MONTHS.split("..");
    for (let m = first; m <= (last ?? first); m = next(m, 1)) months.push(m);
  } else {
    for (let m = next(new Date().toISOString().slice(0, 7), -1), i = 0; months.length < 3 && i < 8; m = next(m, -1), i++) if ((await totals(m)).length) months.unshift(m);
    if (!months.length) throw new Error("no month of UK trade in the last eight: the API changed");
  }
  const dir = `/tmp/vent_data_uk_trade_${process.pid}`;
  const countries = (await get(`${api}Country`)).value;
  if (countries.length < 200) throw new Error(`${countries.length} countries in the UK's list, over 200 expected`);
  await Bun.write(`${dir}/countries.csv`, ["id\tcode\tcountry", ...countries.map((c) => [c.CountryId, c.CountryCodeAlpha ?? "", c.CountryName].map((x) => String(x).trim()).join("\t"))].join("\n") + "\n");
  for (const m of months) {
    const out = ["flow\tcommodity\tcountry\tgbp\tkg"], sum = new Map<string, number>(), want = await totals(m);
    if (!want.length) throw new Error(`the UK has no trade for ${m}`);
    for (const { FlowTypeId } of want) {
      let url: string | undefined = apply(`filter(MonthId eq ${m.replace("-", "")} and FlowTypeId eq ${FlowTypeId})/groupby((MonthId,FlowTypeId,CommodityId,CountryId),aggregate(Value with sum as V,NetMass with sum as M))`);
      while (url) {
        const page = await get(url);
        for (const r of page.value) {
          out.push([FlowTypeId, r.CommodityId, r.CountryId, r.V ?? 0, r.M ?? ""].join("\t"));
          sum.set(String(FlowTypeId), (sum.get(String(FlowTypeId)) ?? 0) + Number(r.V ?? 0));
        }
        url = page["@odata.nextLink"];
      }
    }
    for (const w of want) {
      const got = sum.get(String(w.FlowTypeId)) ?? 0;
      if (Math.abs(got - Number(w.V)) > 1) throw new Error(`UK trade of ${m}, flow ${w.FlowTypeId}: ${got} pounds read, ${w.V} published`);
    }
    await Bun.write(`${dir}/${m}.csv`, out.join("\n") + "\n");
  }
  return { params: { dir, months: months.join(",") }, clean: [dir] };
}

const SQL = "-- The UK's trade in goods month by month since 2018, from HM Revenue & Customs:\n--   uk_trade            imports and exports by product (6 digits) and country:\n--                       pounds and kg; one file a year\n--   uk_trade_countries  the same by month and country alone, all years\n-- A NULL product is trade whose code is kept secret or that is too small to be\n-- told apart. Imports are valued as they arrive (CIF), exports as they leave (FOB).\n-- Trade with the EU was gathered another way before 2021 (exports) and 2022\n-- (imports), so those years do not compare well. The months are asked first by\n-- windmill/fetch/uk_trade.ts and checked against the published totals. Open\n-- Government Licence v3.0.\n\n-- The folder of the prepared files and their months, comma-separated.\nPARAM dir STRING;\nPARAM months STRING;\n\nFOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/uk_trade/${ym}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT CASE WHEN u.flow IN ('1', '3') THEN 'import' ELSE 'export' END AS flow, CAST(u.commodity AS INT) AS commodity, u.country AS id,\n           CAST(u.gbp AS DOUBLE) AS gbp, CAST(NULLIF(u.kg, '') AS DOUBLE) AS kg\n    FROM (SELECT * FROM '${dir}/${ym}.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) u\n  )\n  SELECT CAST(substr($ym, 1, 4) AS INT) AS year, CAST($ym || '-01' AS DATE) AS month, t.flow, NULLIF(c.code, '') AS country, max(c.country) AS country_name,\n         CASE WHEN t.commodity >= 1000000 THEN substr(lpad(CAST(t.commodity AS VARCHAR), 8, '0'), 1, 6) END AS hs6,\n         sum(t.gbp) AS gbp, sum(t.kg) AS kg, now() AS fetched_at\n  FROM t LEFT JOIN (SELECT * FROM '${dir}/countries.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) c ON c.id = t.id\n  GROUP BY t.flow, NULLIF(c.code, ''), CASE WHEN t.commodity >= 1000000 THEN substr(lpad(CAST(t.commodity AS VARCHAR), 8, '0'), 1, 6) END;\nEND FOR;\n\nFOR EACH ROW OF (SELECT DISTINCT substr(m, 1, 4) AS y FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/uk_trade/${y}.parquet' REPLACE AS\n  SELECT * FROM 's3://vent-data/lake/uk_trade/' WHERE year = CAST($y AS INT) ORDER BY country, flow, hs6, month;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/uk_trade_countries.parquet' REPLACE AS\nSELECT country, max(country_name) AS country_name, flow, month, sum(gbp) AS gbp, sum(kg) AS kg, max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/uk_trade/'\nGROUP BY country, flow, month\nORDER BY country, flow, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("uk_trade", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
