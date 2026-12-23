// f/data/load_siconfi: Treasury: the accounts of every city and state, the last year due.
// The SQL is a copy of ~/remote/vent-data/pipelines/siconfi.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The yearly accounts (DCA) every Brazilian city and state sends the Treasury, asked
 * one by one, as its API answers no more, and once a second, as it asks: the last
 * year due, or those of SICONFI_YEARS (`2020` or `2018..2020`, from 2014 on, for 2013
 * has other accounts). Some 5,600 bodies, an hour and a half a year; one that has not
 * reported has no rows. SICONFI_DIR names a folder to keep, where a run cut short goes
 * on from. Kept are revenue, spending by kind and by purpose, and a few lines of the
 * balance; the federal government is left out. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { appendFile, mkdir } = await import("node:fs/promises");
  const api = "https://apidatalake.tesouro.gov.br/ords/siconfi/tt/";
  let turn = 0;
  const ask = async (query: string) => {
    for (let tries = 1; ; tries++) {
      const wait = (turn = Math.max(turn + 1000, Date.now())) - Date.now();
      await Bun.sleep(wait);
      try {
        const r = await fetch(api + query, { signal: AbortSignal.timeout(90_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return (await r.json()) as { items: Record<string, any>[]; hasMore: boolean };
      } catch (e) {
        if (tries === 8) throw new Error(`Siconfi, ${query}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const now = new Date(), [first, last] = (process.env.SICONFI_YEARS ?? String(now.getUTCFullYear() - (now.getUTCMonth() < 4 ? 2 : 1))).split("..").map(Number);
  const bodies: Record<string, any>[] = [];
  for (let page = await ask("entes"); ; page = await ask(`entes?offset=${bodies.length}`)) {
    bodies.push(...page.items);
    if (!page.hasMore) break;
  }
  const asked = bodies.filter((b) => String(b.cod_ibge).length > 1);
  if (asked.length < 5500) throw new Error(`${asked.length} cities and states in Siconfi's list, some 5600 expected`);
  const dir = process.env.SICONFI_DIR ?? `/tmp/vent_data_siconfi_${process.pid}`, years: number[] = [];
  await mkdir(dir, { recursive: true });
  const parts: Record<string, string> = { "DCA-Anexo I-C": "revenue", "DCA-Anexo I-D": "spending by kind", "DCA-Anexo I-E": "spending by purpose", "DCA-Anexo I-AB": "balance" };
  const stages: Record<string, string> = { "Receitas Brutas Realizadas": "collected", "Receitas Realizadas": "collected", "Deduções da Receita": "less other", "Deduções - FUNDEB": "less FUNDEB", "Deduções - Transferências Constitucionais": "less passed on", "Outras Deduções da Receita": "less other", "Despesas Empenhadas": "committed", "Despesas Liquidadas": "delivered", "Despesas Pagas": "paid" };
  const lines = /^(1\.0\.0|1\.1\.1\.0|2\.1\.0|2\.2\.0|2\.1\.2\.0|2\.2\.2\.0|2\.3\.0)[.0]* /;
  const clean = (x: unknown) => String(x ?? "").replace(/[;"\r\n]+/g, " ").trim();
  for (let year = first; year <= (last ?? first); year++) {
    const file = `${dir}/${year}.csv`, had = new Set<string>();
    if (await Bun.file(file).exists()) for (const line of (await Bun.file(file).text()).split("\n").slice(1)) if (line) had.add(line.slice(0, line.indexOf(";")));
    if (!had.size) await Bun.write(file, "id;uf;people;part;stage;account_code;account;brl\n");
    const left = asked.filter((b) => !had.has(String(b.cod_ibge)));
    let reported = had.size;
    await Promise.all([1, 2, 3, 4].map(async () => {
      for (let b = left.shift(); b; b = left.shift()) {
        const items: Record<string, any>[] = [];
        for (let more = true; more; ) {
          const got = await ask(`dca?an_exercicio=${year}&id_ente=${b.cod_ibge}&offset=${items.length}`);
          items.push(...got.items);
          more = got.hasMore && got.items.length > 0;
        }
        const rows = items.flatMap((x) => {
          const part = parts[x.anexo], stage = part === "balance" ? "at year's end" : stages[x.coluna];
          if (!part || !stage || (part === "balance" && !lines.test(x.conta))) return [];
          return [[b!.cod_ibge, b!.uf, x.populacao, part, stage, x.cod_conta, x.conta, x.valor].map(clean).join(";")];
        });
        if (rows.length) reported++, await appendFile(file, rows.join("\n") + "\n");
      }
    }));
    if (reported < 1000) throw new Error(`${reported} cities and states have accounts of ${year}: too few`);
    years.push(year);
  }
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}

const SQL = "-- What every Brazilian city and state collects, spends and owes, year by year since\n-- 2014, from the yearly accounts (DCA) each sends the Treasury (Siconfi):\n--   city_accounts    every line kept, one serving file a year\n--   city_finances    one row per city or state and year, the lines people ask for\n-- In city_finances revenue is what is left after what is passed on by law\n-- (FUNDEB, the cities' share of state taxes), and moves between two arms of the\n-- same government are left out of revenue and spending. Own taxes have overdue tax,\n-- fines and interest in them, which until 2017 were accounts apart. Spending is what was\n-- committed, `spent_brl`, and what was paid, `paid_brl`; the purposes and kinds are\n-- committed. `people` is the health ministry's estimate for the year, as the one the\n-- Treasury gives is years old. A body that has not reported a year has no row, and what it reports is\n-- not audited: a few have lines that are plainly wrong, kept as they came. `doubtful`\n-- marks those whose revenue is missing, or under half or over twice their spending. Reais of the year. The\n-- accounts are asked first, one body at a time (windmill/fetch/siconfi.ts).\n-- Brazilian federal open data.\n\n-- The folder of the prepared files and their years, comma-separated.\nPARAM dir STRING;\nPARAM years STRING;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (year)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/city_accounts/${year}.parquet' REPLACE AS\n  SELECT CAST($year AS INT) AS year, CAST(a.id AS INT) AS body_id, CASE WHEN length(a.id) = 7 THEN 'city' ELSE 'state' END AS body_kind,\n         coalesce(m.municipality, s.state) AS body, a.uf, a.part, a.stage, a.account_code, a.account, CAST(a.brl AS DOUBLE) AS brl, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) a\n  LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON CAST(m.municipality_id AS VARCHAR) = a.id\n  LEFT JOIN (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS id, min(state) AS state FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)) s ON s.id = a.id\n  WHERE length(a.id) IN (2, 7)\n  ORDER BY body_id, part, stage, account_code;\n  LOAD INTO 's3://vent-data/lake/city_finances/${year}.parquet' REPLACE AS\n  WITH p AS (\n    SELECT a.id, CAST(a.people AS BIGINT) AS people, a.part, a.stage, a.account, substr(a.account_code, 1, 12) AS long_code,\n           CASE WHEN a.part IN ('revenue', 'balance') THEN substr(a.account_code, 1, 9) ELSE substr(a.account_code, 1, 7) END AS code,\n           CASE WHEN a.stage LIKE 'less %' THEN -abs(CAST(a.brl AS DOUBLE)) ELSE CAST(a.brl AS DOUBLE) END AS brl\n    FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) a\n    WHERE length(a.id) IN (2, 7)\n  )\n  SELECT CAST($year AS INT) AS year, id, max(people) AS people,\n         sum(CASE WHEN part = 'revenue' AND code IN ('RO1.0.0.0', 'RO2.0.0.0') THEN brl END) AS revenue_brl,\n         sum(CASE WHEN part = 'revenue' AND (code = 'RO1.1.0.0' OR (CAST($year AS INT) < 2018 AND long_code IN ('RO1.9.1.1.00', 'RO1.9.1.3.00', 'RO1.9.3.1.00'))) THEN brl END) AS own_taxes_brl,\n         sum(CASE WHEN part = 'revenue' AND code = 'RO1.7.0.0' THEN brl END) AS transfers_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE 'Despesas%Exceto%' THEN brl END) AS spent_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'paid' AND account LIKE 'Despesas%Exceto%' THEN brl END) AS paid_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '10 - %' THEN brl END) AS health_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '12 - %' THEN brl END) AS education_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '06 - %' THEN brl END) AS policing_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '08 - %' THEN brl END) AS social_care_brl,\n         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '01 - %' THEN brl END) AS legislature_brl,\n         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code = 'DO3.1.0' THEN brl WHEN part = 'spending by kind' AND stage = 'committed' AND account LIKE '3.1.91.00%' THEN -brl END) AS payroll_brl,\n         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code = 'DO4.4.0' THEN brl WHEN part = 'spending by kind' AND stage = 'committed' AND account LIKE '4.4.91.00%' THEN -brl END) AS investment_brl,\n         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code IN ('DO3.2.0', 'DO4.6.0') THEN brl END) AS debt_service_brl,\n         sum(CASE WHEN part = 'balance' AND account LIKE '2._.2.0.0.00.00 - %' THEN brl END) AS loans_brl,\n         sum(CASE WHEN part = 'balance' AND account LIKE '1.1.1.0.0.00.00 - %' THEN brl END) AS cash_brl\n  FROM p GROUP BY id;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/city_finances.parquet' REPLACE AS\nWITH c AS (\n  SELECT year, CAST(municipality_id AS VARCHAR) AS id, sum(people) AS people FROM 's3://vent-data/serve/population_ages.parquet' WHERE year >= 2014 GROUP BY year, CAST(municipality_id AS VARCHAR)\n),\npeople AS (SELECT year, id, people FROM c UNION ALL SELECT year, substr(id, 1, 2), sum(people) FROM c GROUP BY year, substr(id, 1, 2))\nSELECT f.year, CAST(f.id AS INT) AS body_id, CASE WHEN length(f.id) = 7 THEN 'city' ELSE 'state' END AS body_kind, coalesce(m.municipality, s.state) AS body, coalesce(m.uf, s.uf) AS uf, coalesce(p.people, f.people) AS people,\n       f.revenue_brl, f.own_taxes_brl, f.transfers_brl, f.spent_brl, f.paid_brl, f.health_brl, f.education_brl, f.policing_brl, f.social_care_brl, f.legislature_brl,\n       f.payroll_brl, f.investment_brl, f.debt_service_brl, f.loans_brl, f.cash_brl,\n       coalesce(f.revenue_brl NOT BETWEEN 0.5 * f.spent_brl AND 2 * f.spent_brl, true) AS doubtful, now() AS fetched_at\nFROM 's3://vent-data/lake/city_finances/' f\nLEFT JOIN people p ON p.year = f.year AND p.id = f.id\nLEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON CAST(m.municipality_id AS VARCHAR) = f.id\nLEFT JOIN (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS id, min(state) AS state, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)) s ON s.id = f.id\nORDER BY body_id, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("siconfi", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
