// f/data/load_us_companies: SEC: every figure US listed companies report, and their main lines (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_companies.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** What US listed companies report to the SEC: its nightly archive of every figure
 * in their accounts (1.4 GB, a JSON file a company), turned into two CSVs, with
 * their tickers and, from its last four quarterly sets, their industry and place.
 * A figure is repeated by every filing that prints it: for each period the SEC
 * names in a `frame`, the latest filing is kept, and a proxy statement (14A) only
 * where no accounts have it, as those carry slips such as billions for millions. The SEC wants to know who asks: in
 * Windmill the variable f/data/sec_contact, by hand SEC_CONTACT in
 * r2/sources.env. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { inflateRawSync } = await import("node:zlib");
  const contact = process.env.WM_WORKSPACE
    ? await (await import("windmill-client")).getVariable("f/data/sec_contact")
    : /^SEC_CONTACT=(.+)$/m.exec(await Bun.file("r2/sources.env").text())?.[1]?.trim();
  if (!contact) throw new Error("no contact for the SEC: see windmill/fetch/us_companies.ts");
  const dir = `/tmp/vent_data_us_companies_${process.pid}`;
  const get = async (url: string, missing = false) => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(300);
      try {
        const r = await fetch(url, { headers: { "User-Agent": `vent ${contact}` }, signal: AbortSignal.timeout(900_000) });
        if (missing && r.status === 404) return null;
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return r;
      } catch (e) {
        if (tries === 4) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const clean = (s: unknown) => String(s ?? "").replace(/[\t\r\n"]+/g, " ").trim();

  const tickers = await (await get("https://www.sec.gov/files/company_tickers_exchange.json"))!.json() as { data: [number, string, string, string | null][] };
  await Bun.write(`${dir}/tickers.csv`, ["cik\tname\tticker\texchange", ...tickers.data.map((t) => t.map(clean).join("\t"))].join("\n") + "\n");
  const now = new Date();
  for (let q = now.getUTCFullYear() * 4 + Math.floor(now.getUTCMonth() / 3), found = 0, asked = 0; found < 4 && asked < 7; q--, asked++) {
    const r = await get(`https://www.sec.gov/files/dera/data/financial-statement-data-sets/${Math.floor(q / 4)}q${(q % 4) + 1}.zip`, true);
    if (r) { await Bun.write(`${dir}/set_${found}.zip`, r); found++; }
    if (asked === 6 && found < 4) throw new Error("the SEC's quarterly sets moved");
  }

  await Bun.write(`${dir}/facts.zip`, (await get("https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip"))!);
  const zip = await Bun.file(`${dir}/facts.zip`).bytes();
  await (await import("node:fs/promises")).rm(`${dir}/facts.zip`);
  const view = new DataView(zip.buffer, zip.byteOffset, zip.length);
  const end = zip.length - 22;
  if (view.getUint32(end, true) !== 0x06054b50) throw new Error("companyfacts.zip came cut short");
  const facts = Bun.file(`${dir}/facts.csv`).writer({ highWaterMark: 1 << 22 });
  facts.write("cik\ttaxonomy\tconcept\tunit\tstart\tend\tvalue\tfiscal_year\tfiscal_period\tform\tfiled\tfiling\tframe\n");
  const concepts = new Map<string, string>(), names = ["cik\tname"];
  const text = new TextDecoder();
  let at = view.getUint32(end + 16, true), companies = 0, rows = 0;
  while (at < end && view.getUint32(at, true) === 0x02014b50) {
    const packed = view.getUint16(at + 10, true) !== 0, size = view.getUint32(at + 20, true), local = view.getUint32(at + 42, true);
    const from = local + 30 + view.getUint16(local + 26, true) + view.getUint16(local + 28, true);
    const cik = Number(/^CIK(\d+)\.json$/.exec(text.decode(zip.subarray(at + 46, at + 46 + view.getUint16(at + 28, true))))?.[1]);
    at += 46 + view.getUint16(at + 28, true) + view.getUint16(at + 30, true) + view.getUint16(at + 32, true);
    const body = zip.subarray(from, from + size);
    const c = JSON.parse(text.decode(packed ? inflateRawSync(body) : body)) as { entityName: string; facts?: Record<string, Record<string, { label: string; units: Record<string, Record<string, unknown>[]> }>> };
    if (!c.facts || !cik) continue;
    companies++;
    names.push(`${cik}\t${clean(c.entityName)}`);
    for (const [taxonomy, all] of Object.entries(c.facts)) for (const [concept, f] of Object.entries(all)) {
      const key = `${taxonomy}\t${concept}`;
      if (!concepts.has(key)) concepts.set(key, clean(f.label));
      for (const [unit, list] of Object.entries(f.units)) {
        const frames = new Map<string, string>(), best = new Map<string, Record<string, unknown>>();
        for (const x of list) if (x.frame) frames.set(`${x.start}|${x.end}`, String(x.frame));
        for (const x of list) {
          const period = `${x.start}|${x.end}`, b = best.get(period);
          if (!frames.has(period)) continue;
          const proxy = / 14A/.test(String(x.form)), bProxy = b && / 14A/.test(String(b.form));
          if (!b || (bProxy && !proxy) || (bProxy === proxy && String(x.filed) >= String(b.filed))) best.set(period, x);
        }
        for (const [period, x] of best) {
          facts.write(`${cik}\t${key}\t${clean(unit)}\t${x.start ?? ""}\t${x.end}\t${x.val}\t${x.fy ?? ""}\t${x.fp ?? ""}\t${clean(x.form)}\t${x.filed}\t${x.accn}\t${frames.get(period)}\n`);
          rows++;
        }
      }
    }
    if (companies % 500 === 0) await facts.flush();
  }
  await facts.end();
  if (companies < 10_000) throw new Error(`${companies} companies in the archive, over 10,000 expected`);
  console.error(`${companies} companies, ${rows} figures`);
  await Bun.write(`${dir}/names.csv`, names.join("\n") + "\n");
  await Bun.write(`${dir}/concepts.csv`, ["taxonomy\tconcept\tlabel", ...[...concepts].map(([k, v]) => `${k}\t${v}`)].join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- What the companies listed in the US report to the SEC in their accounts, since\n-- 2009:\n--   us_companies          each company: tickers, industry (SIC), where it is\n--   us_company_facts      every figure of their yearly and quarterly reports, one\n--                         for each period: some 55 million, one row a figure\n--   us_company_concepts   what each accounting concept is (us-gaap, ifrs-full, dei)\n--   us_company_accounts   the main lines side by side by company and period:\n--                         revenue, profit, assets, debt, cash\n-- A figure printed by several filings is kept once, from the latest accounts that\n-- have it; `form` says which, and a proxy statement's (DEF 14A) is not checked as\n-- accounts are and never used for us_company_accounts, which holds companies that\n-- report in dollars. There, a profit over five times the assets, or assets over\n-- 10 trillion dollars, is taken for a slip in the filing and left empty. A flow has `start_date` and `end_date`, a balance only\n-- `end_date`. Companies choose their concepts: revenue has several names, tried in\n-- order for us_company_accounts, and banks may have none. A fourth quarter is\n-- rarely reported alone. The files are made first by windmill/fetch/us_companies.ts.\n-- US government work, public domain.\n\n-- The folder of the prepared files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/us_company_facts.parquet' REPLACE AS\nSELECT CAST(f.cik AS INT) AS cik, f.taxonomy, f.concept, f.unit,\n       CAST(NULLIF(f.start, '') AS DATE) AS start_date, CAST(f.\"end\" AS DATE) AS end_date, CAST(f.value AS DOUBLE) AS value,\n       f.frame, f.form, CAST(f.filed AS DATE) AS filed_on, f.filing, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/facts.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) f\nORDER BY cik, concept, unit, end_date;\n\nLOAD INTO 's3://vent-data/serve/us_company_concepts.parquet' REPLACE AS\nSELECT c.taxonomy, c.concept, NULLIF(c.label, '') AS label, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/concepts.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) c\nORDER BY concept, taxonomy;\n\nLOAD INTO 's3://vent-data/serve/us_companies.parquet' REPLACE AS\nWITH t AS (\n  SELECT CAST(cik AS INT) AS cik, max(name) AS name, string_agg(ticker, ', ' ORDER BY length(ticker), ticker) AS tickers, max(NULLIF(exchange, '')) AS exchange\n  FROM (SELECT * FROM '${dir}/tickers.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) x\n  GROUP BY CAST(cik AS INT)\n),\ns AS (\n  SELECT CAST(cik AS INT) AS cik, NULLIF(sic, '') AS sic, NULLIF(countryba, '') AS country, NULLIF(stprba, '') AS state, NULLIF(cityba, '') AS city,\n         NULLIF(countryinc, '') AS incorporated_in, NULLIF(fye, '') AS fiscal_year_ends\n  FROM (SELECT 0 AS age, * FROM '${dir}/set_0.zip :: sub.txt' WITH (format = 'csv', delimiter = '\\t', all_varchar = true) UNION ALL SELECT 1 AS age, * FROM '${dir}/set_1.zip :: sub.txt' WITH (format = 'csv', delimiter = '\\t', all_varchar = true) UNION ALL SELECT 2 AS age, * FROM '${dir}/set_2.zip :: sub.txt' WITH (format = 'csv', delimiter = '\\t', all_varchar = true) UNION ALL SELECT 3 AS age, * FROM '${dir}/set_3.zip :: sub.txt' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) y\n  QUALIFY row_number() OVER (PARTITION BY cik ORDER BY age, filed DESC) = 1\n)\nSELECT CAST(n.cik AS INT) AS cik, COALESCE(t.name, n.name) AS company, t.tickers, t.exchange, s.sic, s.city, s.state, s.country, s.incorporated_in, s.fiscal_year_ends,\n       now() AS fetched_at\nFROM (SELECT * FROM '${dir}/names.csv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) n\nLEFT JOIN t ON t.cik = CAST(n.cik AS INT)\nLEFT JOIN s ON s.cik = CAST(n.cik AS INT)\nORDER BY cik;\n\nLOAD INTO 's3://vent-data/serve/us_company_accounts.parquet' REPLACE AS\nWITH f AS (\n  SELECT cik, frame, concept, value, end_date, filed_on,\n         CASE WHEN regexp_matches(frame, '^CY[0-9]{4}$') THEN 'year' WHEN frame LIKE '%I' THEN 'balance' ELSE 'quarter' END AS kind\n  FROM 's3://vent-data/serve/us_company_facts.parquet'\n  WHERE form NOT LIKE '% 14A' AND unit IN ('USD', 'USD/shares') AND taxonomy IN ('us-gaap', 'ifrs-full') AND concept IN (\n    'RevenueFromContractWithCustomerExcludingAssessedTax', 'RevenueFromContractWithCustomerIncludingAssessedTax', 'Revenues', 'SalesRevenueNet', 'Revenue',\n    'OperatingIncomeLoss', 'NetIncomeLoss', 'ProfitLoss', 'EarningsPerShareDiluted', 'DilutedEarningsLossPerShare', 'NetCashProvidedByUsedInOperatingActivities',\n    'CashFlowsFromUsedInOperatingActivities', 'PaymentsToAcquirePropertyPlantAndEquipment', 'ResearchAndDevelopmentExpense',\n    'Assets', 'Liabilities', 'StockholdersEquity', 'Equity', 'CashAndCashEquivalentsAtCarryingValue', 'CashAndCashEquivalents', 'LongTermDebt', 'LongTermDebtNoncurrent')\n),\nflows AS (\n  SELECT cik, kind AS period, frame, max(end_date) AS end_date, max(filed_on) AS filed_on,\n         COALESCE(max(CASE WHEN concept = 'Revenues' THEN value END), max(CASE WHEN concept = 'RevenueFromContractWithCustomerExcludingAssessedTax' THEN value END),\n                  max(CASE WHEN concept = 'RevenueFromContractWithCustomerIncludingAssessedTax' THEN value END), max(CASE WHEN concept = 'SalesRevenueNet' THEN value END),\n                  max(CASE WHEN concept = 'Revenue' THEN value END)) AS revenue_usd,\n         max(CASE WHEN concept = 'OperatingIncomeLoss' THEN value END) AS operating_income_usd,\n         COALESCE(max(CASE WHEN concept = 'NetIncomeLoss' THEN value END), max(CASE WHEN concept = 'ProfitLoss' THEN value END)) AS net_income_usd,\n         COALESCE(max(CASE WHEN concept = 'EarningsPerShareDiluted' THEN value END), max(CASE WHEN concept = 'DilutedEarningsLossPerShare' THEN value END)) AS diluted_eps_usd,\n         COALESCE(max(CASE WHEN concept = 'NetCashProvidedByUsedInOperatingActivities' THEN value END), max(CASE WHEN concept = 'CashFlowsFromUsedInOperatingActivities' THEN value END)) AS operating_cash_flow_usd,\n         max(CASE WHEN concept = 'PaymentsToAcquirePropertyPlantAndEquipment' THEN value END) AS capital_spending_usd,\n         max(CASE WHEN concept = 'ResearchAndDevelopmentExpense' THEN value END) AS research_usd\n  FROM f WHERE kind <> 'balance'\n  GROUP BY cik, kind, frame\n),\nbalances AS (\n  SELECT cik, end_date,\n         max(CASE WHEN concept = 'Assets' THEN value END) AS assets_usd, max(CASE WHEN concept = 'Liabilities' THEN value END) AS liabilities_usd,\n         COALESCE(max(CASE WHEN concept = 'StockholdersEquity' THEN value END), max(CASE WHEN concept = 'Equity' THEN value END)) AS equity_usd,\n         COALESCE(max(CASE WHEN concept = 'CashAndCashEquivalentsAtCarryingValue' THEN value END), max(CASE WHEN concept = 'CashAndCashEquivalents' THEN value END)) AS cash_usd,\n         COALESCE(max(CASE WHEN concept = 'LongTermDebt' THEN value END), max(CASE WHEN concept = 'LongTermDebtNoncurrent' THEN value END)) AS long_term_debt_usd\n  FROM f WHERE kind = 'balance'\n  GROUP BY cik, end_date\n)\nSELECT l.cik, l.period, l.frame, l.end_date, l.filed_on, l.revenue_usd, l.operating_income_usd,\n       CASE WHEN abs(l.net_income_usd) > 1e9 AND abs(l.net_income_usd) > 5 * b.assets_usd THEN NULL ELSE l.net_income_usd END AS net_income_usd, l.diluted_eps_usd, l.operating_cash_flow_usd,\n       l.capital_spending_usd, l.research_usd, CASE WHEN b.assets_usd < 1e13 THEN b.assets_usd END AS assets_usd, b.liabilities_usd, b.equity_usd, b.cash_usd, b.long_term_debt_usd, now() AS fetched_at\nFROM flows l LEFT JOIN balances b ON b.cik = l.cik AND b.end_date = l.end_date\nORDER BY cik, period, end_date;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_companies", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
