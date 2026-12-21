// f/data/load_us_treasury: US Treasury: bond yields (merge), federal debt and monthly budget (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_treasury.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The US Treasury's daily yields, debt and monthly budget, each as one CSV. The
 * yield files' columns change over the years, so they are turned to one line a
 * maturity: this year and the last, or every year from YIELDS_FROM (1990 on). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_treasury_${process.pid}`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(60_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return r;
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const now = new Date().getUTCFullYear();
  const yields = ["date,maturity,months,pct"];
  for (let y = Number(process.env.YIELDS_FROM ?? now - 1); y <= now; y++) {
    const text = await (await get(`https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/${y}/all?type=daily_treasury_yield_curve&_format=csv`)).text();
    const [head, ...rows] = text.trim().split(/\r?\n/).map((l) => l.replaceAll('"', "").split(","));
    if (head?.[0] !== "Date") { if (y === now) continue; throw new Error(`no yields for ${y}: the Treasury's page changed`); }
    const terms = head.map((h) => /^([\d.]+) (Mo|Month|Yr)$/.exec(h));
    terms.forEach((t, i) => { if (i && !t) throw new Error(`unknown maturity "${head[i]}" in ${y}`); });
    for (const r of rows) {
      const [m, d, yy] = r[0].split("/");
      terms.forEach((t, i) => {
        if (!t || !r[i] || r[i] === "N/A") return;
        const months = Number(t[1]) * (t[2] === "Yr" ? 12 : 1);
        yields.push(`${yy}-${m}-${d},${months < 12 ? `${t[1]} month` : `${t[1]} year`},${months},${r[i]}`);
      });
    }
  }
  await Bun.write(`${dir}/yields.csv`, yields.join("\n") + "\n");
  const api = async (path: string, fields: string[], to: string) => {
    const out = [fields.join(";")];
    for (let page = 1, pages = 1; page <= pages; page++) {
      const j = await (await get(`https://api.fiscaldata.treasury.gov/services/api/fiscal_service/${path}?sort=record_date,src_line_nbr&page[size]=10000&page[number]=${page}`)).json();
      pages = j.meta["total-pages"];
      for (const d of j.data) out.push(fields.map((f) => (d[f] === "null" || d[f] == null ? "" : String(d[f]).replaceAll(";", ","))).join(";"));
      if (page === pages && out.length - 1 !== j.meta["total-count"]) throw new Error(`${path}: ${out.length - 1} lines of ${j.meta["total-count"]}`);
    }
    await Bun.write(`${dir}/${to}.csv`, out.join("\n") + "\n");
  };
  await api("v2/accounting/od/debt_to_penny", ["record_date", "debt_held_public_amt", "intragov_hold_amt", "tot_pub_debt_out_amt"], "debt");
  await api("v1/accounting/mts/mts_table_9", ["record_date", "record_type_cd", "data_type_cd", "sequence_number_cd", "classification_desc", "current_month_rcpt_outly_amt", "current_fytd_rcpt_outly_amt", "record_fiscal_year"], "budget");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- The US Treasury:\n--   us_treasury_yields  what its bonds yield each business day since 1990, by time\n--                       to maturity, in % a year (merged; revisions replace)\n--   us_federal_debt     the federal debt to the cent each business day since 1993\n--   us_federal_budget   what the government took in and spent each month since\n--                       March 2015, by kind of tax and by purpose, in dollars; the\n--                       fiscal year starts in October\n-- The files are made first by windmill/fetch/us_treasury.ts. US government work,\n-- public domain.\n\n-- The folder of the prepared files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/us_treasury_yields/' WITH (format = 'delta') UPSERT ON (date, months) AS\nSELECT CAST(y.date AS DATE) AS date, y.maturity, CAST(y.months AS DOUBLE) AS months, CAST(y.pct AS DOUBLE) AS yield_pct, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/yields.csv' WITH (format = 'csv', all_varchar = true)) y;\nLOAD INTO 's3://vent-data/serve/us_treasury_yields.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_treasury_yields/' ORDER BY date, months;\n\nLOAD INTO 's3://vent-data/lake/us_federal_debt/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(d.record_date AS DATE) AS date,\n       CAST(NULLIF(d.tot_pub_debt_out_amt, '') AS DECIMAL(20, 2)) AS total_usd,\n       CAST(NULLIF(d.debt_held_public_amt, '') AS DECIMAL(20, 2)) AS held_by_public_usd,\n       CAST(NULLIF(d.intragov_hold_amt, '') AS DECIMAL(20, 2)) AS held_by_government_usd, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/debt.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) d;\nLOAD INTO 's3://vent-data/serve/us_federal_debt.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_federal_debt/' ORDER BY date;\n\nLOAD INTO 's3://vent-data/lake/us_federal_budget/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(date_trunc('month', CAST(b.record_date AS DATE)) AS DATE) AS month, CAST(b.record_fiscal_year AS INT) AS fiscal_year,\n       CASE WHEN b.sequence_number_cd LIKE '1%' THEN 'receipts' ELSE 'outlays' END AS flow,\n       CASE WHEN b.record_type_cd = 'SL' THEN 'Total' ELSE trim(b.classification_desc) END AS category,\n       b.record_type_cd = 'SL' AS is_total,\n       CAST(b.current_month_rcpt_outly_amt AS DECIMAL(20, 2)) AS usd,\n       CAST(NULLIF(b.current_fytd_rcpt_outly_amt, '') AS DECIMAL(20, 2)) AS fiscal_year_to_date_usd, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/budget.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) b\nWHERE b.current_month_rcpt_outly_amt <> '';\nLOAD INTO 's3://vent-data/serve/us_federal_budget.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_federal_budget/' ORDER BY month, flow, category;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_treasury", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
