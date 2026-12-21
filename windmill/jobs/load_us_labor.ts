// f/data/load_us_labor: BLS: US prices, unemployment, jobs and pay (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/us_labor.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** US prices, jobs and pay from the BLS's API: the series listed here, for this year
 * and the two before, or from BLS_FROM (1950 on). The API gives 50 series and 20
 * years a call, 500 calls a day, to whoever has its free key: in Windmill the
 * secret f/data/bls_api_key, by hand BLS_API_KEY in r2/sources.env. */
const SERIES: [id: string, subject: string, name: string, unit: string, place: string, adjusted: boolean][] = [
  ["CUUR0000SA0", "consumer prices", "All items", "index", "US", false],
  ["CUSR0000SA0", "consumer prices", "All items", "index", "US", true],
  ["CUUR0000SA0L1E", "consumer prices", "All items less food and energy", "index", "US", false],
  ["CUSR0000SA0L1E", "consumer prices", "All items less food and energy", "index", "US", true],
  ["CUUR0000SAF1", "consumer prices", "Food", "index", "US", false],
  ["CUSR0000SAF1", "consumer prices", "Food", "index", "US", true],
  ["CUUR0000SAF11", "consumer prices", "Food at home", "index", "US", false],
  ["CUSR0000SAF11", "consumer prices", "Food at home", "index", "US", true],
  ["CUUR0000SEFV", "consumer prices", "Food away from home", "index", "US", false],
  ["CUSR0000SEFV", "consumer prices", "Food away from home", "index", "US", true],
  ["CUUR0000SAF111", "consumer prices", "Cereals and bakery", "index", "US", false],
  ["CUSR0000SAF111", "consumer prices", "Cereals and bakery", "index", "US", true],
  ["CUUR0000SAF112", "consumer prices", "Meats, poultry, fish and eggs", "index", "US", false],
  ["CUSR0000SAF112", "consumer prices", "Meats, poultry, fish and eggs", "index", "US", true],
  ["CUUR0000SEFJ", "consumer prices", "Dairy", "index", "US", false],
  ["CUSR0000SEFJ", "consumer prices", "Dairy", "index", "US", true],
  ["CUUR0000SAF113", "consumer prices", "Fruits and vegetables", "index", "US", false],
  ["CUSR0000SAF113", "consumer prices", "Fruits and vegetables", "index", "US", true],
  ["CUUR0000SA0E", "consumer prices", "Energy", "index", "US", false],
  ["CUSR0000SA0E", "consumer prices", "Energy", "index", "US", true],
  ["CUUR0000SETB01", "consumer prices", "Gasoline", "index", "US", false],
  ["CUSR0000SETB01", "consumer prices", "Gasoline", "index", "US", true],
  ["CUUR0000SEHF01", "consumer prices", "Electricity", "index", "US", false],
  ["CUSR0000SEHF01", "consumer prices", "Electricity", "index", "US", true],
  ["CUUR0000SEHF02", "consumer prices", "Piped gas", "index", "US", false],
  ["CUSR0000SEHF02", "consumer prices", "Piped gas", "index", "US", true],
  ["CUUR0000SAH", "consumer prices", "Housing", "index", "US", false],
  ["CUSR0000SAH", "consumer prices", "Housing", "index", "US", true],
  ["CUUR0000SAH1", "consumer prices", "Shelter", "index", "US", false],
  ["CUSR0000SAH1", "consumer prices", "Shelter", "index", "US", true],
  ["CUUR0000SEHA", "consumer prices", "Rent", "index", "US", false],
  ["CUSR0000SEHA", "consumer prices", "Rent", "index", "US", true],
  ["CUUR0000SEHC", "consumer prices", "Owners' equivalent rent", "index", "US", false],
  ["CUSR0000SEHC", "consumer prices", "Owners' equivalent rent", "index", "US", true],
  ["CUUR0000SAA", "consumer prices", "Clothing", "index", "US", false],
  ["CUSR0000SAA", "consumer prices", "Clothing", "index", "US", true],
  ["CUUR0000SAT", "consumer prices", "Transport", "index", "US", false],
  ["CUSR0000SAT", "consumer prices", "Transport", "index", "US", true],
  ["CUUR0000SETA01", "consumer prices", "New vehicles", "index", "US", false],
  ["CUSR0000SETA01", "consumer prices", "New vehicles", "index", "US", true],
  ["CUUR0000SETA02", "consumer prices", "Used cars and trucks", "index", "US", false],
  ["CUSR0000SETA02", "consumer prices", "Used cars and trucks", "index", "US", true],
  ["CUUR0000SETG01", "consumer prices", "Airline fares", "index", "US", false],
  ["CUSR0000SETG01", "consumer prices", "Airline fares", "index", "US", true],
  ["CUUR0000SAM", "consumer prices", "Medical care", "index", "US", false],
  ["CUSR0000SAM", "consumer prices", "Medical care", "index", "US", true],
  ["CUUR0000SAR", "consumer prices", "Recreation", "index", "US", false],
  ["CUSR0000SAR", "consumer prices", "Recreation", "index", "US", true],
  ["CUUR0000SAE", "consumer prices", "Education and communication", "index", "US", false],
  ["CUSR0000SAE", "consumer prices", "Education and communication", "index", "US", true],
  ["CUUR0000SAG", "consumer prices", "Other goods and services", "index", "US", false],
  ["CUSR0000SAG", "consumer prices", "Other goods and services", "index", "US", true],
  ["WPSFD4", "producer prices", "Final demand", "index", "US", true],
  ["WPSFD49104", "producer prices", "Final demand less food and energy", "index", "US", true],
  ["WPSFD41", "producer prices", "Final demand goods", "index", "US", true],
  ["WPSFD42", "producer prices", "Final demand services", "index", "US", true],
  ["LNS14000000", "unemployment", "Unemployment rate", "percent", "US", true],
  ["LNS13327709", "unemployment", "Unemployment and underemployment rate (U-6)", "percent", "US", true],
  ["LNS14000001", "unemployment", "Unemployment rate, men", "percent", "US", true],
  ["LNS14000002", "unemployment", "Unemployment rate, women", "percent", "US", true],
  ["LNS14000003", "unemployment", "Unemployment rate, White", "percent", "US", true],
  ["LNS14000006", "unemployment", "Unemployment rate, Black", "percent", "US", true],
  ["LNS14000009", "unemployment", "Unemployment rate, Hispanic", "percent", "US", true],
  ["LNS14032183", "unemployment", "Unemployment rate, Asian", "percent", "US", true],
  ["LNS14000012", "unemployment", "Unemployment rate, 16 to 19 years", "percent", "US", true],
  ["LNS11300000", "unemployment", "Labour force participation rate", "percent", "US", true],
  ["LNS12300000", "unemployment", "Employed share of the population", "percent", "US", true],
  ["LNS11000000", "unemployment", "Labour force", "thousand people", "US", true],
  ["LNS12000000", "unemployment", "People employed", "thousand people", "US", true],
  ["LNS13000000", "unemployment", "People unemployed", "thousand people", "US", true],
  ["CES0000000001", "jobs", "All jobs outside farms", "thousand jobs", "US", true],
  ["CES0500000001", "jobs", "Private", "thousand jobs", "US", true],
  ["CES1000000001", "jobs", "Mining and logging", "thousand jobs", "US", true],
  ["CES2000000001", "jobs", "Construction", "thousand jobs", "US", true],
  ["CES3000000001", "jobs", "Manufacturing", "thousand jobs", "US", true],
  ["CES4000000001", "jobs", "Trade, transport and utilities", "thousand jobs", "US", true],
  ["CES4200000001", "jobs", "Retail", "thousand jobs", "US", true],
  ["CES5000000001", "jobs", "Information", "thousand jobs", "US", true],
  ["CES5500000001", "jobs", "Finance", "thousand jobs", "US", true],
  ["CES6000000001", "jobs", "Professional and business services", "thousand jobs", "US", true],
  ["CES6500000001", "jobs", "Education and health", "thousand jobs", "US", true],
  ["CES7000000001", "jobs", "Leisure and hospitality", "thousand jobs", "US", true],
  ["CES8000000001", "jobs", "Other services", "thousand jobs", "US", true],
  ["CES9000000001", "jobs", "Government", "thousand jobs", "US", true],
  ["CES0500000003", "pay", "Private: average pay an hour", "dollars an hour", "US", true],
  ["CES0500000002", "pay", "Private: average hours a week", "hours", "US", true],
  ["CES1000000003", "pay", "Mining and logging: average pay an hour", "dollars an hour", "US", true],
  ["CES1000000002", "pay", "Mining and logging: average hours a week", "hours", "US", true],
  ["CES2000000003", "pay", "Construction: average pay an hour", "dollars an hour", "US", true],
  ["CES2000000002", "pay", "Construction: average hours a week", "hours", "US", true],
  ["CES3000000003", "pay", "Manufacturing: average pay an hour", "dollars an hour", "US", true],
  ["CES3000000002", "pay", "Manufacturing: average hours a week", "hours", "US", true],
  ["CES4000000003", "pay", "Trade, transport and utilities: average pay an hour", "dollars an hour", "US", true],
  ["CES4000000002", "pay", "Trade, transport and utilities: average hours a week", "hours", "US", true],
  ["CES4200000003", "pay", "Retail: average pay an hour", "dollars an hour", "US", true],
  ["CES4200000002", "pay", "Retail: average hours a week", "hours", "US", true],
  ["CES5000000003", "pay", "Information: average pay an hour", "dollars an hour", "US", true],
  ["CES5000000002", "pay", "Information: average hours a week", "hours", "US", true],
  ["CES5500000003", "pay", "Finance: average pay an hour", "dollars an hour", "US", true],
  ["CES5500000002", "pay", "Finance: average hours a week", "hours", "US", true],
  ["CES6000000003", "pay", "Professional and business services: average pay an hour", "dollars an hour", "US", true],
  ["CES6000000002", "pay", "Professional and business services: average hours a week", "hours", "US", true],
  ["CES6500000003", "pay", "Education and health: average pay an hour", "dollars an hour", "US", true],
  ["CES6500000002", "pay", "Education and health: average hours a week", "hours", "US", true],
  ["CES7000000003", "pay", "Leisure and hospitality: average pay an hour", "dollars an hour", "US", true],
  ["CES7000000002", "pay", "Leisure and hospitality: average hours a week", "hours", "US", true],
  ["CES8000000003", "pay", "Other services: average pay an hour", "dollars an hour", "US", true],
  ["CES8000000002", "pay", "Other services: average hours a week", "hours", "US", true],
  ["JTS000000000000000JOL", "job openings", "Job openings", "thousand", "US", true],
  ["JTS000000000000000HIL", "job openings", "Hires", "thousand", "US", true],
  ["JTS000000000000000QUL", "job openings", "People who quit", "thousand", "US", true],
  ["JTS000000000000000LDL", "job openings", "Layoffs", "thousand", "US", true],
  ["LASST010000000000003", "unemployment", "Unemployment rate", "percent", "Alabama", true],
  ["SMS01000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Alabama", true],
  ["LASST020000000000003", "unemployment", "Unemployment rate", "percent", "Alaska", true],
  ["SMS02000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Alaska", true],
  ["LASST040000000000003", "unemployment", "Unemployment rate", "percent", "Arizona", true],
  ["SMS04000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Arizona", true],
  ["LASST050000000000003", "unemployment", "Unemployment rate", "percent", "Arkansas", true],
  ["SMS05000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Arkansas", true],
  ["LASST060000000000003", "unemployment", "Unemployment rate", "percent", "California", true],
  ["SMS06000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "California", true],
  ["LASST080000000000003", "unemployment", "Unemployment rate", "percent", "Colorado", true],
  ["SMS08000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Colorado", true],
  ["LASST090000000000003", "unemployment", "Unemployment rate", "percent", "Connecticut", true],
  ["SMS09000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Connecticut", true],
  ["LASST100000000000003", "unemployment", "Unemployment rate", "percent", "Delaware", true],
  ["SMS10000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Delaware", true],
  ["LASST110000000000003", "unemployment", "Unemployment rate", "percent", "District of Columbia", true],
  ["SMS11000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "District of Columbia", true],
  ["LASST120000000000003", "unemployment", "Unemployment rate", "percent", "Florida", true],
  ["SMS12000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Florida", true],
  ["LASST130000000000003", "unemployment", "Unemployment rate", "percent", "Georgia", true],
  ["SMS13000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Georgia", true],
  ["LASST150000000000003", "unemployment", "Unemployment rate", "percent", "Hawaii", true],
  ["SMS15000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Hawaii", true],
  ["LASST160000000000003", "unemployment", "Unemployment rate", "percent", "Idaho", true],
  ["SMS16000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Idaho", true],
  ["LASST170000000000003", "unemployment", "Unemployment rate", "percent", "Illinois", true],
  ["SMS17000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Illinois", true],
  ["LASST180000000000003", "unemployment", "Unemployment rate", "percent", "Indiana", true],
  ["SMS18000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Indiana", true],
  ["LASST190000000000003", "unemployment", "Unemployment rate", "percent", "Iowa", true],
  ["SMS19000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Iowa", true],
  ["LASST200000000000003", "unemployment", "Unemployment rate", "percent", "Kansas", true],
  ["SMS20000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Kansas", true],
  ["LASST210000000000003", "unemployment", "Unemployment rate", "percent", "Kentucky", true],
  ["SMS21000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Kentucky", true],
  ["LASST220000000000003", "unemployment", "Unemployment rate", "percent", "Louisiana", true],
  ["SMS22000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Louisiana", true],
  ["LASST230000000000003", "unemployment", "Unemployment rate", "percent", "Maine", true],
  ["SMS23000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Maine", true],
  ["LASST240000000000003", "unemployment", "Unemployment rate", "percent", "Maryland", true],
  ["SMS24000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Maryland", true],
  ["LASST250000000000003", "unemployment", "Unemployment rate", "percent", "Massachusetts", true],
  ["SMS25000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Massachusetts", true],
  ["LASST260000000000003", "unemployment", "Unemployment rate", "percent", "Michigan", true],
  ["SMS26000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Michigan", true],
  ["LASST270000000000003", "unemployment", "Unemployment rate", "percent", "Minnesota", true],
  ["SMS27000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Minnesota", true],
  ["LASST280000000000003", "unemployment", "Unemployment rate", "percent", "Mississippi", true],
  ["SMS28000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Mississippi", true],
  ["LASST290000000000003", "unemployment", "Unemployment rate", "percent", "Missouri", true],
  ["SMS29000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Missouri", true],
  ["LASST300000000000003", "unemployment", "Unemployment rate", "percent", "Montana", true],
  ["SMS30000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Montana", true],
  ["LASST310000000000003", "unemployment", "Unemployment rate", "percent", "Nebraska", true],
  ["SMS31000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Nebraska", true],
  ["LASST320000000000003", "unemployment", "Unemployment rate", "percent", "Nevada", true],
  ["SMS32000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Nevada", true],
  ["LASST330000000000003", "unemployment", "Unemployment rate", "percent", "New Hampshire", true],
  ["SMS33000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "New Hampshire", true],
  ["LASST340000000000003", "unemployment", "Unemployment rate", "percent", "New Jersey", true],
  ["SMS34000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "New Jersey", true],
  ["LASST350000000000003", "unemployment", "Unemployment rate", "percent", "New Mexico", true],
  ["SMS35000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "New Mexico", true],
  ["LASST360000000000003", "unemployment", "Unemployment rate", "percent", "New York", true],
  ["SMS36000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "New York", true],
  ["LASST370000000000003", "unemployment", "Unemployment rate", "percent", "North Carolina", true],
  ["SMS37000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "North Carolina", true],
  ["LASST380000000000003", "unemployment", "Unemployment rate", "percent", "North Dakota", true],
  ["SMS38000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "North Dakota", true],
  ["LASST390000000000003", "unemployment", "Unemployment rate", "percent", "Ohio", true],
  ["SMS39000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Ohio", true],
  ["LASST400000000000003", "unemployment", "Unemployment rate", "percent", "Oklahoma", true],
  ["SMS40000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Oklahoma", true],
  ["LASST410000000000003", "unemployment", "Unemployment rate", "percent", "Oregon", true],
  ["SMS41000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Oregon", true],
  ["LASST420000000000003", "unemployment", "Unemployment rate", "percent", "Pennsylvania", true],
  ["SMS42000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Pennsylvania", true],
  ["LASST440000000000003", "unemployment", "Unemployment rate", "percent", "Rhode Island", true],
  ["SMS44000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Rhode Island", true],
  ["LASST450000000000003", "unemployment", "Unemployment rate", "percent", "South Carolina", true],
  ["SMS45000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "South Carolina", true],
  ["LASST460000000000003", "unemployment", "Unemployment rate", "percent", "South Dakota", true],
  ["SMS46000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "South Dakota", true],
  ["LASST470000000000003", "unemployment", "Unemployment rate", "percent", "Tennessee", true],
  ["SMS47000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Tennessee", true],
  ["LASST480000000000003", "unemployment", "Unemployment rate", "percent", "Texas", true],
  ["SMS48000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Texas", true],
  ["LASST490000000000003", "unemployment", "Unemployment rate", "percent", "Utah", true],
  ["SMS49000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Utah", true],
  ["LASST500000000000003", "unemployment", "Unemployment rate", "percent", "Vermont", true],
  ["SMS50000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Vermont", true],
  ["LASST510000000000003", "unemployment", "Unemployment rate", "percent", "Virginia", true],
  ["SMS51000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Virginia", true],
  ["LASST530000000000003", "unemployment", "Unemployment rate", "percent", "Washington", true],
  ["SMS53000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Washington", true],
  ["LASST540000000000003", "unemployment", "Unemployment rate", "percent", "West Virginia", true],
  ["SMS54000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "West Virginia", true],
  ["LASST550000000000003", "unemployment", "Unemployment rate", "percent", "Wisconsin", true],
  ["SMS55000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Wisconsin", true],
  ["LASST560000000000003", "unemployment", "Unemployment rate", "percent", "Wyoming", true],
  ["SMS56000000000000001", "jobs", "All jobs outside farms", "thousand jobs", "Wyoming", true],
];

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const key = process.env.WM_WORKSPACE
    ? await (await import("windmill-client")).getVariable("f/data/bls_api_key")
    : /^BLS_API_KEY=(.+)$/m.exec(await Bun.file("r2/sources.env").text())?.[1]?.trim();
  if (!key) throw new Error("no BLS key: see windmill/fetch/us_labor.ts");
  const now = new Date().getUTCFullYear();
  const from = Number(process.env.BLS_FROM ?? now - 2);
  const out = ["series_id;date;value;preliminary"], seen = new Set<string>();
  for (let start = from; start <= now; start += 20) {
    for (let i = 0; i < SERIES.length; i += 50) {
      const body = JSON.stringify({ seriesid: SERIES.slice(i, i + 50).map((s) => s[0]), startyear: String(start), endyear: String(Math.min(start + 19, now)), registrationkey: key });
      for (let tries = 1; ; tries++) {
        const r = await fetch("https://api.bls.gov/publicAPI/v2/timeseries/data/", { method: "POST", headers: { "Content-Type": "application/json" }, body, signal: AbortSignal.timeout(90_000) }).catch(() => null);
        const j = r?.ok ? await r.json() : null;
        if (j?.status === "REQUEST_SUCCEEDED") {
          for (const s of j.Results.series) for (const d of s.data) {
            const m = /^M(0[1-9]|1[0-2])$/.exec(d.period);
            if (!m || !/^-?[\d.]+$/.test(d.value)) continue;
            seen.add(s.seriesID);
            out.push(`${s.seriesID};${d.year}-${m[1]}-01;${d.value};${(d.footnotes ?? []).some((f: { code?: string }) => f?.code === "P")}`);
          }
          break;
        }
        if (tries === 4) throw new Error(`the BLS answered ${r?.status ?? "nothing"}: ${JSON.stringify(j?.message ?? "").replaceAll(key, "<key>").slice(0, 300)}`);
        await Bun.sleep(tries * 5000);
      }
    }
  }
  const missing = SERIES.filter((s) => !seen.has(s[0])).map((s) => s[0]);
  if (missing.length) throw new Error(`the BLS has nothing for ${missing.slice(0, 20).join(", ")} (${missing.length}): it renamed or ended them`);
  const dir = `/tmp/vent_data_us_labor_${process.pid}`;
  await Bun.write(`${dir}/data.csv`, out.join("\n") + "\n");
  await Bun.write(`${dir}/series.csv`, ["series_id;subject;name;unit;place;adjusted", ...SERIES.map((s) => s.join(";"))].join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- The US Bureau of Labor Statistics, month by month: consumer prices since 1950 and\n-- producer prices, unemployment, jobs by sector, pay and hours, job openings, and\n-- each state's unemployment and jobs since 1976 and 1990:\n--   us_labor_series  what each series measures, its unit and place\n--   us_labor_data    its values (merged: the BLS revises recent months)\n-- `adjusted` series have the seasons taken out: use them to compare months, and the\n-- others to compare a month with the year before. The BLS is asked first by\n-- windmill/fetch/us_labor.ts, which lists the series. US government work, public\n-- domain; BLS.gov cannot vouch for the data or analyses derived from these data\n-- after they have been retrieved from BLS.gov.\n\n-- The folder of the prepared files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/us_labor_series.parquet' REPLACE AS\nSELECT s.series_id, s.subject, s.name, s.unit, s.place, s.adjusted = 'true' AS adjusted, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) s\nORDER BY series_id;\n\nLOAD INTO 's3://vent-data/lake/us_labor_data/' WITH (format = 'delta') UPSERT ON (series_id, date) AS\nSELECT d.series_id, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, d.preliminary = 'true' AS preliminary, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) d;\nLOAD INTO 's3://vent-data/serve/us_labor_data.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/us_labor_data/' ORDER BY series_id, date;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("us_labor", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
