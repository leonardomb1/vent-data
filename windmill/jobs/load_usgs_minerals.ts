// f/data/load_usgs_minerals: USGS: minerals mined, refined and held in reserve by country, one edition a year.
// The SQL is a copy of ~/remote/vent-data/pipelines/usgs_minerals.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The newest USGS Mineral Commodity Summaries data release: finds it in
 * ScienceBase by its title and downloads its commodity file, whose text is
 * Windows-1252, as UTF-8. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const find = "https://www.sciencebase.gov/catalog/items?format=json&max=50&fields=title&q=" + encodeURIComponent("Mineral Commodity Summaries Data Release");
  const ok = async (url: string) => {
    const r = await fetch(url);
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
    return r;
  };
  const found = ((await (await ok(find)).json()).items as { id: string; title: string }[])
    .map((i) => ({ id: i.id, year: Number(/^Mineral Commodity Summaries (\d{4}) Data Release$/.exec(i.title)?.[1] ?? 0) }))
    .filter((i) => i.year >= 2026)
    .sort((a, b) => b.year - a.year);
  if (!found.length) throw new Error("no Mineral Commodity Summaries release of 2026 or later in ScienceBase");
  const { id, year } = found[0];
  const item = await (await ok(`https://www.sciencebase.gov/catalog/item/${id}?format=json`)).json();
  const file = (item.files as { name: string; url: string }[]).find((f) => f.name === `MCS${year}_Commodities_Data.csv`);
  if (!file) throw new Error(`the ${year} release has no MCS${year}_Commodities_Data.csv: its files changed`);
  const dir = `/tmp/vent_data_usgs_minerals_${process.pid}`;
  await Bun.write(`${dir}/minerals.csv`, new TextDecoder("windows-1252").decode(await (await ok(file.url)).arrayBuffer()));
  return { params: { dir, edition: String(year) }, clean: [dir] };
}

const SQL = "-- USGS Mineral Commodity Summaries: for some 90 minerals, mine and refinery\n-- output, capacity and reserves by country for the last two years, and US output,\n-- trade, use, stocks and prices for the last five, one edition a year. Each\n-- edition is kept in a file of its own, so the figures it later revises stay\n-- readable. A value may be\n-- a bound or a word (`>95`, `W` withheld, `NA`, `—` zero, `E` net exporter):\n-- `value` is then NULL and `value_text` holds it as printed; a figure for the\n-- latest year is an estimate. The file is downloaded first\n-- (windmill/fetch/usgs_minerals.ts). US government work, public domain.\n\n-- The folder of the downloaded file, and the edition's year.\nPARAM dir STRING;\nPARAM edition INT;\n\nLOAD INTO 's3://vent-data/lake/usgs_minerals/${edition}.parquet' REPLACE AS\nSELECT CAST($edition AS INT) AS edition,\n       trim(m.\"Commodity\") AS mineral,\n       trim(m.\"Country\") AS country,\n       lower(trim(m.\"Statistics\")) AS measure,\n       trim(m.\"Statistics_detail\") AS detail,\n       trim(m.\"Year\") AS year,\n       CASE WHEN regexp_matches(trim(m.\"Value\"), '^-?[0-9,]*[.]?[0-9]+$') THEN CAST(replace(trim(m.\"Value\"), ',', '') AS DOUBLE) WHEN trim(m.\"Value\") = '—' THEN 0 END AS value,\n       trim(m.\"Value\") AS value_text,\n       trim(m.\"Unit\") AS unit,\n       m.\"Is critical mineral 2025\" = 'Yes' AS us_critical,\n       trim(m.\"Section\") AS section,\n       NULLIF(trim(m.\"Notes\"), '') AS notes,\n       now() AS fetched_at\nFROM (SELECT * FROM '${dir}/minerals.csv' WITH (format = 'csv', all_varchar = true)) m;\n\nLOAD INTO 's3://vent-data/serve/usgs_minerals.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/usgs_minerals/' ORDER BY mineral, country, measure, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("usgs_minerals", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
