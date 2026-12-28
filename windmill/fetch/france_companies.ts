/** INSEE's Sirene, its two monthly files as Parquet, and Eurostat's English names
 * of the activities (NACE, which France's codes follow up to their letter). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_companies_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const about = await fetch("https://www.data.gouv.fr/api/1/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret/", { signal: AbortSignal.timeout(60_000) });
  if (!about.ok) throw new Error(`HTTP ${about.status} from data.gouv.fr`);
  const files = ((await about.json()) as any).resources.filter((r: any) => r.format === "parquet");
  let as_of = "";
  for (const [name, match] of [["units", /Fichier StockUniteLegale -/], ["places", /Fichier StockEtablissement -/]] as const) {
    const f = files.filter((r: any) => match.test(r.title));
    if (f.length !== 1) throw new Error(`${f.length} Sirene files for ${name}, one expected`);
    as_of = f[0].url.match(/(\d{8})-\d+\//)?.[1] ?? as_of;
    const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "3000", "-o", `${dir}/${name}.parquet`, f[0].latest]);
    if (p.exitCode !== 0) throw new Error(`${f[0].title}: ${p.stderr.toString().trim()}`);
    if (Bun.file(`${dir}/${name}.parquet`).size !== f[0].filesize) throw new Error(`${f[0].title}: cut short`);
  }
  if (!as_of) throw new Error("no date in the Sirene files' addresses");
  const rows = ["version,code,name"];
  for (const [version, list] of [["2008", "NACE_R2"], ["2025", "NACE_R2_1"]]) {
    const r = await fetch(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/codelist/ESTAT/${list}?format=TSV&lang=en`, { signal: AbortSignal.timeout(60_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from Eurostat's ${list}`);
    let n = 0;
    for (const m of (await r.text()).matchAll(/^[A-Z](\d\d)(\d{0,2})\t(.+?)\r?$/gm)) { rows.push(`${version},${m[1]}${m[2] ? "." + m[2] : ""},"${m[3].replaceAll('"', '""')}"`); n++; }
    if (n < 500) throw new Error(`Eurostat's ${list} names ${n} activities only`);
  }
  await Bun.write(`${dir}/activities.csv`, rows.join("\n") + "\n");
  return { params: { dir, as_of: `${as_of.slice(0, 4)}-${as_of.slice(4, 6)}-${as_of.slice(6)}` }, clean: [dir] };
}
