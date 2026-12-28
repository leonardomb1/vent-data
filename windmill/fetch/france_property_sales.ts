/** The French tax office's property sales with their place (geo-dvf), a file a year. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_property_sales_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const base = "https://files.data.gouv.fr/geo-dvf/latest/csv";
  const r = await fetch(`${base}/`, { signal: AbortSignal.timeout(60_000) });
  if (!r.ok) throw new Error(`HTTP ${r.status} from ${base}`);
  const years = [...new Set([...(await r.text()).matchAll(/href="[^"]*?(20\d\d)\/?"/g)].map((m) => m[1]))].sort();
  if (years.length < 4) throw new Error(`${years.length} years of sales, five expected`);
  for (const y of years) {
    const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "1200", "-o", `${dir}/${y}.csv.gz`, `${base}/${y}/full.csv.gz`]);
    if (p.exitCode !== 0) throw new Error(`${y}: ${p.stderr.toString().trim()}`);
  }
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}
