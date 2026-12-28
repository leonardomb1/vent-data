/** RTE's éCO2mix: the checked figures since 2012, and those of the last weeks as
 * they come. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_power_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  for (const [name, set, least] of [["checked", "eco2mix-national-cons-def", 1e7], ["recent", "eco2mix-national-tr", 5e4]] as const) {
    const p = Bun.spawnSync(["curl", "-fsS", "--retry", "4", "--retry-all-errors", "-m", "900", "-o", `${dir}/${name}.parquet`, `https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/${set}/exports/parquet`]);
    if (p.exitCode !== 0) throw new Error(`${set}: ${p.stderr.toString().trim()}`);
    if (Bun.file(`${dir}/${name}.parquet`).size < least) throw new Error(`${set} is cut short`);
  }
  return { params: { dir }, clean: [dir] };
}
