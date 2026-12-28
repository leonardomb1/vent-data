/** Norway's company register and its workplaces, whole, as the register makes them
 * each night. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_norway_companies_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  for (const [name, path] of [["companies", "enheter"], ["workplaces", "underenheter"]]) {
    const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "1200", "-o", `${dir}/${name}.csv.gz`, `https://data.brreg.no/enhetsregisteret/api/${path}/lastned/csv`]);
    if (p.exitCode !== 0) throw new Error(`the register's ${path}: ${p.stderr.toString().trim()}`);
    const size = Bun.file(`${dir}/${name}.csv.gz`).size;
    if (size < 30e6) throw new Error(`the register's ${path} came with ${size} bytes: cut short`);
  }
  return { params: { dir }, clean: [dir] };
}
