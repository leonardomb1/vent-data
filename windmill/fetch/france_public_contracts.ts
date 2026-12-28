/** France's public contracts, gathered from every portal by the DECP project. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_public_contracts_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "1800", "-o", `${dir}/decp.parquet`, "https://www.data.gouv.fr/api/1/datasets/r/11cea8e8-df3e-4ed1-932b-781e2635e432"]);
  if (p.exitCode !== 0) throw new Error(`the contracts' file: ${p.stderr.toString().trim()}`);
  if (Bun.file(`${dir}/decp.parquet`).size < 150e6) throw new Error("the contracts' file is cut short");
  return { params: { dir }, clean: [dir] };
}
