/** EIA's bulk files, whole: its server refuses a client name it does not know, as
 * basalt's, that would read them in parts. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_eia_${process.pid}`;
  for (const name of ["PET", "NG", "ELEC", "STEO", "INTL"]) {
    const url = `https://www.eia.gov/opendata/bulk/${name}.zip`;
    const r = await fetch(url, { signal: AbortSignal.timeout(600_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
    await Bun.write(`${dir}/${name}.zip`, r);
  }
  return { params: { dir }, clean: [dir] };
}
