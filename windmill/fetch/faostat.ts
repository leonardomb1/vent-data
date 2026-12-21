/** FAOSTAT's bulk files of farm production and producer prices. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_faostat_${process.pid}`;
  for (const [name, to] of [["Production_Crops_Livestock", "production"], ["Prices", "prices"]]) {
    const url = `https://bulks-faostat.fao.org/production/${name}_E_All_Data_(Normalized).zip`;
    const r = await fetch(url, { signal: AbortSignal.timeout(300_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
    await Bun.write(`${dir}/${to}.zip`, r);
  }
  return { params: { dir }, clean: [dir] };
}
