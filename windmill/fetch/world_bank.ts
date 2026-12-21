/** The World Development Indicators, one zip, read three times over. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_world_bank_${process.pid}`;
  const r = await fetch("https://databank.worldbank.org/data/download/WDI_CSV.zip", { signal: AbortSignal.timeout(600_000) });
  if (!r.ok) throw new Error(`HTTP ${r.status} from the World Bank's WDI_CSV.zip`);
  await Bun.write(`${dir}/wdi.zip`, r);
  return { params: { dir }, clean: [dir] };
}
