/** USDA's Production, Supply and Distribution database, one zip, downloaded
 * because it is read whole. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_usda_psd_${process.pid}`;
  const r = await fetch("https://apps.fas.usda.gov/psdonline/downloads/psd_alldata_csv.zip");
  if (!r.ok) throw new Error(`HTTP ${r.status} from USDA's PSD download`);
  await Bun.write(`${dir}/psd.zip`, await r.arrayBuffer());
  return { params: { dir }, clean: [dir] };
}
