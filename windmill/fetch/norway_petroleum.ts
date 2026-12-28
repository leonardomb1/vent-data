/** The Norwegian Offshore Directorate's FactPages, a CSV a table, and the water in
 * the reservoirs of Norway's power plants (NVE). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_norway_petroleum_${process.pid}`;
  const get = async (url: string, name: string, least: number) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const body = await r.arrayBuffer();
        if (body.byteLength < least) throw new Error(`${body.byteLength} bytes only`);
        await Bun.write(`${dir}/${name}`, body);
        return;
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 8000);
      }
    }
  };
  for (const [table, least] of [["field_production_monthly", 1.5e6], ["field", 2e4], ["field_reserves", 1e5], ["field_licensee_hst", 1e6], ["wellbore_exploration_all", 1e6]] as const)
    await get(`https://factpages.sodir.no/public?/Factpages/external/tableview/${table}&rs:Command=Render&rc:Toolbar=false&rc:Parameters=f&IpAddress=not_used&CultureCode=en&rs:Format=CSV&Top100=false`, `${table}.csv`, least);
  await get("https://biapi.nve.no/magasinstatistikk/api/Magasinstatistikk/HentOffentligData", "reservoirs.json", 1e6);
  return { params: { dir }, clean: [dir] };
}
