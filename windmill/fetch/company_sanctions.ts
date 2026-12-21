/** The newest CEIS and CNEP files the Portal da Transparência serves: one zip a
 * list a day, today's from the morning on, so the last week is tried back from
 * today until both answer. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const dir = `/tmp/vent_data_sanctions_${process.pid}`;
  const params: Record<string, string> = {};
  for (const list of ["ceis", "cnep"]) {
    for (let back = 0; back < 8 && !params[list]; back++) {
      const day = new Date(Date.now() - 3 * 3600e3 - back * 86400e3).toISOString().slice(0, 10).replaceAll("-", "");
      const r = await fetch(`https://portaldatransparencia.gov.br/download-de-dados/${list}/${day}`, { headers: { "User-Agent": "Mozilla/5.0" } });
      if (!r.ok) continue;
      const body = Buffer.from(await r.arrayBuffer());
      if (body.subarray(0, 2).toString() !== "PK") continue;
      await Bun.write(`${dir}/${list}.zip`, body);
      params[list] = `${dir}/${list}.zip :: ${day}_${list.toUpperCase()}.csv`;
      params.day ??= `${day.slice(0, 4)}-${day.slice(4, 6)}-${day.slice(6)}`;
    }
    if (!params[list]) throw new Error(`no ${list} file in the last week`);
  }
  return { params, clean: [dir] };
}
