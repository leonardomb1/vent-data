/** The PRF's accident files, one zip a year on Google Drive under links of its
 * open-data page, newest years first: the running year and the one before, or
 * from PRF_FROM on. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const page = "https://www.gov.br/prf/pt-br/acesso-a-informacao/dados-abertos/dados-abertos-da-prf";
  const html = await (await fetch(page, ua)).text();
  const first = Number(process.env.PRF_FROM ?? new Date().getUTCFullYear() - 1);
  const dir = `/tmp/vent_data_prf_${process.pid}`;
  const years: number[] = [];
  for (const row of html.match(/<tr[\s\S]*?<\/tr>/g) ?? []) {
    const year = Number(row.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").match(/Acidentes (\d{4}) \(Agrupados por ocorr/)?.[1]);
    const id = row.match(/\/d\/([^/"]+)\//)?.[1];
    if (!year || !id || year < first) continue;
    const r = await fetch(`https://drive.google.com/uc?export=download&id=${id}`, ua);
    const body = Buffer.from(await r.arrayBuffer());
    if (!r.ok || body.subarray(0, 2).toString() !== "PK") throw new Error(`PRF ${year}: HTTP ${r.status}, not a zip`);
    await Bun.write(`${dir}/${year}.zip`, body);
    years.push(year);
  }
  if (years.length === 0) throw new Error(`no accident file from ${first} on ${page}: the page changed`);
  return { params: { dir, first: Math.min(...years), last: Math.max(...years) }, clean: [dir] };
}
