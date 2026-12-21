/** The running year's ITBI workbook: finds its link on the city's page, the one
 * whose name carries the latest day it was made (%28DDMMYYYY%29), downloads it
 * and says which months it holds: January to the month before that day. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const page = "https://prefeitura.sp.gov.br/web/fazenda/w/acesso_a_informacao/31501";
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const html = await (await fetch(page, ua)).text();
  let best: { url: string; made: Date } | null = null;
  for (const m of html.matchAll(/href="([^"]*itbi[^"]*\.xlsx)"/gi)) {
    const d = m[1].match(/(?:%28|\()(\d{2})(\d{2})(\d{4})(?:%29|\))/);
    if (!d) continue;
    const made = new Date(Date.UTC(Number(d[3]), Number(d[2]) - 1, Number(d[1])));
    if (!best || made > best.made) best = { url: m[1].replaceAll(" ", "%20"), made };
  }
  if (!best) throw new Error(`no dated ITBI workbook on ${page}: the page changed`);
  const r = await fetch(best.url, ua);
  if (!r.ok) throw new Error(`ITBI workbook: HTTP ${r.status} from ${best.url}`);
  const file = `/tmp/vent_data_sp_itbi_${process.pid}.xlsx`;
  await Bun.write(file, await r.arrayBuffer());
  const last = new Date(Date.UTC(best.made.getUTCFullYear(), best.made.getUTCMonth() - 1, 1));
  return { params: { file, year: last.getUTCFullYear(), months: last.getUTCMonth() + 1 }, clean: [file] };
}
