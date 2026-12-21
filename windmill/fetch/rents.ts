/** The newest PNAD Contínua first-visit file, or RENTS_YEAR's: finds it in IBGE's
 * folder (the name carries the day it was made), downloads it, and reads from
 * the year's own layout where each question stands, as it moves between years. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const base = "https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_continua/Anual/Microdados/Visita/Visita_1";
  const names = async (dir: string, re: RegExp) =>
    [...(await (await fetch(`${base}/${dir}/`)).text()).matchAll(/href="([^"?\/]+)"/g)].map((m) => m[1]).filter((n) => re.test(n)).sort();
  const year = process.env.RENTS_YEAR ?? "20\\d\\d";
  const zip = (await names("Dados", new RegExp(`^PNADC_${year}_visita1.*\\.zip$`))).at(-1);
  if (!zip) throw new Error(`no first-visit file for ${year} in ${base}/Dados`);
  const y = zip.slice(6, 10);
  const layout = (await names("Documentacao", new RegExp(`^input_PNADC_${y}_visita1.*\\.txt$`))).at(-1);
  if (!layout) throw new Error(`no layout for ${y} in ${base}/Documentacao`);
  const text = await (await fetch(`${base}/Documentacao/${layout}`)).text();
  const params: Record<string, string | number> = { year: Number(y) };
  for (const [param, field, width] of [["at_type", "S01001", 1], ["at_rooms", "S01005", 2], ["at_bedrooms", "S01006", 2], ["at_tenure", "S01017", 1], ["at_rent", "S01019", 8], ["at_income", "VD5008", 8]] as [string, string, number][]) {
    const m = text.match(new RegExp(`@0*(\\d+)\\s+${field}\\s+\\$?(\\d+)\\.`));
    if (!m || Number(m[2]) !== width) throw new Error(`${layout}: ${field} is missing or not ${width} wide`);
    params[param] = Number(m[1]);
  }
  const r = await fetch(`${base}/Dados/${zip}`);
  if (!r.ok) throw new Error(`HTTP ${r.status} from ${zip}`);
  params.file = `/tmp/vent_data_rents_${process.pid}.zip`;
  await Bun.write(params.file, r);
  return { params, clean: [params.file] };
}
