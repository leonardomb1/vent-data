/** The ministry's two Minha Casa Minha Vida files: finds the newest link of each
 * on its page, whose names carry the day they were made, and downloads them,
 * names kept, as each zip's CSV is named after it. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/cidades/pt-br/acesso-a-informacao/acoes-e-programas/habitacao/programa-minha-casa-minha-vida/bases-de-dados-do-programa-minha-casa-minha-vida";
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const html = await (await fetch(page, ua)).text();
  const dir = `/tmp/vent_data_mcmv_${process.pid}`;
  const params: Record<string, string> = {};
  for (const [param, stem] of [["financing", "view_dados_abertos_fgts_sintetico_"], ["projects", "view_dados_abertos_ogu_"]]) {
    const links = [...html.matchAll(new RegExp(`href="([^"]*/(${stem}\\d{8}))\\.zip"`, "g"))].sort((a, b) => (a[2] < b[2] ? 1 : -1));
    if (!links.length) throw new Error(`no ${stem}*.zip on ${page}: the page changed`);
    const r = await fetch(`${links[0][1]}.zip`, ua);
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${links[0][1]}.zip`);
    params[param] = `${dir}/${links[0][2]}`;
    await Bun.write(`${params[param]}.zip`, await r.arrayBuffer());
  }
  return { params, clean: [dir] };
}
