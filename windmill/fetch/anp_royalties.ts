/** ANP's oil royalties paid to each city, one file a year under changing names, as
 * one CSV of their first six columns. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/participacoes-governamentais";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return new TextDecoder("windows-1252").decode(await r.arrayBuffer());
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const links = [...new Set([...(await get(page)).matchAll(/href="([^"]+\/royalties-municipios\/[^"]+\.csv)/g)].map((m) => m[1]))];
  if (links.length < 17) throw new Error(`${links.length} files of royalties by city on ${page}, 17 or more expected: the page changed`);
  const out = ["accrued;paid;city;uf;minimum;excess"];
  for (const text of await Promise.all(links.map(get)))
    for (const line of text.split(/\r?\n/)) {
      const c = line.split(";").slice(0, 6).map((x) => x.trim());
      if (/^\d{5}$/.test(c[0])) out.push(c.join(";"));
    }
  const dir = `/tmp/vent_data_anp_royalties_${process.pid}`;
  await Bun.write(`${dir}/royalties.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}
