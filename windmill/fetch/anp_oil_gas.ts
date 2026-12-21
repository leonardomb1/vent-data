/** ANP's oil, gas, fuel and biofuel files: finds each on its page, since a name
 * carries the years it was made for (and may hold later ones), and downloads it
 * under a fixed name into one folder. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const base = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/";
  const wanted: Record<string, Record<string, string>> = {
    "producao-de-petroleo-e-gas-natural-por-estado-e-localizacao": {
      oil: "producao-petroleo-m3", gas: "producao-gas-natural-1000m3", ngl: "producao-lgn-m3",
      gas_available: "gn-disponivel-1000m3", gas_flared: "queima-e-perda-gn-1000m3", gas_own_use: "consumo-proprio-gn1000m3",
    },
    "vendas-de-derivados-de-petroleo-e-biocombustiveis": { sales: "vendas-combustiveis-m3-1990-" },
    "importacoes-e-exportacoes": {
      trade_oil: "importacoes-exportacoes-petroleo-", trade_fuels: "importacoes-exportacoes-derivados-",
      trade_ethanol: "importacoes-exportacoes-etanol-", trade_gas: "importacao-gas-natural-",
    },
    "processamento-de-petroleo-e-producao-de-derivados": { refinery_feed: "processamento-petroleo-m3-", refinery_output: "producao-derivados-petroleo-por-refinaria-m3-" },
    "producao-de-biocombustiveis": { biodiesel: "producao-biodiesel-m3-2024-", ethanol: "producao-etanol-anidro-hidratado-m3-" },
  };
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { ...ua, signal: AbortSignal.timeout(120_000) });
        if (r.ok) return r;
        throw new Error(`HTTP ${r.status} from ${url}`);
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const dir = `/tmp/vent_data_anp_oil_gas_${process.pid}`;
  for (const [page, files] of Object.entries(wanted)) {
    const html = await (await get(base + page)).text();
    await Promise.all(Object.entries(files).map(async ([name, stem]) => {
      const links = [...html.matchAll(new RegExp(`href="([^"]*/${stem}[^"/]*\\.csv)`, "g"))].map((m) => m[1]).sort();
      if (!links.length) throw new Error(`no ${stem}*.csv on ${base + page}: the page changed`);
      await Bun.write(`${dir}/${name}.csv`, await (await get(links.at(-1)!)).arrayBuffer());
    }));
  }
  return { params: { dir }, clean: [dir] };
}
