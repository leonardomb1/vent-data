/** ANEEL's plants, tariffs, tariff flags and rooftop generation. Its site answers
 * only Brazilian addresses, so it is reached through 172.23.0.1:58443, which the
 * host's aneel-tunnel.service forwards to it by the relay in Brazil; the
 * certificate checked is still ANEEL's. Each file is found by name in its
 * dataset's list. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const site = "dadosabertos.aneel.gov.br";
  const get = async (path: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`https://172.23.0.1:58443${path}`, { headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(600_000) } as RequestInit);
        if (r.ok) return r;
        throw new Error(`HTTP ${r.status} from ${site}${path}`);
      } catch (e) {
        if (tries === 3) throw new Error(`${site} by the relay (aneel-tunnel.service on the host): ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const dir = `/tmp/vent_data_aneel_${process.pid}`;
  const files: [string, string, string][] = [
    ["siga-sistema-de-informacoes-de-geracao-da-aneel", "siga-empreendimentos-geracao-diario.csv", "plants.csv"],
    ["tarifas-distribuidoras-energia-eletrica", "tarifas-homologadas-distribuidoras-energia-eletrica.parquet", "tariffs.parquet"],
    ["bandeiras-tarifarias", "bandeira-tarifaria-acionamento.csv", "flags.csv"],
    ["relacao-de-empreendimentos-de-geracao-distribuida", "empreendimento-geracao-distribuida.parquet", "rooftop.parquet"],
  ];
  for (const [dataset, name, to] of files) {
    const list = (await (await get(`/api/3/action/package_show?id=${dataset}`)).json()).result.resources as { url: string }[];
    const url = list.map((x) => x.url).find((u) => u.endsWith(`/${name}`));
    if (!url) throw new Error(`no ${name} in ANEEL's ${dataset}: its files changed`);
    await Bun.write(`${dir}/${to}`, await (await get(new URL(url).pathname)).arrayBuffer());
  }
  return { params: { dir }, clean: [dir] };
}
