/** The yearly accounts (DCA) every Brazilian city and state sends the Treasury, asked
 * one by one, as its API answers no more, and once a second, as it asks: the last
 * year due, or those of SICONFI_YEARS (`2020` or `2018..2020`, from 2014 on, for 2013
 * has other accounts). Some 5,600 bodies, an hour and a half a year; one that has not
 * reported has no rows. SICONFI_DIR names a folder to keep, where a run cut short goes
 * on from. Kept are revenue, spending by kind and by purpose, and a few lines of the
 * balance; the federal government is left out. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { appendFile, mkdir } = await import("node:fs/promises");
  const api = "https://apidatalake.tesouro.gov.br/ords/siconfi/tt/";
  let turn = 0;
  const ask = async (query: string) => {
    for (let tries = 1; ; tries++) {
      const wait = (turn = Math.max(turn + 1000, Date.now())) - Date.now();
      await Bun.sleep(wait);
      try {
        const r = await fetch(api + query, { signal: AbortSignal.timeout(90_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return (await r.json()) as { items: Record<string, any>[]; hasMore: boolean };
      } catch (e) {
        if (tries === 8) throw new Error(`Siconfi, ${query}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const now = new Date(), [first, last] = (process.env.SICONFI_YEARS ?? String(now.getUTCFullYear() - (now.getUTCMonth() < 4 ? 2 : 1))).split("..").map(Number);
  const bodies: Record<string, any>[] = [];
  for (let page = await ask("entes"); ; page = await ask(`entes?offset=${bodies.length}`)) {
    bodies.push(...page.items);
    if (!page.hasMore) break;
  }
  const asked = bodies.filter((b) => String(b.cod_ibge).length > 1);
  if (asked.length < 5500) throw new Error(`${asked.length} cities and states in Siconfi's list, some 5600 expected`);
  const dir = process.env.SICONFI_DIR ?? `/tmp/vent_data_siconfi_${process.pid}`, years: number[] = [];
  await mkdir(dir, { recursive: true });
  const parts: Record<string, string> = { "DCA-Anexo I-C": "revenue", "DCA-Anexo I-D": "spending by kind", "DCA-Anexo I-E": "spending by purpose", "DCA-Anexo I-AB": "balance" };
  const stages: Record<string, string> = { "Receitas Brutas Realizadas": "collected", "Receitas Realizadas": "collected", "Deduções da Receita": "less other", "Deduções - FUNDEB": "less FUNDEB", "Deduções - Transferências Constitucionais": "less passed on", "Outras Deduções da Receita": "less other", "Despesas Empenhadas": "committed", "Despesas Liquidadas": "delivered", "Despesas Pagas": "paid" };
  const lines = /^(1\.0\.0|1\.1\.1\.0|2\.1\.0|2\.2\.0|2\.1\.2\.0|2\.2\.2\.0|2\.3\.0)[.0]* /;
  const clean = (x: unknown) => String(x ?? "").replace(/[;"\r\n]+/g, " ").trim();
  for (let year = first; year <= (last ?? first); year++) {
    const file = `${dir}/${year}.csv`, had = new Set<string>();
    if (await Bun.file(file).exists()) for (const line of (await Bun.file(file).text()).split("\n").slice(1)) if (line) had.add(line.slice(0, line.indexOf(";")));
    if (!had.size) await Bun.write(file, "id;uf;people;part;stage;account_code;account;brl\n");
    const left = asked.filter((b) => !had.has(String(b.cod_ibge)));
    let reported = had.size;
    await Promise.all([1, 2, 3, 4].map(async () => {
      for (let b = left.shift(); b; b = left.shift()) {
        const items: Record<string, any>[] = [];
        for (let more = true; more; ) {
          const got = await ask(`dca?an_exercicio=${year}&id_ente=${b.cod_ibge}&offset=${items.length}`);
          items.push(...got.items);
          more = got.hasMore && got.items.length > 0;
        }
        const rows = items.flatMap((x) => {
          const part = parts[x.anexo], stage = part === "balance" ? "at year's end" : stages[x.coluna];
          if (!part || !stage || (part === "balance" && !lines.test(x.conta))) return [];
          return [[b!.cod_ibge, b!.uf, x.populacao, part, stage, x.cod_conta, x.conta, x.valor].map(clean).join(";")];
        });
        if (rows.length) reported++, await appendFile(file, rows.join("\n") + "\n");
      }
    }));
    if (reported < 1000) throw new Error(`${reported} cities and states have accounts of ${year}: too few`);
    years.push(year);
  }
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}
