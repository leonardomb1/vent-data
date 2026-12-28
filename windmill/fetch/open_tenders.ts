/** Every tender still taking offers on the PNCP, one JSON line each, 50 a page
 * (the most it gives) and two pages at a time; the portal answers 429 to more,
 * and is then left alone for a while. Tenders come and go while the pages are
 * read, so a few may repeat or be missed: over 2% missing fails the load. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const until = new Date(Date.now() + 5 * 366 * 86400e3).toISOString().slice(0, 10).replaceAll("-", "");
  const get = async (page: number) => {
    let why = "";
    for (let t = 0; t < 12; t++) {
      let wait = 3000 * (t + 1);
      try {
        const r = await fetch(`https://pncp.gov.br/api/consulta/v1/contratacoes/proposta?dataFinal=${until}&pagina=${page}&tamanhoPagina=50`, { signal: AbortSignal.timeout(90e3) });
        if (r.status === 204) return { data: [], totalPaginas: 0, totalRegistros: 0 };
        const body = r.ok ? await r.json() : null;
        if (Array.isArray(body?.data)) return body;
        why = r.ok ? "an answer without tenders" : `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(30 * (t + 1), Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = String(e);
      }
      await Bun.sleep(wait);
    }
    throw new Error(`PNCP open tenders page ${page}: ${why}`);
  };
  const file = `/tmp/vent_data_open_tenders_${process.pid}.ndjson`;
  const out = Bun.file(file).writer();
  const seen = new Set<string>();
  const put = (rows: any[]) => rows.forEach((c) => {
    if (seen.has(c.numeroControlePNCP)) return;
    seen.add(c.numeroControlePNCP);
    out.write(JSON.stringify(c) + "\n");
  });
  const first = await get(1);
  put(first.data);
  const pages = Array.from({ length: Math.max(0, first.totalPaginas - 1) }, (_, i) => i + 2);
  await Promise.all(Array.from({ length: 2 }, async () => {
    for (let p = pages.shift(); p; p = pages.shift()) put((await get(p)).data);
  }));
  await out.end();
  if (seen.size < 1000 || seen.size < 0.98 * first.totalRegistros) throw new Error(`${seen.size} open tenders read of the ${first.totalRegistros} the PNCP counts`);
  return { params: { file }, clean: [file] };
}
