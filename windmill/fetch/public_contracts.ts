/** The contracts the PNCP published or changed in the last days (PNCP_FROM and
 * PNCP_TO, YYYYMMDD, take the ones published in that span instead), one JSON
 * line each, 500 a page and four pages at a time. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const iso = (d: Date) => d.toISOString().slice(0, 10).replaceAll("-", "");
  const back = process.env.PNCP_FROM !== undefined;
  const from = process.env.PNCP_FROM ?? iso(new Date(Date.now() - 3 * 86400e3));
  const to = process.env.PNCP_TO ?? iso(new Date());
  const api = `https://pncp.gov.br/api/consulta/v1/contratos${back ? "" : "/atualizacao"}`;
  const get = async (day: string, page: number) => {
    let why = "";
    for (let t = 0; t < 8; t++) {
      try {
        const r = await fetch(`${api}?dataInicial=${day}&dataFinal=${day}&pagina=${page}&tamanhoPagina=500`, { signal: AbortSignal.timeout(90e3) });
        if (r.status === 204) return { data: [], totalPaginas: 0 };
        if (r.ok) return await r.json();
        why = `HTTP ${r.status}`;
      } catch (e) {
        why = String(e);
      }
      await Bun.sleep(3000 * (t + 1));
    }
    throw new Error(`PNCP ${day} page ${page}: ${why}`);
  };
  const file = process.env.PNCP_FILE ?? `/tmp/vent_data_pncp_${process.pid}.ndjson`;
  const out = Bun.file(file).writer();
  const put = (rows: any[]) => rows.forEach((c) => out.write(JSON.stringify(c) + "\n"));
  const day = (s: string) => new Date(`${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6)}T00:00:00Z`);
  for (let d = day(from); d <= day(to); d = new Date(d.getTime() + 86400e3)) {
    const first = await get(iso(d), 1);
    put(first.data);
    const pages = Array.from({ length: Math.max(0, first.totalPaginas - 1) }, (_, i) => i + 2);
    await Promise.all(Array.from({ length: 4 }, async () => {
      for (let p = pages.shift(); p; p = pages.shift()) put((await get(iso(d), p)).data);
    }));
    await out.flush();
  }
  await out.end();
  return { params: { file }, clean: [file] };
}
