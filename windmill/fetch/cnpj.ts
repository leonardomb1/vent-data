/** The newest month of the Receita Federal's CNPJ files (CNPJ_MONTH, YYYY-MM,
 * takes another), all but the partners' (Socios): the site's public share,
 * listed and read over WebDAV, 32 MiB pieces and twelve at a time, as each
 * connection gets half a megabyte a second. Some 7 GB. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const { mkdir, open } = await import("node:fs/promises");
  const base = "https://arquivos.receitafederal.gov.br/public.php/webdav/";
  const auth = { Authorization: "Basic " + btoa("YggdBLfdninEJX9:") };
  const list = async (path: string) => {
    const r = await fetch(base + path, { method: "PROPFIND", headers: { ...auth, Depth: "1" } });
    if (r.status !== 207) throw new Error(`Receita's file share: HTTP ${r.status}`);
    return [...(await r.text()).matchAll(/<d:response>([\s\S]*?)<\/d:response>/g)].map(([, x]) => ({
      name: decodeURIComponent(x.match(/<d:href>(.*?)<\/d:href>/)![1]).split("/").filter(Boolean).pop()!,
      size: Number(x.match(/getcontentlength>(\d+)/)?.[1] ?? 0),
      made: new Date(x.match(/getlastmodified>(.*?)</)?.[1] ?? 0),
    }));
  };
  const month = process.env.CNPJ_MONTH ?? (await list("")).map((e) => e.name).filter((n) => /^\d{4}-\d\d$/.test(n)).sort().pop();
  const files = (await list(`${month}/`)).filter((f) => f.name.endsWith(".zip") && !f.name.startsWith("Socios"));
  if (files.length !== 27) throw new Error(`CNPJ ${month} has ${files.length} files, not the 27 expected: not all there yet, or the layout changed`);
  const dir = `/tmp/vent_data_cnpj_${process.pid}`;
  await mkdir(`${dir}/stage`, { recursive: true });
  const piece = 32 << 20;
  const jobs: { name: string; from: number; to: number }[] = [];
  for (const f of files) {
    const h = await open(`${dir}/${f.name}`, "w");
    await h.truncate(f.size);
    await h.close();
    for (let a = 0; a < f.size; a += piece) jobs.push({ name: f.name, from: a, to: Math.min(a + piece, f.size) - 1 });
  }
  const one = async (j: { name: string; from: number; to: number }) => {
    let why = "";
    for (let t = 0; t < 12; t++) {
      try {
        const r = await fetch(`${base}${month}/${j.name}`, { headers: { ...auth, Range: `bytes=${j.from}-${j.to}` }, signal: AbortSignal.timeout(600e3) });
        if (r.status !== 206) throw new Error(`HTTP ${r.status}`);
        const body = Buffer.from(await r.arrayBuffer());
        if (body.length !== j.to - j.from + 1) throw new Error("cut short");
        const h = await open(`${dir}/${j.name}`, "r+");
        await h.write(body, 0, body.length, j.from);
        await h.close();
        return;
      } catch (e) {
        why = String(e);
        await Bun.sleep(3000 * (t + 1));
      }
    }
    throw new Error(`${j.name} from ${j.from}: ${why}`);
  };
  await Promise.all(Array.from({ length: 12 }, async () => {
    for (let j = jobs.shift(); j; j = jobs.shift()) await one(j);
  }));
  const made = files.map((f) => f.made.getTime()).sort().pop()!;
  return { params: { dir, as_of: new Date(made).toISOString().slice(0, 10) }, clean: [dir] };
}
