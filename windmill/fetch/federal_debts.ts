/** The federal debt office's (PGFN) files of everyone it collects from: the newest
 * quarter's three zips, 1.5 GB, from a server slow on each connection, so in parts of
 * 16 MB, eight at a time, each tried again. The zips are read as they are. PGFN_DIR
 * names a folder that has them already. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { mkdir, open, readdir } = await import("node:fs/promises");
  const site = "https://dadosabertos.pgfn.gov.br/", PART = 16 << 20;
  const ask = async (url: string, init: RequestInit = {}) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { ...init, signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return { headers: r.headers, body: Buffer.from(await r.arrayBuffer()) };
      } catch (e) {
        if (tries === 8) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const quarter = [...(await ask(site)).body.toString().matchAll(/href="(\d{4}_trimestre_\d\d)\/"/g)].map((m) => m[1]).sort().at(-1);
  if (!quarter) throw new Error("no quarter in PGFN's list: it moved its files");
  const names = [...new Set([...(await ask(`${site}${quarter}/`)).body.toString().matchAll(/href="(Dados_abertos_[^"]+\.zip)"/g)].map((m) => m[1]))];
  const kinds: [string, RegExp][] = [["fgts", /_FGTS/i], ["social security", /_Previdenciario/i], ["tax", /_(Sistema_SIDA|Nao_Previdenciario)/i]];
  const dir = process.env.PGFN_DIR ?? `/tmp/vent_data_federal_debts_${process.pid}`;
  await mkdir(dir, { recursive: true });
  const files: string[] = [];
  for (const [kind, which] of kinds) {
    const name = names.find((n) => which.test(n));
    if (!name) throw new Error(`no file of ${kind} debts in ${quarter}`);
    const path = `${dir}/${name}`;
    if (!(await readdir(dir)).includes(name)) {
      const size = Number((await ask(`${site}${quarter}/${name}`, { method: "HEAD" })).headers.get("content-length"));
      if (!size) throw new Error(`${name}: no size given`);
      const file = await open(path, "w");
      const parts = Array.from({ length: Math.ceil(size / PART) }, (_, i) => i * PART);
      await Promise.all(Array.from({ length: 8 }, async () => {
        for (let from = parts.shift(); from !== undefined; from = parts.shift()) {
          const to = Math.min(size, from + PART), { body } = await ask(`${site}${quarter}/${name}`, { headers: { Range: `bytes=${from}-${to - 1}` } });
          if (body.length !== to - from) throw new Error(`${name}: ${body.length} bytes of ${to - from}`);
          await file.write(body, 0, body.length, from);
        }
      }));
      await file.close();
    }
    const p = Bun.spawn(["python3", "-I", "-c", "import sys, zipfile\nprint('\\n'.join(zipfile.ZipFile(sys.argv[1]).namelist()))", path], { stdout: "pipe" });
    const members = (await new Response(p.stdout).text()).split("\n").filter((m) => /\.csv$/i.test(m));
    if ((await p.exited) !== 0 || !members.length) throw new Error(`${name}: a damaged zip`);
    files.push(...members.map((m) => `${kind}|${name}|${m}`));
  }
  return { params: { dir, files: files.join(","), quarter: quarter.replace("_trimestre_0", "-Q") }, clean: process.env.PGFN_DIR ? [] : [dir] };
}
