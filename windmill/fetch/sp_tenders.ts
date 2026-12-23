/** The tenders and contracts of São Paulo's cities, from the state audit court: the
 * files it put out or replaced in the last 40 days, or those of TCE_YEARS
 * (`2024,2025`). A year whose files did not change is left as it is; with nothing
 * new, no file is read. Reached through 172.23.0.1:58444, which the host's
 * tcesp-tunnel.service forwards to the court by the relay in Brazil, as in
 * sp_city_spending.ts: one file every four seconds. Each is unpacked
 * by `unzip`, as basalt does not read the few compressed with Deflate64, and UTF8
 * turns the lines some months of 2023 end in, unquoted and of another encoding; the
 * few of them with a separator inside their text are left out. */
const UTF8 = String.raw`import sys
out=sys.stdout.buffer; turned=lost=0
for l in sys.stdin.buffer:
    try: l.decode('utf-8')
    except UnicodeDecodeError:
        if l.count(b';')!=int(sys.argv[1]): lost+=1; continue
        l=l.replace(b'"',b"'").decode('latin-1').encode('utf-8'); turned+=1
    out.write(l)
if turned or lost: print(turned,'lines turned into UTF-8,',lost,'left out',file=sys.stderr)
`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const site = "transparencia.tce.sp.gov.br";
  const ask = async (path: string, method = "GET") => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(4000);
      let why = "", wait = tries * 10_000;
      try {
        const r = await fetch(`https://172.23.0.1:58444${path}`, { method, headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(1_800_000) } as RequestInit);
        if (r.ok) return r;
        why = `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(60 * tries, Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = (e as Error).message;
      }
      if (tries === 6) throw new Error(`${site}${path} by the relay (tcesp-tunnel.service on the host): ${why}`);
      await Bun.sleep(wait);
    }
  };
  const page = await (await ask("/conjunto-de-dados")).text();
  const all = [...new Set([...page.matchAll(/\/sites\/default\/files\/[^"]*\/((licitacao|ajustes)-(\d{4})([^"/]*)\.zip)/g)].map((m) => m[0]))]
    .map((path) => {
      const [, file, kind, year, rest] = path.match(/\/((licitacao|ajustes)-(\d{4})([^"/]*)\.zip)$/)!;
      return { path, file, year, what: kind === "licitacao" ? "offers" : "contracts", part: rest.replace(/_0$/, "").toLowerCase().replace(/[^a-z0-9]/g, "") || "all" };
    });
  if (all.length < 90) throw new Error(`${all.length} files of tenders and contracts on the court's page, 98 expected`);
  const twice = all.map((f) => `${f.what} ${f.year} ${f.part}`).filter((k, i, a) => a.indexOf(k) !== i);
  if (twice.length) throw new Error(`the court lists two files for ${twice.join(", ")}`);
  const wanted = process.env.TCE_YEARS?.split(","), files: typeof all = [];
  for (const f of all) {
    if (wanted ? wanted.includes(f.year) : Date.now() - Date.parse((await ask(f.path, "HEAD")).headers.get("last-modified") ?? "") < 40 * 86400e3) files.push(f);
  }
  const dir = `${process.env.TMPDIR ?? "/tmp"}/vent_data_sp_tenders_${process.pid}`;
  for (const f of files) {
    for (let tries = 1; ; tries++) {
      const r = await ask(f.path), size = Number(r.headers.get("content-length"));
      try {
        await Bun.write(`${dir}/${f.file}`, r);
      } catch (e) {
        console.error(`${f.path}: ${(e as Error).message}`);
      }
      if (size > 0 && Bun.file(`${dir}/${f.file}`).size === size) break;
      if (tries === 4) throw new Error(`${site}${f.path}: cut short`);
    }
    const zip = f.file;
    f.file = zip.replace(".zip", ".csv.gz");
    const p = Bun.spawnSync(["bash", "-o", "pipefail", "-c", 'unzip -p "$1" | python3 -I -c "$3" "$4" | gzip -1 > "$2"', "sh", `${dir}/${zip}`, `${dir}/${f.file}`, UTF8, f.what === "offers" ? "20" : "26"]);
    if (p.exitCode !== 0) throw new Error(`could not unpack ${zip}: ${p.stderr.toString().slice(0, 300)}`);
    if (p.stderr.length) console.error(`${zip}: ${p.stderr.toString().trim()}`);
    await Bun.file(`${dir}/${zip}`).delete();
  }
  await Bun.write(`${dir}/parts.csv`, ["what|year|part|file", ...files.map((f) => `${f.what}|${f.year}|${f.part}|${f.file}`)].join("\n") + "\n");
  return { params: { dir, years: [...new Set(files.map((f) => f.year))].join(",") }, clean: [dir] };
}
