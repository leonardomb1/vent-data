/** What US listed companies report to the SEC: its nightly archive of every figure
 * in their accounts (1.4 GB, a JSON file a company), turned into two CSVs, with
 * their tickers and, from its last four quarterly sets, their industry and place.
 * A figure is repeated by every filing that prints it: for each period the SEC
 * names in a `frame`, the latest filing is kept, and a proxy statement (14A) only
 * where no accounts have it, as those carry slips such as billions for millions. The SEC wants to know who asks: in
 * Windmill the variable f/data/sec_contact, by hand SEC_CONTACT in
 * r2/sources.env. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { inflateRawSync } = await import("node:zlib");
  const contact = process.env.WM_WORKSPACE
    ? await (await import("windmill-client")).getVariable("f/data/sec_contact")
    : /^SEC_CONTACT=(.+)$/m.exec(await Bun.file("r2/sources.env").text())?.[1]?.trim();
  if (!contact) throw new Error("no contact for the SEC: see windmill/fetch/us_companies.ts");
  const dir = `/tmp/vent_data_us_companies_${process.pid}`;
  const get = async (url: string, missing = false) => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(300);
      try {
        const r = await fetch(url, { headers: { "User-Agent": `vent ${contact}` }, signal: AbortSignal.timeout(900_000) });
        if (missing && r.status === 404) return null;
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return r;
      } catch (e) {
        if (tries === 4) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const clean = (s: unknown) => String(s ?? "").replace(/[\t\r\n"]+/g, " ").trim();

  const tickers = await (await get("https://www.sec.gov/files/company_tickers_exchange.json"))!.json() as { data: [number, string, string, string | null][] };
  await Bun.write(`${dir}/tickers.csv`, ["cik\tname\tticker\texchange", ...tickers.data.map((t) => t.map(clean).join("\t"))].join("\n") + "\n");
  const now = new Date();
  for (let q = now.getUTCFullYear() * 4 + Math.floor(now.getUTCMonth() / 3), found = 0, asked = 0; found < 4 && asked < 7; q--, asked++) {
    const r = await get(`https://www.sec.gov/files/dera/data/financial-statement-data-sets/${Math.floor(q / 4)}q${(q % 4) + 1}.zip`, true);
    if (r) { await Bun.write(`${dir}/set_${found}.zip`, r); found++; }
    if (asked === 6 && found < 4) throw new Error("the SEC's quarterly sets moved");
  }

  await Bun.write(`${dir}/facts.zip`, (await get("https://www.sec.gov/Archives/edgar/daily-index/xbrl/companyfacts.zip"))!);
  const zip = await Bun.file(`${dir}/facts.zip`).bytes();
  await (await import("node:fs/promises")).rm(`${dir}/facts.zip`);
  const view = new DataView(zip.buffer, zip.byteOffset, zip.length);
  const end = zip.length - 22;
  if (view.getUint32(end, true) !== 0x06054b50) throw new Error("companyfacts.zip came cut short");
  const facts = Bun.file(`${dir}/facts.csv`).writer({ highWaterMark: 1 << 22 });
  facts.write("cik\ttaxonomy\tconcept\tunit\tstart\tend\tvalue\tfiscal_year\tfiscal_period\tform\tfiled\tfiling\tframe\n");
  const concepts = new Map<string, string>(), names = ["cik\tname"];
  const text = new TextDecoder();
  let at = view.getUint32(end + 16, true), companies = 0, rows = 0;
  while (at < end && view.getUint32(at, true) === 0x02014b50) {
    const packed = view.getUint16(at + 10, true) !== 0, size = view.getUint32(at + 20, true), local = view.getUint32(at + 42, true);
    const from = local + 30 + view.getUint16(local + 26, true) + view.getUint16(local + 28, true);
    const cik = Number(/^CIK(\d+)\.json$/.exec(text.decode(zip.subarray(at + 46, at + 46 + view.getUint16(at + 28, true))))?.[1]);
    at += 46 + view.getUint16(at + 28, true) + view.getUint16(at + 30, true) + view.getUint16(at + 32, true);
    const body = zip.subarray(from, from + size);
    const c = JSON.parse(text.decode(packed ? inflateRawSync(body) : body)) as { entityName: string; facts?: Record<string, Record<string, { label: string; units: Record<string, Record<string, unknown>[]> }>> };
    if (!c.facts || !cik) continue;
    companies++;
    names.push(`${cik}\t${clean(c.entityName)}`);
    for (const [taxonomy, all] of Object.entries(c.facts)) for (const [concept, f] of Object.entries(all)) {
      const key = `${taxonomy}\t${concept}`;
      if (!concepts.has(key)) concepts.set(key, clean(f.label));
      for (const [unit, list] of Object.entries(f.units)) {
        const frames = new Map<string, string>(), best = new Map<string, Record<string, unknown>>();
        for (const x of list) if (x.frame) frames.set(`${x.start}|${x.end}`, String(x.frame));
        for (const x of list) {
          const period = `${x.start}|${x.end}`, b = best.get(period);
          if (!frames.has(period)) continue;
          const proxy = / 14A/.test(String(x.form)), bProxy = b && / 14A/.test(String(b.form));
          if (!b || (bProxy && !proxy) || (bProxy === proxy && String(x.filed) >= String(b.filed))) best.set(period, x);
        }
        for (const [period, x] of best) {
          facts.write(`${cik}\t${key}\t${clean(unit)}\t${x.start ?? ""}\t${x.end}\t${x.val}\t${x.fy ?? ""}\t${x.fp ?? ""}\t${clean(x.form)}\t${x.filed}\t${x.accn}\t${frames.get(period)}\n`);
          rows++;
        }
      }
    }
    if (companies % 500 === 0) await facts.flush();
  }
  await facts.end();
  if (companies < 10_000) throw new Error(`${companies} companies in the archive, over 10,000 expected`);
  console.error(`${companies} companies, ${rows} figures`);
  await Bun.write(`${dir}/names.csv`, names.join("\n") + "\n");
  await Bun.write(`${dir}/concepts.csv`, ["taxonomy\tconcept\tlabel", ...[...concepts].map(([k, v]) => `${k}\t${v}`)].join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}
