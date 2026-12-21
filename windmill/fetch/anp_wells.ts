/** ANP's production of every oil and gas well, 2005 to 2023, from its zips, as one
 * CSV. An archive may hold a year twice, whole and by month: the whole one is read
 * where there is one (some monthly files of 2010 and 2011 are damaged). The
 * pre-salt files repeat wells of the offshore ones, so they only mark them. Some
 * months write a well without its dashes and with zeros (1CP0001SE): it is given
 * the name the other months use (1-CP-1-SE). Needs
 * `unzip`: this pipeline is run by hand, on the host. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/producao-de-petroleo-e-gas-natural-por-poco";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return await r.arrayBuffer();
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const run = (...cmd: string[]) => {
    const p = Bun.spawnSync(cmd);
    if (p.exitCode !== 0) throw new Error(`${cmd.join(" ")}: ${p.stderr}`);
    return p.stdout;
  };
  const text = (b: Uint8Array) => {
    try { return new TextDecoder("utf-8", { fatal: true }).decode(b); } catch { return new TextDecoder("windows-1252").decode(b); }
  };
  const dir = `/tmp/vent_data_anp_wells_${process.pid}`;
  const html = new TextDecoder().decode(await get(page));
  const links = [...new Set([...html.matchAll(/href="([^"]+\.zip)"/g)].map((m) => m[1]))];
  const sea = new Set<string>(), rows = new Map<string, string[]>(), presal = new Set<string>(), presalYears = new Set<string>();
  for (let i = 0; i < links.length; i += 6) {
    await Promise.all(links.slice(i, i + 6).map(async (url, k) => Bun.write(`${dir}/${i + k}.zip`, await get(url))));
  }
  for (let i = 0; i < links.length; i++) {
    const zip = `${dir}/${i}.zip`, folder = `${dir}/${i}`;
    run("unzip", "-q", "-o", zip, "-d", folder);
    const files = [...new Bun.Glob("**/*.csv").scanSync(folder)];
    const whole = files.filter((f) => !/\d{4}_\d\d_[^/]*$/.test(f));
    for (const f of whole.length ? whole : files) {
      const kind = /presal/i.test(f) ? "presal" : /_mar\.csv$/i.test(f) ? "sea" : "land";
      const seen = new Set<string>();
      for (const line of text(await Bun.file(`${folder}/${f}`).bytes()).split(/\r?\n/)) {
        const c = line.split(";").map((x) => x.trim().replaceAll('"', ""));
        if (!/^\d{4}\/\d\d$/.test(c[7] ?? "") || seen.has(line)) continue;
        seen.add(line);
        const key = `${c[7]};${c[2]}`;
        if (kind === "presal") { presal.add(key); presalYears.add(c[7].slice(0, 4)); continue; }
        if (kind === "sea") sea.add(key);
        rows.set(line, c);
      }
    }
  }
  const bare = (name: string) => name.replace(/[-\s]/g, "").replace(/([A-Z])0+(?=\d)/g, "$1");
  const usual = new Map<string, Set<string>>();
  for (const c of rows.values()) if (c[2].includes("-")) usual.set(bare(c[2]), (usual.get(bare(c[2])) ?? new Set()).add(c[2]));
  const named = (name: string) => {
    const found = name.includes("-") ? undefined : usual.get(bare(name));
    return found?.size === 1 ? [...found][0] : name;
  };
  const out = ["month;place;presal;state;basin;well;field;operator;oil;condensate;gas_associated;gas_free;water;hours"];
  for (const c of rows.values()) {
    const key = `${c[7]};${c[2]}`;
    out.push([c[7], sea.has(key) ? "sea" : "land", presalYears.has(c[7].slice(0, 4)) ? String(presal.has(key)) : "", c[0], c[1], named(c[2]), c[4], c[5], c[8], c[9], c[11], c[12], c[15], c[18] ?? ""].join(";"));
  }
  await Bun.write(`${dir}/wells.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}
