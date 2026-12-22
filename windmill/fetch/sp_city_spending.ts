/** What São Paulo's cities spend and take in, from the state audit court. A closed
 * year is one file of every city; the current year is one file a city. By itself it
 * takes the current year whole, and a yearly file the court replaced in the last
 * eight days. TCE_YEARS (`2023,2024`) takes those closed years instead, and
 * TCE_CITIES (`indaiatuba,itu`) those cities of the current year. The court's site
 * answers only Brazilian addresses, so it is reached through 172.23.0.1:58444, which
 * the host's tcesp-tunnel.service forwards to it by the relay in Brazil; the
 * certificate checked is still the court's. It answers 429 to a hurried reader: one
 * file every four seconds. The yearly spending of 2014 to 2017 is compressed with
 * Deflate64, which basalt does not read: `unzip` unpacks it. */
const LAYOUTS = { nr_identificador_despesa: "two", identificador_despesa: "one", ds_tipo: "two", ds_rubrica: "one" };

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { constants, inflateRawSync } = await import("node:zlib");
  const site = "transparencia.tce.sp.gov.br", files = "/sites/default/files";
  const ask = async (path: string, method = "GET") => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(4000);
      let why = "", wait = tries * 10_000;
      try {
        const r = await fetch(`https://172.23.0.1:58444${path}`, { method, headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(3_600_000) } as RequestInit);
        if (r.ok || r.status === 404) return r;
        why = `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(60 * tries, Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = (e as Error).message;
      }
      if (tries === 6) throw new Error(`${site}${path} by the relay (tcesp-tunnel.service on the host): ${why}`);
      await Bun.sleep(wait);
    }
  };
  const dir = `${process.env.TMPDIR ?? "/tmp"}/vent_data_sp_city_spending_${process.pid}`;
  const keep = async (path: string, to: string) => {
    for (let tries = 1; ; tries++) {
      const r = await ask(path);
      if (r.status === 404) return false;
      const size = Number(r.headers.get("content-length"));
      try {
        await Bun.write(`${dir}/${to}`, r);
      } catch (e) {
        console.error(`${path}: ${(e as Error).message}`);
      }
      if (size > 0 && Bun.file(`${dir}/${to}`).size === size) return true;
      if (tries === 4) throw new Error(`${site}${path}: cut short, ${Bun.file(`${dir}/${to}`).size} of ${size} bytes`);
    }
  };
  // A file's name, unpacked if need be, and its layout, told by its first line.
  const look = async (zip: string) => {
    const head = Buffer.from(await Bun.file(`${dir}/${zip}`).slice(0, 65536).arrayBuffer());
    let file = zip, first = "";
    if (head.readUInt16LE(8) === 9) {
      file = zip.replace(".zip", ".csv");
      const p = Bun.spawnSync(["sh", "-c", 'unzip -p "$1" > "$2"', "sh", `${dir}/${zip}`, `${dir}/${file}`]);
      if (p.exitCode !== 0) throw new Error(`could not unpack ${zip}: ${p.stderr.toString().slice(0, 300)}`);
      await Bun.file(`${dir}/${zip}`).delete();
      first = await Bun.file(`${dir}/${file}`).slice(0, 4096).text();
    } else first = inflateRawSync(head.subarray(30 + head.readUInt16LE(26) + head.readUInt16LE(28)), { finishFlush: constants.Z_SYNC_FLUSH }).toString("latin1");
    const names = first.split("\n")[0].trim().split(";");
    const layout = Object.entries(LAYOUTS).find(([c]) => names.includes(c))?.[1];
    if (!layout) throw new Error(`${zip}: the court changed its columns: ${names.join(";").slice(0, 600)}`);
    return `${file}|${layout}`;
  };
  const spending: string[] = [], income: string[] = [];
  const now = new Date().getUTCFullYear();
  let years = process.env.TCE_YEARS?.split(",") ?? [];
  if (!years.length && !process.env.TCE_CITIES) for (const y of [now - 2, now - 1]) {
    const r = await ask(`${files}/conjunto-dados/despesas-${y}.zip`, "HEAD");
    if (r.ok && Date.now() - Date.parse(r.headers.get("last-modified") ?? "") < 8 * 86400e3) years.push(String(y));
  }
  for (const y of years) for (const [name, list] of [["despesas", spending], ["receitas", income]] as const) {
    if (!(await keep(`${files}/conjunto-dados/${name}-${y}.zip`, `${name}-${y}.zip`))) throw new Error(`the court has no ${name}-${y}.zip`);
    list.push(`${y}|${await look(`${name}-${y}.zip`)}|serve/${name === "despesas" ? "sp_city_spending" : "sp_city_income"}/${y}`);
  }
  let current = "";
  if (!process.env.TCE_YEARS) {
    const all = ((await (await ask("/api/json/municipios")).json()) as { municipio: string }[]).map((c) => c.municipio);
    if (all.length < 640) throw new Error(`${all.length} cities in the court's list, 644 expected`);
    const cities = process.env.TCE_CITIES?.split(",") ?? all;
    for (const c of cities) for (const [name, list] of [["despesas", spending], ["receitas", income]] as const) {
      if (await keep(`${files}/csv/${name}-${c}-${now}.zip`, `${name}-${c}.zip`)) list.push(`${now}|${await look(`${name}-${c}.zip`)}|lake/${name === "despesas" ? "sp_city_spending" : "sp_city_income"}/${now}/${c}`);
      else console.error(`no ${name} of ${c} in ${now}`);
    }
    if (spending.length) current = String(now);
    if (!process.env.TCE_CITIES && spending.length < 0.9 * all.length && new Date().getUTCMonth() > 3) throw new Error(`${spending.length} of ${all.length} cities have spending in ${now}`);
  }
  await Bun.write(`${dir}/parts.csv`, ["what|year|file|layout|target", ...spending.map((x) => `spending|${x}`), ...income.map((x) => `income|${x}`)].join("\n") + "\n");
  return { params: { dir, years: [...years, current].filter(Boolean).join(","), current: current || "none" }, clean: [dir] };
}
