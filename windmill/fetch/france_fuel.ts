/** What France's stations charge: the feed of now, and the year's file of every
 * change (FRANCE_FUEL_YEARS=2007..2025 loads other years; in January last year's
 * too, and the new one once it is there), which is read here as the
 * year is one XML of hundreds of megabytes. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_fuel_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const base = "https://donnees.roulez-eco.fr/opendata";
  const unpack = async (path: string, name: string) => {
    for (const [cmd, what] of [[["curl", "-fsSL", "--retry", "5", "--retry-all-errors", "-m", "900", "-o", `${dir}/${name}.zip`, `${base}/${path}`], "download"], [["python3", "-I", "-c", "import sys,zipfile;z=zipfile.ZipFile(sys.argv[1]);n=z.namelist();assert len(n)==1;open(sys.argv[2],'wb').write(z.read(n[0]))", `${dir}/${name}.zip`, `${dir}/${name}.xml`], "unzip"]] as [string[], string][]) {
      const p = Bun.spawnSync(cmd);
      if (p.exitCode !== 0) throw new Error(`${path}: ${what}: ${p.stderr.toString().slice(-300)}`);
    }
    return new TextDecoder("latin1").decode(await Bun.file(`${dir}/${name}.xml`).arrayBuffer());
  };
  const q = (s: string) => `"${s.replaceAll("&amp;", "&").replaceAll("&apos;", "'").replaceAll("&quot;", '"').replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll('"', '""').replace(/\s+/g, " ").trim()}"`;
  const at = (head: string, k: string) => head.match(new RegExp(` ${k}="([^"]*)"`))?.[1] ?? "";
  const stations = function* (xml: string) {
    for (let i = xml.indexOf("<pdv "); i >= 0; ) {
      const end = xml.indexOf("</pdv>", i), close = xml.indexOf(">", i);
      if (end < 0) break;
      yield [xml.slice(i, close), xml.slice(close + 1, end)];
      i = xml.indexOf("<pdv ", end);
    }
  };
  const PRICE = /<prix nom="([^"]*)" id="\d+" maj="([^"]*)" valeur="([^"]*)"/g;
  const now = ["station,postal_code,road,latitude,longitude,address,city,open_24h,fuel,updated,price"];
  for (const [head, body] of stations(await unpack("instantane", "now")))
    for (const m of body.matchAll(PRICE))
      now.push([at(head, "id"), at(head, "cp"), at(head, "pop"), at(head, "latitude"), at(head, "longitude"), q(body.match(/<adresse>([^<]*)/)?.[1] ?? ""), q(body.match(/<ville>([^<]*)/)?.[1] ?? ""), /automate-24-24="1"/.test(body), m[1], m[2].replace("T", " "), m[3]].join(","));
  if (now.length < 20_000) throw new Error(`${now.length} prices in the feed, 30,000 expected`);
  await Bun.write(`${dir}/now.csv`, now.join("\n") + "\n");
  const today = new Date(), january = today.getUTCMonth() === 0, year = today.getUTCFullYear();
  const [first, last = first] = (process.env.FRANCE_FUEL_YEARS ?? (january ? `${year - 1}..${year}` : `${year}`)).split("..");
  const years: string[] = [];
  for (let y = Number(first); y <= Number(last); y++) {
    if (january && y === year && !(await fetch(`${base}/annee/${y}`, { signal: AbortSignal.timeout(120_000) })).headers.get("content-type")?.includes("zip")) continue; // a year not there is a page
    const out = Bun.file(`${dir}/${y}.csv`).writer({ highWaterMark: 1 << 22 });
    out.write("station,postal_code,fuel,updated,price\n");
    let n = 0;
    for (const [head, body] of stations(await unpack(`annee/${y}`, "year")))
      for (const m of body.matchAll(PRICE)) { out.write(`${at(head, "id")},${at(head, "cp")},${m[1]},${m[2].replace("T", " ")},${m[3]}\n`); n++; }
    await out.end();
    if (n === 0 && january && y === year) continue;
    if (n < 5000 && !(january && y === year)) throw new Error(`${y}: ${n} prices only`);
    years.push(String(y));
    console.error(`${y}: ${n} prices`);
  }
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}
