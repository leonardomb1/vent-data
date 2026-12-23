/** Eclipses of 1901 to 2100 (Fred Espenak, NASA), gravitational-wave events (GWOSC)
 * and galaxies, nebulae and clusters (OpenNGC). The eclipse tables are text cut in
 * columns: each line is read by its fields, and each century must have all of its. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_sky_${process.pid}`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        await Bun.sleep(1000);
        return new TextDecoder(url.includes("eclipse.gsfc") ? "latin1" : "utf-8").decode(await r.arrayBuffer());
      } catch (e) {
        if (tries === 4) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 10_000);
      }
    }
  };
  const months = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");
  const deg = (s: string) => (/[SW]$/.test(s) ? "-" : "") + String(Number(s.slice(0, -1)));
  const lines = (html: string) => html.replace(/<[^>]+>/g, "").split("\n").map((l) => l.trim()).filter((l) => /^\d{5} +\d{4} [A-Z][a-z]{2} \d\d /.test(l));
  const time = (x: string[]) => `${x[1]}-${String(months.indexOf(x[2]) + 1).padStart(2, "0")}-${x[3]} ${x[4]}`;
  const kind: Record<string, string> = { T: "total", A: "annular", H: "hybrid", P: "partial", N: "penumbral" };
  const out = ["what,number,greatest_at_tt,delta_t_s,saros,type,magnitude,lat,lon,sun_altitude,path_km,duration_s"];
  for (const [what, path, counts] of [["sun", "SEcat5/SE", [228, 224]], ["moon", "LEcat5/LE", [229, 228]]] as const) for (const [i, span] of ["1901-2000", "2001-2100"].entries()) {
    const rows = lines(await get(`https://eclipse.gsfc.nasa.gov/${path}${span}.html`));
    if (rows.length !== counts[i]) throw new Error(`${rows.length} eclipses of the ${what} in ${span}, ${counts[i]} expected`);
    for (const l of rows) {
      const x = l.split(/\s+/), type = kind[x[8][0]];
      if (!type) throw new Error(`an eclipse of type ${x[8]}: ${l}`);
      if (what === "sun") {
        const d = x[15]?.match(/^(\d+)m(\d+)s$/);
        out.push([what, x[0], time(x), x[5], x[7], type, x[11], deg(x[12]), deg(x[13]), x[14], /^\d+$/.test(x[15] ?? "") ? x[15] : "", ((m) => (m ? Number(m[1]) * 60 + Number(m[2]) : ""))((x[16] ?? "").match(/^(\d+)m(\d+)s$/) ?? d)].join(","));
      } else {
        const [total, lat, lon] = x.slice(-3), umbral = x[12];
        out.push([what, x[0], time(x), x[5], x[7], type, type === "penumbral" ? x[11] : umbral, deg(lat), deg(lon), "", "", total === "-" ? "" : Math.round(Number(total) * 60)].join(","));
      }
    }
  }
  await Bun.write(`${dir}/eclipses.csv`, out.join("\n") + "\n");
  const events = JSON.parse(await get("https://gwosc.org/eventapi/json/allevents/")).events as Record<string, object>;
  if (Object.keys(events).length < 700) throw new Error(`${Object.keys(events).length} gravitational-wave events, over 700 expected`);
  await Bun.write(`${dir}/waves.ndjson`, Object.values(events).map((e) => JSON.stringify({ ...e, catalog: (e as Record<string, unknown>)["catalog.shortName"] })).join("\n") + "\n");
  for (const f of ["NGC", "addendum"]) await Bun.write(`${dir}/${f}.csv`, await get(`https://raw.githubusercontent.com/mattiaverga/OpenNGC/master/database_files/${f}.csv`));
  return { params: { dir }, clean: [dir] };
}
