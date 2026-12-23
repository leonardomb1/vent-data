/** The Kp and ap index of every three hours since 1932, from GFZ Potsdam's file. Its
 * other file adds sunspot numbers, whose licence bars commercial use: not taken. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const file = `/tmp/vent_data_kp_index_${process.pid}.csv`;
  for (let tries = 1; ; tries++) {
    try {
      const r = await fetch("https://kp.gfz.de/app/files/Kp_ap_since_1932.txt", { signal: AbortSignal.timeout(120_000) });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const rows = (await r.text()).split("\n").filter((l) => /^\d{4} /.test(l)).map((l) => l.trim().split(/\s+/));
      if (rows.length < 277_000 || rows.some((x) => x.length !== 10)) throw new Error(`${rows.length} rows, or another layout`);
      await Bun.write(file, ["starts_at,kp,ap,definitive", ...rows.map((x) => `${x[0]}-${x[1]}-${x[2]} ${x[3].slice(0, 2)}:00:00,${x[7]},${x[8]},${x[9]}`)].join("\n") + "\n");
      return { params: { file }, clean: [file] };
    } catch (e) {
      if (tries === 4) throw new Error(`GFZ's Kp: ${(e as Error).message}`);
      await Bun.sleep(tries * 20_000);
    }
  }
}
