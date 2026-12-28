/** What Germany's power stations make each hour (SMARD), a file a week and source:
 * the last GERMANY_POWER_WEEKS weeks (3), or `all` since 2015. The prices, whose
 * licence the regulator is still looking at, are not asked for. */
const SERIES: Record<string, number> = { used_mw: 410, brown_coal_mw: 1223, nuclear_mw: 1224, offshore_wind_mw: 1225, hydro_mw: 1226, other_fossil_mw: 1227, other_renewable_mw: 1228, biomass_mw: 4066, onshore_wind_mw: 4067, solar_mw: 4068, hard_coal_mw: 4069, pumped_storage_mw: 4070, gas_mw: 4071, pumping_mw: 4387 };
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_germany_power_${process.pid}`;
  const get = async (url: string, missing = false) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(60_000) });
        if (missing && r.status === 404) return null;
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return (await r.json()) as any;
      } catch (e) {
        if (tries === 6) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 4000);
      }
    }
  };
  const base = "https://www.smard.de/app/chart_data";
  const all: number[] = (await get(`${base}/410/DE/index_hour.json`)).timestamps;
  const asked = process.env.GERMANY_POWER_WEEKS ?? "3";
  const weeks = asked === "all" ? all : all.slice(-Number(asked));
  const names = Object.keys(SERIES);
  const jobs = weeks.flatMap((w) => names.map((n) => [w, n] as const));
  const table = new Map<number, Map<number, Record<string, number>>>(weeks.map((w) => [w, new Map()]));
  let at = 0;
  await Promise.all(Array.from({ length: 4 }, async () => {
    while (at < jobs.length) {
      const [w, n] = jobs[at++];
      const d = await get(`${base}/${SERIES[n]}/DE/${SERIES[n]}_DE_hour_${w}.json`, true);
      for (const [t, v] of (d?.series ?? []) as [number, number | null][]) {
        if (v === null) continue;
        const rows = table.get(w)!;
        if (!rows.has(t)) rows.set(t, {});
        rows.get(t)![n] = v;
      }
      await Bun.sleep(120);
    }
  }));
  const kept: string[] = [];
  for (const [w, rows] of table) {
    const lines = [...rows].filter(([, r]) => r.used_mw !== undefined).sort((a, b) => a[0] - b[0]).map(([t, r]) => [new Date(t).toISOString().slice(0, 19).replace("T", " "), ...names.map((n) => r[n] ?? "")].join(","));
    if (!lines.length) continue;
    const day = new Date(w + 7_200_000).toISOString().slice(0, 10);
    await Bun.write(`${dir}/${day}.csv`, `time_utc,${names.join(",")}\n${lines.join("\n")}\n`);
    kept.push(day);
  }
  if (!kept.length) throw new Error("no hour of SMARD was read");
  return { params: { dir, weeks: kept.join(",") }, clean: [dir] };
}
