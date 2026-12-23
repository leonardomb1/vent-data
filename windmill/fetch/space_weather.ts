/** NOAA's space weather: the storm scales of today and the next three days, the Kp
 * forecast, the last week's solar flares and events, and the alerts in force lately. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_space_weather_${process.pid}`;
  const get = async (path: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`https://services.swpc.noaa.gov/${path}`, { signal: AbortSignal.timeout(60_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return await r.json();
      } catch (e) {
        if (tries === 3) throw new Error(`NOAA SWPC ${path}: ${(e as Error).message}`);
        await Bun.sleep(60_000);
      }
    }
  };
  const write = (name: string, rows: object[]) => Bun.write(`${dir}/${name}.ndjson`, rows.map((r) => JSON.stringify(r)).join("\n") + "\n");
  const scales = await get("products/noaa-scales.json");
  await write("scales", ["0", "1", "2", "3"].map((k) => ({ ahead: Number(k), day: scales[k].DateStamp, g: scales[k].G.Scale, r: scales[k].R.Scale, s: scales[k].S.Scale, minor: scales[k].R.MinorProb, major: scales[k].R.MajorProb, proton: scales[k].S.Prob })));
  await write("kp", await get("products/noaa-planetary-k-index-forecast.json"));
  const events = await get("json/edited_events.json");
  await write("flares", events.filter((e: { type: string }) => e.type === "XRA"));
  await write("alerts", await get("products/alerts.json"));
  return { params: { dir }, clean: [dir] };
}
