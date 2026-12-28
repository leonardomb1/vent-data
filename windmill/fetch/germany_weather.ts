/** The German weather service's monthly averages of each state, a sheet a month of
 * the year with a column a state. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_germany_weather_${process.pid}`;
  const base = "https://opendata.dwd.de/climate_environment/CDC/regional_averages_DE/monthly";
  const out = ["what,state,month,value"];
  for (const [what, folder, code] of [["temperature", "air_temperature_mean", "tm"], ["rain", "precipitation", "rr"], ["sun", "sunshine_duration", "sd"]])
    for (let m = 1; m <= 12; m++) {
      const url = `${base}/${folder}/regional_averages_${code}_${String(m).padStart(2, "0")}.txt`;
      const r = await fetch(url, { signal: AbortSignal.timeout(60_000) });
      if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
      const lines = (await r.text()).split(/\r?\n/).map((l) => l.split(";").map((c) => c.trim()));
      const head = lines.find((l) => l[0] === "Jahr");
      if (!head) throw new Error(`${url} has no heading`);
      for (const l of lines) if (/^\d{4}$/.test(l[0])) head.forEach((s, i) => { if (i > 1 && s && l[i] && !l[i].startsWith("-999")) out.push(`${what},${s},${l[0]}-${String(m).padStart(2, "0")}-01,${l[i]}`); });
    }
  if (out.length < 50_000) throw new Error(`${out.length} figures of the weather only`);
  await Bun.write(`${dir}/weather.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}
