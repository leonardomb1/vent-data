// f/data/load_germany_weather: DWD: each German state's weather by month (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/germany_weather.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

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

const SQL = "-- The weather of each German state and of Germany by month, for temperature and\n-- rain since 1881 and sunshine since 1951 (the weather service, DWD):\n--   germany_weather  mean temperature, rain and hours of sun, each beside what the\n--                    same month was like from 1991 to 2020\n-- Brandenburg comes with Berlin, Lower Saxony with Hamburg and Bremen. Downloaded\n-- first (windmill/fetch/germany_weather.ts). CC BY 4.0, Deutscher Wetterdienst.\n\n-- The folder of the downloaded sheet.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/germany_weather.parquet' REPLACE AS\nWITH w AS (\n  SELECT CASE state WHEN 'Deutschland' THEN 'Germany' WHEN 'Brandenburg/Berlin' THEN 'Brandenburg and Berlin' WHEN 'Niedersachsen/Hamburg/Bremen' THEN 'Niedersachsen, Hamburg and Bremen' WHEN 'Baden-Wuerttemberg' THEN 'Baden-Württemberg' WHEN 'Thueringen' THEN 'Thüringen' ELSE state END AS state, CAST(month AS DATE) AS month,\n         max(CASE WHEN what = 'temperature' THEN CAST(value AS DOUBLE) END) AS temperature_c, max(CASE WHEN what = 'rain' THEN CAST(value AS DOUBLE) END) AS rain_mm, max(CASE WHEN what = 'sun' THEN CAST(value AS DOUBLE) END) AS sun_hours\n  FROM (SELECT * FROM '${dir}/weather.csv' WITH (format = 'csv', all_varchar = true)) r\n  WHERE state NOT IN ('Thueringen/Sachsen-Anhalt', 'Brandenburg', 'Niedersachsen')\n  GROUP BY state, month\n),\nn AS (SELECT state, month(month) AS m, avg(temperature_c) AS t, avg(rain_mm) AS r, avg(sun_hours) AS s FROM w WHERE month BETWEEN DATE '1991-01-01' AND DATE '2020-12-31' GROUP BY state, month(month))\nSELECT w.state, w.month, w.temperature_c, n.t AS usual_temperature_c, w.rain_mm, n.r AS usual_rain_mm, w.sun_hours, n.s AS usual_sun_hours, now() AS fetched_at\nFROM w JOIN n ON n.state = w.state AND n.m = month(w.month)\nORDER BY state, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("germany_weather", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
