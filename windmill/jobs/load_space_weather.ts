// f/data/load_space_weather: NOAA SWPC: Kp forecast, storm scales, solar flares and alerts (replace; merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/space_weather.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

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

const SQL = "-- Space weather now, from NOAA's Space Weather Prediction Center; public domain:\n--   space_weather_days    NOAA's storm scales for today and the chance of storms in\n--                         the next three days\n--   space_weather_kp      the Kp index each three hours of the last week and forecast\n--                         for the next three days\n--   solar_flares          the Sun's X-ray flares, kept since December 2026\n--   space_weather_alerts  NOAA's watches, warnings and alerts, kept likewise\n-- G is for magnetic storms (power grids, GPS, auroras), R for radio blackouts, S for\n-- radiation storms; each goes from 0, none, to 5, extreme. A Kp of 5 is a G1 storm.\n-- A flare's class goes A, B, C, M, X, each ten times the one before. Times are UTC.\n-- NOAA's own page is the official word: https://www.swpc.noaa.gov.\n\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/space_weather_days.parquet' REPLACE AS\nSELECT CAST(day AS DATE) AS day, CAST(ahead AS INT) AS days_ahead, try_cast(g AS INT) AS magnetic_storm_g, try_cast(r AS INT) AS radio_blackout_r, try_cast(s AS INT) AS radiation_storm_s,\n       try_cast(minor AS INT) AS minor_blackout_pct, try_cast(major AS INT) AS major_blackout_pct, try_cast(proton AS INT) AS radiation_storm_pct, now() AS fetched_at\nFROM '${dir}/scales.ndjson' ORDER BY days_ahead;\n\nLOAD INTO 's3://vent-data/serve/space_weather_kp.parquet' REPLACE AS\nSELECT CAST(time_tag AS TIMESTAMP) AS starts_at, CAST(kp AS DOUBLE) AS kp, observed AS status, CASE WHEN kp >= 9 THEN 5 WHEN kp >= 8 THEN 4 WHEN kp >= 7 THEN 3 WHEN kp >= 6 THEN 2 WHEN kp >= 5 THEN 1 ELSE 0 END AS storm_g, now() AS fetched_at\nFROM '${dir}/kp.ndjson' ORDER BY starts_at;\n\nLOAD INTO 's3://vent-data/lake/solar_flares/' WITH (format = 'delta') UPSERT ON (began_at, satellite) AS\nSELECT CAST(begin_datetime AS TIMESTAMP) AS began_at, CAST(max_datetime AS TIMESTAMP) AS peaked_at, CAST(end_datetime AS TIMESTAMP) AS ended_at, particulars1 AS class, observatory AS satellite, nullif(location, '') AS sun_position, try_cast(region AS INT) AS sunspot_region, now() AS fetched_at\nFROM '${dir}/flares.ndjson'\nWHERE particulars1 IS NOT NULL\nQUALIFY row_number() OVER (PARTITION BY begin_datetime, observatory ORDER BY max_datetime DESC) = 1;\n\nLOAD INTO 's3://vent-data/lake/space_weather_alerts/' WITH (format = 'delta') UPSERT ON (product_id, issued_at) AS\nSELECT product_id, CAST(issue_datetime AS TIMESTAMP) AS issued_at, regexp_extract(message, '\\n((WATCH|WARNING|ALERT|SUMMARY|EXTENDED WARNING|CONTINUED ALERT|CANCEL[A-Z ]*)[^\\r\\n]*)', 1) AS title, replace(message, '\\r', '') AS message, now() AS fetched_at\nFROM '${dir}/alerts.ndjson'\nQUALIFY row_number() OVER (PARTITION BY product_id, issue_datetime ORDER BY length(message) DESC) = 1;\n\nLOAD INTO 's3://vent-data/serve/solar_flares.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/solar_flares/' ORDER BY began_at;\nLOAD INTO 's3://vent-data/serve/space_weather_alerts.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/space_weather_alerts/' ORDER BY issued_at;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("space_weather", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
