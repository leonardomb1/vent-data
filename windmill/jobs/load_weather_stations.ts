// f/data/load_weather_stations: NOAA: every weather station's days of this year (replace the year).
// The SQL is a copy of ~/remote/vent-data/pipelines/weather_stations.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** NOAA's hourly readings of a year, a Parquet file a station (12,600 files, 5 GB),
 * shared out in eight folders so that each fits in memory:
 * this year's, or WEATHER_YEAR's. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const base = "https://noaa-ghcnh-pds.s3.amazonaws.com/";
  const year = process.env.WEATHER_YEAR ?? String(new Date(Date.now() - 5 * 86_400_000).getUTCFullYear());
  const dir = `/tmp/vent_data_weather_stations_${process.pid}`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return await r.arrayBuffer();
      } catch (e) {
        if (tries === 5) throw e;
        await Bun.sleep(tries * 2000);
      }
    }
  };
  const keys: string[] = [];
  for (let token = ""; ; ) {
    const page = new TextDecoder().decode(await get(`${base}?list-type=2&prefix=hourly/access/by-year/${year}/parquet/${token && `&continuation-token=${encodeURIComponent(token)}`}`));
    for (const m of page.matchAll(/<Key>([^<]+\.parquet)</g)) keys.push(m[1]);
    const next = /<NextContinuationToken>([^<]+)/.exec(page);
    if (!next) break;
    token = next[1];
  }
  if (keys.length < 5000) throw new Error(`${keys.length} stations for ${year}, thousands more expected: NOAA's folders changed`);
  let i = 0;
  await Promise.all(Array.from({ length: 24 }, async () => {
    while (i < keys.length) {
      const n = i++;
      await Bun.write(`${dir}/readings/${n % 8}/${keys[n].split("/").pop()}`, await get(base + keys[n]));
    }
  }));
  await Bun.write(`${dir}/stations.csv`, await get("https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh-station-list.csv"));
  return { params: { dir, year }, clean: [dir] };
}

const SQL = "-- NOAA's hourly weather stations (GHCNh), some 12,600 in 200 countries that report\n-- this year, 510 of them in Brazil, added up by day:\n--   weather_stations      where each station is\n--   weather_station_days  each station's day: temperature, humidity, wind, pressure\n-- A day is the station's own, by the sun: UTC moved by its longitude, 15 degrees an\n-- hour. Readings NOAA flags as suspect or wrong are left out, and so are\n-- temperatures outside -95 to 60 °C or over 30 °C from the average of the\n-- station's day, faults NOAA lets through; `readings` says how many made the day, and few\n-- make a poor maximum or minimum. Rain is not here: stations report it over\n-- periods that overlap, and most outside the US not at all (climate_days has it).\n-- A year's first or last day lacks the hours NOAA files under the year beside it.\n-- One year a run, one serving file a year; the files are downloaded first\n-- (windmill/fetch/weather_stations.ts). US government work, public domain.\n\n-- The folder of the downloaded files, and their year.\nPARAM dir STRING;\nPARAM year INT;\n\nLOAD INTO 's3://vent-data/serve/weather_stations.parquet' REPLACE AS\nSELECT s.\"GHCN_ID\" AS station_id, trim(s.\"NAME\") AS name, s.\"ISO_CODE\" AS country, NULLIF(trim(s.\"STATE\"), '') AS state,\n       CAST(s.\"LATITUDE\" AS DOUBLE) AS latitude, CAST(s.\"LONGITUDE\" AS DOUBLE) AS longitude, TRY_CAST(s.\"ELEVATION\" AS DOUBLE) AS elevation_m,\n       NULLIF(trim(s.\"ICAO\"), '') AS airport, NULLIF(trim(s.\"WMO_ID\"), '') AS wmo_id, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/stations.csv' WITH (format = 'csv', all_varchar = true)) s\nORDER BY country, station_id;\n\n-- An eighth of the stations at a time: their average temperature of each day, then\n-- the readings again beside it.\nFOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS part FROM RANGE(8)) AS (part)\nSEQUENTIAL\nLOAD INTO '${dir}/average/${part}.parquet' REPLACE AS\nSELECT o.\"STATION\" AS station_id, CAST(CAST(o.\"DATE\" AS TIMESTAMP) + INTERVAL (CAST(round(o.\"LONGITUDE\" / 15) AS INT)) HOUR AS DATE) AS date,\n       avg(CASE WHEN (o.\"temperature_Quality_Code\" IS NULL OR o.\"temperature_Quality_Code\" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) AND CAST(o.temperature AS DOUBLE) BETWEEN -95 AND 60 THEN CAST(o.temperature AS DOUBLE) END) AS t\nFROM '${dir}/readings/${part}/' o\nGROUP BY o.\"STATION\", CAST(CAST(o.\"DATE\" AS TIMESTAMP) + INTERVAL (CAST(round(o.\"LONGITUDE\" / 15) AS INT)) HOUR AS DATE);\n\nLOAD INTO '${dir}/days/${part}.parquet' REPLACE AS\nWITH r AS (\n  SELECT o.\"STATION\" AS station_id, CAST(CAST(o.\"DATE\" AS TIMESTAMP) + INTERVAL (CAST(round(o.\"LONGITUDE\" / 15) AS INT)) HOUR AS DATE) AS date,\n         CASE WHEN (o.\"temperature_Quality_Code\" IS NULL OR o.\"temperature_Quality_Code\" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) AND CAST(o.temperature AS DOUBLE) BETWEEN -95 AND 60 THEN CAST(o.temperature AS DOUBLE) END AS t,\n         CASE WHEN (o.\"relative_humidity_Quality_Code\" IS NULL OR o.\"relative_humidity_Quality_Code\" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.relative_humidity AS DOUBLE) END AS h,\n         CASE WHEN (o.\"wind_speed_Quality_Code\" IS NULL OR o.\"wind_speed_Quality_Code\" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.wind_speed AS DOUBLE) END AS w,\n         CASE WHEN (o.\"sea_level_pressure_Quality_Code\" IS NULL OR o.\"sea_level_pressure_Quality_Code\" IN ('0', '1', '4', '5', '9', 'A', 'U', 'P', 'I', 'M', 'R', 'C')) THEN TRY_CAST(o.sea_level_pressure AS DOUBLE) END AS p\n  FROM '${dir}/readings/${part}/' o\n),\nk AS (\n  SELECT r.station_id, r.date, r.h, r.w, r.p, CASE WHEN abs(r.t - m.t) <= 30 THEN r.t END AS t\n  FROM r JOIN '${dir}/average/${part}.parquet' m ON m.station_id = r.station_id AND m.date = r.date\n)\nSELECT CAST($year AS INT) AS year, station_id, date,\n       min(t) AS min_c, max(t) AS max_c, round(avg(t), 2) AS mean_c, count(t) AS readings,\n       round(avg(h), 1) AS humidity_pct, round(avg(w), 2) AS wind_m_s, max(w) AS max_wind_m_s, round(avg(p), 1) AS pressure_hpa,\n       now() AS fetched_at\nFROM k\nGROUP BY station_id, date\nHAVING count(t) + count(h) + count(w) + count(p) > 0\nORDER BY station_id, date;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/weather_station_days/${year}.parquet' REPLACE AS\nSELECT * FROM '${dir}/days/' WHERE year(date) = $year ORDER BY station_id, date;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("weather_stations", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
