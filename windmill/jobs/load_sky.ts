// f/data/load_sky: Eclipses, gravitational waves and deep-sky objects (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/sky.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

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

const SQL = "-- Things of the sky:\n--   eclipses             eclipses of the Sun and Moon from 1901 to 2100: when, what kind,\n--                        and where on Earth they are greatest. \"Eclipse Predictions by\n--                        Fred Espenak (NASA's GSFC)\"\n--   gravitational_waves  mergers of black holes and neutron stars heard by LIGO, Virgo\n--                        and KAGRA, each by its latest catalogue. GWOSC, CC BY 4.0\n--   deep_sky             galaxies, nebulae and clusters of the NGC and IC catalogues,\n--                        Messier's too. OpenNGC by Mattia Verga, CC BY-SA 4.0: whoever\n--                        builds on this table must share alike\n-- An eclipse's `greatest_at` is UTC to about a minute, less the forecast difference\n-- between the Earth's turning and clocks, unsure by minutes near 2100. A Moon eclipse\n-- is seen wherever the Moon is up, best at `lat` and `lon`; a Sun one only near there.\n-- A deep-sky `magnitude` is in blue light where `blue_magnitude` says so, a little fainter\n-- than what the eye sees. Black holes' masses are in Suns; `low` and `high` give the 90% range. The files are\n-- downloaded first (windmill/fetch/sky.ts).\n\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/eclipses.parquet' REPLACE AS\nSELECT what, CAST(greatest_at_tt AS TIMESTAMP) - INTERVAL (CAST(delta_t_s AS INT)) SECOND AS greatest_at, type, CAST(magnitude AS DOUBLE) AS magnitude, CAST(lat AS DOUBLE) AS lat, CAST(lon AS DOUBLE) AS lon,\n       CAST(nullif(sun_altitude, '') AS INT) AS sun_altitude_deg, CAST(nullif(path_km, '') AS INT) AS path_km, CAST(nullif(duration_s, '') AS INT) AS duration_s, CAST(saros AS INT) AS saros, number AS catalog_number, now() AS fetched_at\nFROM '${dir}/eclipses.csv' WITH (all_varchar = true) ORDER BY greatest_at;\n\nLOAD INTO 's3://vent-data/serve/gravitational_waves.parquet' REPLACE AS\nWITH e AS (\n  SELECT json_get(rec, 'commonName') AS event, json_get(rec, 'catalog') AS catalog, CAST(json_get(rec, 'version') AS INT) AS version, CAST(json_get(rec, 'GPS') AS DOUBLE) AS gps, rec\n  FROM lines('${dir}/waves.ndjson')\n)\nSELECT event, to_timestamp(gps + 315964800 - CASE WHEN gps >= 1167264018 THEN 18 WHEN gps >= 1119744017 THEN 17 ELSE 16 END) AS heard_at,\n       CASE WHEN CAST(json_get(rec, 'mass_1_source') AS DOUBLE) < 3 THEN 'two neutron stars' WHEN CAST(json_get(rec, 'mass_2_source') AS DOUBLE) < 3 THEN 'a black hole and a lighter object, perhaps a neutron star' WHEN json_get(rec, 'mass_2_source') IS NOT NULL THEN 'two black holes' END AS kind,\n       CAST(json_get(rec, 'mass_1_source') AS DOUBLE) AS mass_1_suns, CAST(json_get(rec, 'mass_2_source') AS DOUBLE) AS mass_2_suns, CAST(json_get(rec, 'final_mass_source') AS DOUBLE) AS final_mass_suns,\n       CAST(round(CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) * 0.00326156, 2) AS DOUBLE) AS distance_billion_ly,\n       CAST(round((CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) + CAST(json_get(rec, 'luminosity_distance_lower') AS DOUBLE)) * 0.00326156, 2) AS DOUBLE) AS distance_low, CAST(round((CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) + CAST(json_get(rec, 'luminosity_distance_upper') AS DOUBLE)) * 0.00326156, 2) AS DOUBLE) AS distance_high,\n       CAST(json_get(rec, 'redshift') AS DOUBLE) AS redshift, CAST(json_get(rec, 'network_matched_filter_snr') AS DOUBLE) AS signal_to_noise, CAST(json_get(rec, 'p_astro') AS DOUBLE) AS probability_real, CAST(json_get(rec, 'far') AS DOUBLE) AS false_alarms_a_year, catalog, now() AS fetched_at\nFROM e\nWHERE NOT (lower(catalog) LIKE '%marginal%' OR lower(catalog) LIKE '%auxiliary%' OR lower(catalog) LIKE '%preliminary%' OR lower(catalog) LIKE 'initial%')\nQUALIFY row_number() OVER (PARTITION BY event ORDER BY catalog LIKE 'GWTC%' DESC, CAST(regexp_extract(catalog, 'GWTC-(\\d+(\\.\\d+)?)', 1) AS DOUBLE) DESC NULLS LAST, version DESC) = 1\nORDER BY heard_at;\n\nLOAD INTO 's3://vent-data/serve/deep_sky.parquet' REPLACE AS\nWITH n AS (\n  SELECT * FROM '${dir}/NGC.csv' WITH (delimiter = ';', all_varchar = true)\n  UNION ALL SELECT * FROM '${dir}/addendum.csv' WITH (delimiter = ';', all_varchar = true)\n)\nSELECT \"Name\" AS name, CASE WHEN \"M\" <> '' THEN 'M' || CAST(CAST(\"M\" AS INT) AS VARCHAR) END AS messier, nullif(\"Common names\", '') AS common_name,\n       CASE \"Type\" WHEN 'G' THEN 'galaxy' WHEN 'GPair' THEN 'pair of galaxies' WHEN 'GTrpl' THEN 'three galaxies' WHEN 'GGroup' THEN 'group of galaxies' WHEN 'OCl' THEN 'open cluster' WHEN 'GCl' THEN 'globular cluster' WHEN 'Cl+N' THEN 'cluster with nebula' WHEN '*Ass' THEN 'association of stars'\n            WHEN 'PN' THEN 'planetary nebula' WHEN 'Neb' THEN 'nebula' WHEN 'HII' THEN 'star-forming nebula' WHEN 'EmN' THEN 'emission nebula' WHEN 'RfN' THEN 'reflection nebula' WHEN 'DrkN' THEN 'dark nebula' WHEN 'SNR' THEN 'supernova remnant' WHEN 'Nova' THEN 'nova' WHEN '*' THEN 'star' WHEN '**' THEN 'double star' ELSE 'other' END AS kind,\n       nullif(\"Const\", '') AS constellation,\n       CAST(round((CAST(split_part(\"RA\", ':', 1) AS DOUBLE) + CAST(split_part(\"RA\", ':', 2) AS DOUBLE) / 60 + CAST(split_part(\"RA\", ':', 3) AS DOUBLE) / 3600) * 15, 5) AS DOUBLE) AS ra_deg,\n       CAST(round(CASE WHEN \"Dec\" LIKE '-%' THEN -1 ELSE 1 END * (abs(CAST(split_part(\"Dec\", ':', 1) AS DOUBLE)) + CAST(split_part(\"Dec\", ':', 2) AS DOUBLE) / 60 + CAST(split_part(\"Dec\", ':', 3) AS DOUBLE) / 3600), 5) AS DOUBLE) AS dec_deg,\n       coalesce(try_cast(nullif(\"V-Mag\", '') AS DOUBLE), try_cast(nullif(\"B-Mag\", '') AS DOUBLE)) AS magnitude, nullif(\"V-Mag\", '') IS NULL AND nullif(\"B-Mag\", '') IS NOT NULL AS blue_magnitude, try_cast(nullif(\"MajAx\", '') AS DOUBLE) AS size_arcmin, try_cast(nullif(\"MinAx\", '') AS DOUBLE) AS width_arcmin, nullif(\"Hubble\", '') AS hubble_type, try_cast(nullif(\"Redshift\", '') AS DOUBLE) AS redshift, nullif(\"Identifiers\", '') AS other_names, now() AS fetched_at\nFROM n WHERE \"Type\" NOT IN ('Dup', 'NonEx') AND \"RA\" <> ''\nORDER BY constellation, magnitude NULLS LAST, name;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("sky", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
