// f/data/load_space_objects: GCAT: rocket launches, satellites and debris (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/space_objects.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Jonathan McDowell's General Catalog of Artificial Space Objects (GCAT): launches,
 * objects, payloads, organizations and sites, as tab-separated files. Each of its
 * dates, vague ones too (`1957 Oct  4 1933`, `1944 Jan`, `1958 Q1`), gets a plain
 * one beside it, its first day, and the time of day. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_space_objects_${process.pid}`;
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const plain = (d: string) => {
    const m = d.match(/^(\d{4})(?: ([A-Z][a-z]{2})(?: +(\d{1,2})(?: (\d{2})(\d{2}))?)?)?/);
    if (!m) return ["", ""];
    const month = m[2] ? months.indexOf(m[2]) + 1 : 1;
    return [`${m[1]}-${String(month || 1).padStart(2, "0")}-${(m[3] ?? "1").padStart(2, "0")}`, m[4] ? `${m[4]}:${m[5]}` : ""];
  };
  const files: [string, string, number][] = [["launch/launch", "launches", 70000], ["cat/satcat", "objects", 60000], ["cat/satcat100k", "objects100k", 0], ["cat/psatcat", "payloads", 25000], ["cat/psatcat100k", "payloads100k", 0], ["tables/orgs", "orgs", 3000], ["tables/sites", "sites", 500]];
  for (const [path, to, least] of files) {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`https://planet4589.org/space/gcat/tsv/${path}.tsv`, { signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const lines = (await r.text()).split("\n"), head = lines[0].replace(/^#/, "");
        const names = head.split("\t"), dates = names.flatMap((n, i) => (["Launch_Date", "LDate", "DDate"].includes(n) ? [i] : []));
        const rows = lines.slice(1).filter((l) => l && !l.startsWith("#")).map((l) => {
          const x = l.split("\t").map((v) => (v.trim() === "-" ? "" : v.trim().replaceAll('"', "'")));
          return [...x, ...dates.flatMap((i) => plain(x[i]))].join("\t");
        });
        if (!head.includes("\t") || rows.length < least) throw new Error(`${rows.length} rows, ${least} expected`);
        await Bun.write(`${dir}/${to}.tsv`, [[...names, ...dates.flatMap((i) => [`${names[i]}_day`, `${names[i]}_time`])].join("\t"), ...rows].join("\n") + "\n");
        break;
      } catch (e) {
        if (tries === 4) throw new Error(`GCAT ${path}: ${(e as Error).message}`);
        await Bun.sleep(tries * 10_000);
      }
    }
    await Bun.sleep(2000);
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- Every rocket launch and everything put in space, from Jonathan McDowell's General\n-- Catalog of Artificial Space Objects (GCAT), CC BY 4.0:\n--   space_launches  launches since 1942, to orbit and not: when, rocket, site, who,\n--                   and whether it worked\n--   space_objects   satellites, rocket stages and debris in the US catalogue: owner,\n--                   country, orbit, mass, and whether it is still up\n-- `outcome` is of the rocket, not the satellite. Times are UTC; a vague date (`1958\n-- Q1`, a month) has its first day in `launched_on` and stays as written in\n-- `launched_text`. A country is the owner's at the time: SU is the Soviet Union, and\n-- bodies such as ESA have codes of their own (I-ESA). An object docked or attached to\n-- another is `attached`; its later life is not told here. Cite: data from GCAT (J.\n-- McDowell, planet4589.org/space/gcat). The files are downloaded first\n-- (windmill/fetch/space_objects.ts).\n\nPARAM dir STRING;\n\nCREATE VIEW orgs AS SELECT \"Code\" AS code, \"StateCode\" AS country, coalesce(\"EName\", \"Name\") AS name FROM '${dir}/orgs.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)\nQUALIFY row_number() OVER (PARTITION BY \"Code\" ORDER BY \"Name\") = 1;\n\nLOAD INTO 's3://vent-data/serve/space_launches.parquet' REPLACE AS\nSELECT l.\"Launch_Tag\" AS launch_id,\n       try_cast(l.\"Launch_Date_day\" AS DATE) AS launched_on, nullif(l.\"Launch_Date_time\", '') AS utc_time, l.\"Launch_Date\" AS launched_text,\n       CASE substr(l.\"LaunchCode\", 1, 1) WHEN 'O' THEN 'orbital' WHEN 'D' THEN 'deep space' WHEN 'S' THEN 'suborbital' WHEN 'M' THEN 'missile' WHEN 'T' THEN 'test' WHEN 'A' THEN 'atmospheric' WHEN 'H' THEN 'high altitude' WHEN 'R' THEN 'reentry test'\n            WHEN 'X' THEN 'from another world' WHEN 'L' THEN 'lofted missile test' WHEN 'N' THEN 'near orbital' WHEN 'Y' THEN 'suborbital with people' END AS kind,\n       CASE WHEN l.\"LaunchCode\" LIKE '_S' THEN 'success' WHEN l.\"LaunchCode\" LIKE '_F' THEN 'failure' WHEN l.\"LaunchCode\" LIKE '_S__' OR l.\"LaunchCode\" LIKE '_F__' THEN 'partial' WHEN l.\"LaunchCode\" LIKE '_E%' THEN 'exploded on the pad' WHEN l.\"LaunchCode\" LIKE '_A%' THEN 'aborted on the pad' ELSE 'unknown' END AS outcome,\n       l.\"LV_Type\" AS rocket, l.\"Variant\" AS variant, l.\"Flight_ID\" AS flight, coalesce(l.\"Mission\", l.\"Flight\") AS mission, l.\"Agency\" AS agency_code, a.name AS agency, a.country AS agency_country,\n       l.\"Launch_Site\" AS site_code, coalesce(s.\"EName\", s.\"Name\") AS site, s.\"StateCode\" AS site_country, try_cast(s.\"Latitude\" AS DOUBLE) AS site_lat, try_cast(s.\"Longitude\" AS DOUBLE) AS site_lon, l.\"Launch_Pad\" AS pad,\n       try_cast(l.\"Apogee\" AS DOUBLE) AS apogee_km, nullif(try_cast(l.\"OrbPay\" AS DOUBLE), 0) AS payload_tonnes, l.\"Category\" AS category, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/launches.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)) l\nLEFT JOIN orgs a ON a.code = split_part(l.\"Agency\", '/', 1)\nLEFT JOIN (SELECT * FROM '${dir}/sites.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true) QUALIFY row_number() OVER (PARTITION BY \"Site\" ORDER BY \"TStart\" DESC) = 1) s ON s.\"Site\" = l.\"Launch_Site\"\nWHERE substr(l.\"LaunchCode\", 1, 1) <> 'Z'\nORDER BY launched_on, launch_id;\n\nLOAD INTO 's3://vent-data/serve/space_objects.parquet' REPLACE AS\nWITH o AS (\n  SELECT * FROM '${dir}/objects.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)\n  UNION ALL SELECT * FROM '${dir}/objects100k.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)\n), p AS (\n  SELECT \"JCAT\" AS id, \"Class\" AS class, \"Category\" AS category, \"Result\" AS result, \"Program\" AS program FROM '${dir}/payloads.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)\n  UNION ALL SELECT \"JCAT\", \"Class\", \"Category\", \"Result\", \"Program\" FROM '${dir}/payloads100k.tsv' WITH (format = 'csv', delimiter = '\\t', all_varchar = true)\n)\nSELECT o.\"JCAT\" AS object_id, try_cast(o.\"Satcat\" AS INT) AS norad_id, o.\"Piece\" AS cospar_id, o.\"Name\" AS name,\n       CASE substr(o.\"Type\", 1, 1) WHEN 'P' THEN 'satellite' WHEN 'R' THEN 'rocket stage' WHEN 'C' THEN 'part' WHEN 'D' THEN 'debris' ELSE 'other' END AS kind,\n       CASE WHEN o.\"Status\" IN ('O', 'O?') THEN 'in orbit' WHEN o.\"Status\" = 'OX' THEN 'in orbit, lost track' WHEN o.\"Status\" IN ('AO', 'AO IN', 'DK', 'GRP', 'ATT', 'TFR') THEN 'attached' WHEN o.\"Status\" IN ('R', 'R?', 'AR', 'AR IN') THEN 'fell back' WHEN o.\"Status\" = 'D' THEN 'brought down'\n            WHEN o.\"Status\" IN ('L', 'L?', 'AL', 'AL IN') THEN 'landed' WHEN o.\"Status\" IN ('DSO', 'DSA', 'DSA IN') THEN 'left for deep space' WHEN o.\"Status\" = 'E' THEN 'blew up' WHEN o.\"Status\" = 'ERR' THEN 'never existed' ELSE 'other' END AS status, o.\"Status\" AS status_code,\n       o.\"Launch_Tag\" AS launch_id, try_cast(o.\"LDate_day\" AS DATE) AS launched_on,\n       try_cast(o.\"DDate_day\" AS DATE) AS ended_on,\n       o.\"State\" AS country, o.\"Owner\" AS owner_code, w.name AS owner, o.\"Manufacturer\" AS maker_code, o.\"Bus\" AS model, p.program,\n       CASE substr(p.class, 1, 1) WHEN 'A' THEN 'amateur or academic' WHEN 'B' THEN 'commercial' WHEN 'C' THEN 'civil government' WHEN 'D' THEN 'military' END AS sector,\n       p.category AS purpose_code, CASE p.result WHEN 'S' THEN 'worked' WHEN 'F' THEN 'failed' WHEN 'N' THEN 'no test' WHEN 'U' THEN 'unknown' END AS result,\n       nullif(try_cast(o.\"Mass\" AS DOUBLE), 0) AS mass_kg, try_cast(o.\"Perigee\" AS DOUBLE) AS perigee_km, try_cast(o.\"Apogee\" AS DOUBLE) AS apogee_km, try_cast(o.\"Inc\" AS DOUBLE) AS inclination_deg, o.\"OpOrbit\" AS orbit, now() AS fetched_at\nFROM o LEFT JOIN p ON p.id = o.\"JCAT\" LEFT JOIN orgs w ON w.code = split_part(o.\"Owner\", '/', 1)\nORDER BY object_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("space_objects", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
