// f/data/load_road_accidents: Accidents on federal highways (PRF), this year and last (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/road_accidents.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The PRF's accident files, one zip a year on Google Drive under links of its
 * open-data page, newest years first: the running year and the one before, or
 * from PRF_FROM on. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const page = "https://www.gov.br/prf/pt-br/acesso-a-informacao/dados-abertos/dados-abertos-da-prf";
  const html = await (await fetch(page, ua)).text();
  const first = Number(process.env.PRF_FROM ?? new Date().getUTCFullYear() - 1);
  const dir = `/tmp/vent_data_prf_${process.pid}`;
  const years: number[] = [];
  for (const row of html.match(/<tr[\s\S]*?<\/tr>/g) ?? []) {
    const year = Number(row.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").match(/Acidentes (\d{4}) \(Agrupados por ocorr/)?.[1]);
    const id = row.match(/\/d\/([^/"]+)\//)?.[1];
    if (!year || !id || year < first) continue;
    const r = await fetch(`https://drive.google.com/uc?export=download&id=${id}`, ua);
    const body = Buffer.from(await r.arrayBuffer());
    if (!r.ok || body.subarray(0, 2).toString() !== "PK") throw new Error(`PRF ${year}: HTTP ${r.status}, not a zip`);
    await Bun.write(`${dir}/${year}.zip`, body);
    years.push(year);
  }
  if (years.length === 0) throw new Error(`no accident file from ${first} on ${page}: the page changed`);
  return { params: { dir, first: Math.min(...years), last: Math.max(...years) }, clean: [dir] };
}

const SQL = "-- Accidents on Brazil's federal highways the highway police (PRF) attended, one\n-- row an accident, from 2017: where (highway, km, city, coordinates), when, the\n-- cause and kind, weather and road, and how many were killed, hurt or unhurt.\n-- `municipality_id` is IBGE's code, found by the city's name and state,\n-- accents, spaces and hyphens aside; null where the PRF's spelling fits none. A year is republished as it grows and is\n-- replaced by its rows (`accident_id`). Data from the PRF's open data.\n\n-- The folder of <year>.zip files, and the years in it.\nPARAM dir STRING;\nPARAM first INT;\nPARAM last INT;\n\nFOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS year FROM RANGE($first, $last + 1)) AS (year)\n  SEQUENTIAL ON ERROR CONTINUE\n  LOAD INTO 's3://vent-data/lake/road_accidents/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (accident_id) AS\n  WITH m AS (\n    SELECT municipality_id, uf, municipality, translate(upper(strip_accents(municipality)), ' ''-', '') AS name FROM 's3://vent-data/serve/municipalities.parquet'\n  ), other_names AS (\n    SELECT uf, prf, ibge FROM (VALUES\n      ('MT', 'SANTOANTONIODOLEVERGER', 'SANTOANTONIODELEVERGER'), ('RS', 'SANTANADOLIVRAMENTO', 'SANTANADOLIVRAMENTO'),\n      ('BA', 'MUQUEMDESAOFRANCISCO', 'MUQUEMDOSAOFRANCISCO'), ('RN', 'ACU', 'ASSU'), ('TO', 'FORTALEZADOTABOCAO', 'TABOCAO'),\n      ('PE', 'BELEMDESAOFRANCISCO', 'BELEMDOSAOFRANCISCO'), ('BA', 'SANTATERESINHA', 'SANTATEREZINHA'), ('MT', 'POXOREO', 'POXOREU')\n    ) AS v(uf, prf, ibge)\n  ), a AS (\n    SELECT * FROM IDENTIFIER($dir || '/' || $year || '.zip :: datatran' || $year || '.csv') WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)\n  )\n  SELECT CAST(CAST(a.id AS DOUBLE) AS BIGINT) AS accident_id,\n         CAST(a.data_inversa || ' ' || a.horario AS TIMESTAMP) AS happened_at,\n         CAST(a.data_inversa AS DATE) AS date,\n         a.uf,\n         m.municipality_id,\n         COALESCE(m.municipality, a.municipio) AS municipality,\n         try_cast(a.br AS INT) AS highway,\n         try_cast(replace(a.km, ',', '.') AS DOUBLE) AS km,\n         try_cast(replace(a.latitude, ',', '.') AS DOUBLE) AS lat,\n         try_cast(replace(a.longitude, ',', '.') AS DOUBLE) AS lon,\n         a.causa_acidente AS cause,\n         a.tipo_acidente AS kind,\n         NULLIF(a.classificacao_acidente, 'NA') AS severity,\n         a.fase_dia AS daylight,\n         a.condicao_metereologica AS weather,\n         a.tipo_pista AS lanes,\n         a.tracado_via AS road_shape,\n         a.uso_solo = 'Sim' AS urban,\n         CAST(a.pessoas AS INT) AS people,\n         CAST(a.mortos AS INT) AS killed,\n         CAST(a.feridos_graves AS INT) AS badly_hurt,\n         CAST(a.feridos_leves AS INT) AS lightly_hurt,\n         CAST(a.ilesos AS INT) AS unhurt,\n         CAST(a.veiculos AS INT) AS vehicles,\n         now() AS fetched_at\n  FROM a\n  LEFT JOIN other_names o ON o.uf = a.uf AND o.prf = translate(upper(strip_accents(a.municipio)), ' ''-', '')\n  LEFT JOIN m ON m.uf = a.uf AND m.name = COALESCE(o.ibge, translate(upper(strip_accents(a.municipio)), ' ''-', ''))\n  WHERE a.id IS NOT NULL AND a.id <> 'NA'\n  QUALIFY row_number() OVER (PARTITION BY a.id ORDER BY a.horario) = 1;\nEND FOR;\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once.\nLOAD INTO 's3://vent-data/serve/road_accidents.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/road_accidents/' ORDER BY uf, date, accident_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("road_accidents", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
