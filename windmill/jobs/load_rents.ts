// f/data/load_rents: IBGE PNAD Contínua: what homes rent for, by state, area, type and bedrooms, the newest year (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/rents.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The newest PNAD Contínua first-visit file, or RENTS_YEAR's: finds it in IBGE's
 * folder (the name carries the day it was made), downloads it, and reads from
 * the year's own layout where each question stands, as it moves between years. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const base = "https://ftp.ibge.gov.br/Trabalho_e_Rendimento/Pesquisa_Nacional_por_Amostra_de_Domicilios_continua/Anual/Microdados/Visita/Visita_1";
  const names = async (dir: string, re: RegExp) =>
    [...(await (await fetch(`${base}/${dir}/`)).text()).matchAll(/href="([^"?\/]+)"/g)].map((m) => m[1]).filter((n) => re.test(n)).sort();
  const year = process.env.RENTS_YEAR ?? "20\\d\\d";
  const zip = (await names("Dados", new RegExp(`^PNADC_${year}_visita1.*\\.zip$`))).at(-1);
  if (!zip) throw new Error(`no first-visit file for ${year} in ${base}/Dados`);
  const y = zip.slice(6, 10);
  const layout = (await names("Documentacao", new RegExp(`^input_PNADC_${y}_visita1.*\\.txt$`))).at(-1);
  if (!layout) throw new Error(`no layout for ${y} in ${base}/Documentacao`);
  const text = await (await fetch(`${base}/Documentacao/${layout}`)).text();
  const params: Record<string, string | number> = { year: Number(y) };
  for (const [param, field, width] of [["at_type", "S01001", 1], ["at_rooms", "S01005", 2], ["at_bedrooms", "S01006", 2], ["at_tenure", "S01017", 1], ["at_rent", "S01019", 8], ["at_income", "VD5008", 8]] as [string, string, number][]) {
    const m = text.match(new RegExp(`@0*(\\d+)\\s+${field}\\s+\\$?(\\d+)\\.`));
    if (!m || Number(m[2]) !== width) throw new Error(`${layout}: ${field} is missing or not ${width} wide`);
    params[param] = Number(m[1]);
  }
  const r = await fetch(`${base}/Dados/${zip}`);
  if (!r.ok) throw new Error(`HTTP ${r.status} from ${zip}`);
  params.file = `/tmp/vent_data_rents_${process.pid}.zip`;
  await Bun.write(params.file, r);
  return { params, clean: [params.file] };
}

const SQL = "-- What homes rent for in Brazil, from the households IBGE visits for the PNAD\n-- Contínua (first visit; 2016 to 2019 and 2022 on, as 2020 and 2021 did not ask\n-- about housing):\n--   rent_households  each rented home in the sample: rent paid, type, bedrooms,\n--                    income, where it is, and how many homes it stands for\n--   rents            typical rents by year, state, area, type and bedrooms, with\n--                    each home counted for the homes it stands for\n-- An area is the state's capital, the rest of its metropolitan region, the rest\n-- of the state, or one of IBGE's groups of municipalities, known by its code\n-- alone (`3551`): the survey is too small to tell cities apart. Rents are the\n-- ones being paid, old contracts included, in reais of the year, without\n-- condominium fees or IPTU. The file is downloaded first (windmill/fetch/rents.ts), with\n-- the place of each question in the year's layout. Data from IBGE.\n\nPARAM file STRING;\nPARAM year INT;\nPARAM at_type INT;\nPARAM at_rooms INT;\nPARAM at_bedrooms INT;\nPARAM at_tenure INT;\nPARAM at_rent INT;\nPARAM at_income INT;\n\nFOR EACH ROW OF (SELECT 'PNADC_' || CAST($year AS VARCHAR) || '_visita1.txt') AS (member)\n  LOAD INTO 's3://vent-data/lake/rent_households/' WITH (format = 'delta') UPSERT ON (year, household) AS\n  WITH l AS (\n    SELECT CAST(rec AS VARCHAR) AS s FROM lines('${file} :: ${member}')\n  )\n  SELECT $year AS year,\n         substr(s, 12, 9) || substr(s, 28, 4) AS household,\n         m.uf,\n         CASE substr(s, 33, 1) WHEN '1' THEN 'capital' WHEN '4' THEN 'rest of the state' ELSE 'rest of the metropolitan region' END AS area,\n         substr(s, 21, 4) AS stratum,\n         substr(s, 32, 1) = '1' AS urban,\n         CASE substr(s, $at_type, 1) WHEN '1' THEN 'house' WHEN '2' THEN 'flat' ELSE 'rooming house' END AS home_type,\n         try_cast(substr(s, $at_rooms, 2) AS INT) AS rooms,\n         try_cast(substr(s, $at_bedrooms, 2) AS INT) AS bedrooms,\n         try_cast(substr(s, 88, 2) AS INT) AS residents,\n         try_cast(trim(substr(s, $at_rent, 8)) AS INT) AS rent_brl,\n         try_cast(trim(substr(s, $at_income, 8)) AS INT) AS income_per_person_brl,\n         CAST(substr(s, 58, 15) AS DOUBLE) AS homes,\n         now() AS fetched_at\n  FROM l\n  JOIN (SELECT DISTINCT uf, substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code FROM 's3://vent-data/lake/municipalities/') AS m ON m.code = substr(s, 6, 2)\n  WHERE substr(s, 92, 2) = '01' AND substr(s, $at_tenure, 1) = '3'\n    AND try_cast(trim(substr(s, $at_rent, 8)) AS INT) > 0;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/rent_households.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/rent_households/' ORDER BY uf, year, household;\n\n-- Each home is counted in its own area, type and size and in the totals over\n-- them (`all`). The middle rent is the one half of the homes, not of the\n-- answers, pay less than.\nLOAD INTO 's3://vent-data/serve/rents.parquet' REPLACE AS\nWITH h AS (\n  SELECT year, uf, area, stratum, home_type,\n         CASE WHEN bedrooms >= 3 THEN '3 or more' ELSE CAST(bedrooms AS VARCHAR) END AS bedrooms,\n         rent_brl, homes, fetched_at\n  FROM 's3://vent-data/lake/rent_households/'\n), a AS (\n  SELECT year, uf, 'all' AS area, home_type, bedrooms, rent_brl, homes, fetched_at FROM h\n  UNION ALL SELECT year, uf, area, home_type, bedrooms, rent_brl, homes, fetched_at FROM h\n  UNION ALL SELECT year, uf, stratum, home_type, bedrooms, rent_brl, homes, fetched_at FROM h\n), t AS (\n  SELECT * FROM a\n  UNION ALL SELECT year, uf, area, 'all', bedrooms, rent_brl, homes, fetched_at FROM a\n), b AS (\n  SELECT * FROM t\n  UNION ALL SELECT year, uf, area, home_type, 'all', rent_brl, homes, fetched_at FROM t\n), r AS (\n  SELECT *,\n         sum(homes) OVER (PARTITION BY year, uf, area, home_type, bedrooms ORDER BY rent_brl) AS upto,\n         sum(homes) OVER (PARTITION BY year, uf, area, home_type, bedrooms) AS total\n  FROM b\n)\nSELECT year, uf, area, home_type, bedrooms,\n       count(*) AS answers,\n       CAST(round(sum(homes)) AS BIGINT) AS homes,\n       min(CASE WHEN upto >= 0.25 * total THEN rent_brl END) AS low_quarter_brl,\n       min(CASE WHEN upto >= 0.50 * total THEN rent_brl END) AS median_brl,\n       min(CASE WHEN upto >= 0.75 * total THEN rent_brl END) AS high_quarter_brl,\n       CAST(round(sum(rent_brl * homes) / sum(homes)) AS INT) AS mean_brl,\n       max(fetched_at) AS fetched_at\nFROM r\nGROUP BY year, uf, area, home_type, bedrooms\nORDER BY uf, area, home_type, bedrooms, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("rents", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
