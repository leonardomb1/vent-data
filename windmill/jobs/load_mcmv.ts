// f/data/load_mcmv: Minha Casa Minha Vida: homes financed by municipality and year, and subsidised developments (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/mcmv.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The ministry's two Minha Casa Minha Vida files: finds the newest link of each
 * on its page, whose names carry the day they were made, and downloads them,
 * names kept, as each zip's CSV is named after it. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/cidades/pt-br/acesso-a-informacao/acoes-e-programas/habitacao/programa-minha-casa-minha-vida/bases-de-dados-do-programa-minha-casa-minha-vida";
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const html = await (await fetch(page, ua)).text();
  const dir = `/tmp/vent_data_mcmv_${process.pid}`;
  const params: Record<string, string> = {};
  for (const [param, stem] of [["financing", "view_dados_abertos_fgts_sintetico_"], ["projects", "view_dados_abertos_ogu_"]]) {
    const links = [...html.matchAll(new RegExp(`href="([^"]*/(${stem}\\d{8}))\\.zip"`, "g"))].sort((a, b) => (a[2] < b[2] ? 1 : -1));
    if (!links.length) throw new Error(`no ${stem}*.zip on ${page}: the page changed`);
    const r = await fetch(`${links[0][1]}.zip`, ua);
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${links[0][1]}.zip`);
    params[param] = `${dir}/${links[0][2]}`;
    await Bun.write(`${params[param]}.zip`, await r.arrayBuffer());
  }
  return { params, clean: [dir] };
}

const SQL = "-- Minha Casa Minha Vida, from the Ministério das Cidades' open data, replaced\n-- whole each run (the ministry republishes every file):\n--   mcmv_financing  homes financed with FGTS money in each municipality and\n--                   year, the amount lent and the subsidy\n--   mcmv_projects   every subsidised development (OGU money): where it is, who\n--                   built it, homes contracted and delivered, its value\n-- The files are downloaded first (windmill/fetch/mcmv.ts): their names carry the\n-- day they were made, so the links are found on the ministry's page. Codes come\n-- without the check digit and are given IBGE's 7 digits from `municipalities`.\n-- Numbers are written the Brazilian way (1.200 is twelve hundred), so the files\n-- are read with no header: the title row then keeps every column text, and none\n-- is taken for a decimal.\n\n-- Each downloaded file's path without `.zip`; the CSV inside has its name.\nPARAM financing STRING;\nPARAM projects STRING;\nLET financing_csv = split_part($financing, '/', -1) || '.csv';\nLET projects_csv = split_part($projects, '/', -1) || '.csv';\n\nLOAD INTO 's3://vent-data/lake/mcmv_financing/' WITH (format = 'delta') REPLACE AS\nSELECT m.municipality_id, s.column4 AS uf,\n       CAST(s.column5 AS INT) AS year,\n       CAST(replace(s.column6, '.', '') AS INT) AS homes,\n       CAST(CAST(replace(replace(s.column7, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS financed_brl,\n       CAST(CAST(replace(replace(s.column8, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS subsidy_brl,\n       CAST(s.column1 AS DATE) AS as_of,\n       now() AS fetched_at\nFROM (SELECT * FROM IDENTIFIER($financing || '.zip :: ' || $financing_csv) WITH (format = 'csv', delimiter = ';', header = false)) AS s\nLEFT JOIN 's3://vent-data/lake/municipalities/' m ON m.municipality_id6 = CAST(s.column2 AS INT)\nWHERE s.column2 IS DISTINCT FROM 'cod_ibge';\n\nLOAD INTO 's3://vent-data/lake/mcmv_projects/' WITH (format = 'delta') REPLACE AS\nSELECT m.municipality_id, s.column4 AS uf,\n       s.column7 AS operation,\n       s.column8 AS project,\n       s.column10 AS programme,\n       s.column11 AS status,\n       s.column9 AS bank,\n       CAST(try_strptime(s.column6, '%d/%m/%Y') AS DATE) AS signed_on,\n       CAST(try_strptime(s.column22, '%d/%m/%Y') AS DATE) AS finished_on,\n       CAST(replace(s.column12, '.', '') AS INT) AS homes,\n       CAST(replace(s.column13, '.', '') AS INT) AS homes_delivered,\n       CAST(CAST(replace(replace(s.column16, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS contracted_brl,\n       CAST(CAST(replace(replace(s.column17, '.', ''), ',', '.') AS DOUBLE) AS DECIMAL(18, 2)) AS paid_brl,\n       s.column19 AS builder,\n       s.column20 AS address,\n       nullif(s.column21, '0') AS cep,\n       now() AS fetched_at\nFROM (SELECT * FROM IDENTIFIER($projects || '.zip :: ' || $projects_csv) WITH (format = 'csv', delimiter = ';', header = false, encoding = 'latin1')) AS s\nLEFT JOIN 's3://vent-data/lake/municipalities/' m ON m.municipality_id6 = CAST(replace(s.column2, '.', '') AS INT)\nWHERE s.column2 IS DISTINCT FROM 'cod_ibge';\n\n-- The serving snapshots vent reads: one Parquet file a table, replaced at once.\nLOAD INTO 's3://vent-data/serve/mcmv_financing.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/mcmv_financing/' ORDER BY municipality_id, year;\nLOAD INTO 's3://vent-data/serve/mcmv_projects.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/mcmv_projects/' ORDER BY municipality_id, signed_on;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("mcmv", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
