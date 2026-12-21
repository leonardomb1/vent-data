// f/data/load_sp_itbi: São Paulo city's property transfers (ITBI), the running year (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/sp_itbi.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The running year's ITBI workbook: finds its link on the city's page, the one
 * whose name carries the latest day it was made (%28DDMMYYYY%29), downloads it
 * and says which months it holds: January to the month before that day. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const page = "https://prefeitura.sp.gov.br/web/fazenda/w/acesso_a_informacao/31501";
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const html = await (await fetch(page, ua)).text();
  let best: { url: string; made: Date } | null = null;
  for (const m of html.matchAll(/href="([^"]*itbi[^"]*\.xlsx)"/gi)) {
    const d = m[1].match(/(?:%28|\()(\d{2})(\d{2})(\d{4})(?:%29|\))/);
    if (!d) continue;
    const made = new Date(Date.UTC(Number(d[3]), Number(d[2]) - 1, Number(d[1])));
    if (!best || made > best.made) best = { url: m[1].replaceAll(" ", "%20"), made };
  }
  if (!best) throw new Error(`no dated ITBI workbook on ${page}: the page changed`);
  const r = await fetch(best.url, ua);
  if (!r.ok) throw new Error(`ITBI workbook: HTTP ${r.status} from ${best.url}`);
  const file = `/tmp/vent_data_sp_itbi_${process.pid}.xlsx`;
  await Bun.write(file, await r.arrayBuffer());
  const last = new Date(Date.UTC(best.made.getUTCFullYear(), best.made.getUTCMonth() - 1, 1));
  return { params: { file, year: last.getUTCFullYear(), months: last.getUTCMonth() + 1 }, clean: [file] };
}

const SQL = "-- Every property transfer São Paulo city's transfer tax (ITBI) was paid on, from\n-- 2006: the property (its tax register number `sql_id`, address, land and built\n-- area, use, standard, year built), the declared price, the city's reference\n-- value, the share transferred and how it was financed. Buyers and sellers are\n-- not published. `paid_month` is the month the tax was paid; the sale may be\n-- older. One workbook a year, one sheet a month, linked from the city's page;\n-- the running year's file carries the day it was made and holds the months\n-- before it. A sheet has no key, so a row is known by its month and its place in\n-- the month sorted by property, day and value (`line`), and a month read again\n-- replaces its lines. Columns are read by position, as some years' titles are\n-- wrong. Published by law (Lei 18.161/2024) by the Prefeitura de São Paulo.\n\n-- The workbook, downloaded: read over the web, its site sends every one of the\n-- many small reads through a redirect. The Windmill job finds the running\n-- year's link on the city's page and downloads it (windmill/fetch/sp_itbi.ts).\nPARAM file STRING;\n-- The year it holds, and the months of it there are.\nPARAM year INT;\nPARAM months INT DEFAULT 12;\n\nFOR EACH ROW OF (\n  SELECT abbr || '-' || CAST($year AS VARCHAR) AS sheet, CAST($year AS VARCHAR) || '-' || lpad(CAST(num AS VARCHAR), 2, '0') || '-01' AS mon\n  FROM (VALUES (1, 'JAN'), (2, 'FEV'), (3, 'MAR'), (4, 'ABR'), (5, 'MAI'), (6, 'JUN'), (7, 'JUL'), (8, 'AGO'), (9, 'SET'), (10, 'OUT'), (11, 'NOV'), (12, 'DEZ')) AS n(num, abbr)\n  WHERE num <= $months ORDER BY num\n) AS (sheet, mon)\n  SEQUENTIAL ON ERROR CONTINUE\n  LOAD INTO 's3://vent-data/lake/sp_itbi/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (paid_month, line) AS\n  WITH x AS (\n    SELECT *, row_number() OVER (ORDER BY A, J, I, R, D, P, L) AS rn FROM '${file}' WITH (format = 'xlsx', sheet = '${sheet}', header = false, range = 'A2:AB')\n  )\n  SELECT CAST($mon AS DATE) AS paid_month,\n         CAST(rn AS INT) AS line,\n         lpad(CAST(A AS VARCHAR), 11, '0') AS sql_id,\n         try_cast(CAST(J AS VARCHAR) AS DATE) AS sold_on,\n         regexp_replace(CAST(H AS VARCHAR), '^[0-9]+\\. *', '') AS nature,\n         try_cast(CAST(I AS VARCHAR) AS DECIMAL(18, 2)) AS declared_brl,\n         try_cast(CAST(K AS VARCHAR) AS DECIMAL(18, 2)) AS reference_brl,\n         try_cast(CAST(L AS VARCHAR) AS DOUBLE) AS share_pct,\n         try_cast(CAST(N AS VARCHAR) AS DECIMAL(18, 2)) AS taxed_brl,\n         regexp_replace(CAST(O AS VARCHAR), '^[0-9]+\\. *', '') AS financing,\n         try_cast(CAST(P AS VARCHAR) AS DECIMAL(18, 2)) AS financed_brl,\n         CAST(B AS VARCHAR) AS street,\n         CAST(C AS VARCHAR) AS number,\n         CAST(D AS VARCHAR) AS complement,\n         CAST(E AS VARCHAR) AS district,\n         lpad(CAST(G AS VARCHAR), 8, '0') AS cep,\n         try_cast(CAST(T AS VARCHAR) AS DOUBLE) AS land_m2,\n         try_cast(CAST(W AS VARCHAR) AS DOUBLE) AS built_m2,\n         try_cast(CAST(V AS VARCHAR) AS DOUBLE) AS ideal_fraction,\n         try_cast(CAST(X AS VARCHAR) AS INT) AS use_code,\n         CAST(Y AS VARCHAR) AS use,\n         try_cast(CAST(Z AS VARCHAR) AS INT) AS standard_code,\n         trim(CAST(AA AS VARCHAR)) AS standard,\n         try_cast(CAST(AB AS VARCHAR) AS INT) AS year_built,\n         CAST(Q AS VARCHAR) AS registry,\n         CAST(R AS VARCHAR) AS registration,\n         now() AS fetched_at\n  FROM x WHERE try_cast(CAST(A AS VARCHAR) AS BIGINT) IS NOT NULL;\nEND FOR;\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once, by CEP\n-- and sale day, so a neighbourhood reads few row groups.\nLOAD INTO 's3://vent-data/serve/sp_itbi.parquet' REPLACE AS\nSELECT *, try_cast(cep AS INT) AS cep_id FROM 's3://vent-data/lake/sp_itbi/' ORDER BY cep_id, sold_on;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("sp_itbi", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
