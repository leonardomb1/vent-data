// f/data/load_sanctions: Companies and people barred from public contracts or fined for corruption, CEIS and CNEP (daily; replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/sanctions.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The newest CEIS and CNEP files the Portal da Transparência serves: one zip a
 * list a day, today's from the morning on, so the last week is tried back from
 * today until both answer. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const dir = `/tmp/vent_data_sanctions_${process.pid}`;
  const params: Record<string, string> = {};
  for (const list of ["ceis", "cnep"]) {
    for (let back = 0; back < 8 && !params[list]; back++) {
      const day = new Date(Date.now() - 3 * 3600e3 - back * 86400e3).toISOString().slice(0, 10).replaceAll("-", "");
      const r = await fetch(`https://portaldatransparencia.gov.br/download-de-dados/${list}/${day}`, { headers: { "User-Agent": "Mozilla/5.0" } });
      if (!r.ok) continue;
      const body = Buffer.from(await r.arrayBuffer());
      if (body.subarray(0, 2).toString() !== "PK") continue;
      await Bun.write(`${dir}/${list}.zip`, body);
      params[list] = `${dir}/${list}.zip :: ${day}_${list.toUpperCase()}.csv`;
      params.day ??= `${day.slice(0, 4)}-${day.slice(4, 6)}-${day.slice(6)}`;
    }
    if (!params[list]) throw new Error(`no ${list} file in the last week`);
  }
  return { params, clean: [dir] };
}

const SQL = "-- Companies and people barred from or fined in dealings with the Brazilian\n-- government, one row a sanction: CEIS (barred or suspended from bidding and contracting) and\n-- CNEP (punished under the anti-corruption law, with the fine). `sanctioned_id`\n-- is a company's CNPJ or a person's CPF, as published; `cnpj_root`, a CNPJ's\n-- first 8 characters, is the key of cnpj_companies.\n-- `ends_on` is null when none is given. Each run replaces the table by the day's lists, so a sanction lifted\n-- goes; Delta keeps the days before. Data from the CGU's Portal da\n-- Transparência.\n\n-- The day's files as `<zip> :: <member>`, and the day they are of.\nPARAM ceis STRING;\nPARAM cnep STRING;\nPARAM day DATE;\n\nLOAD INTO 's3://vent-data/lake/sanctions/' WITH (format = 'delta') REPLACE AS\nWITH both_lists AS (\n  SELECT \"CADASTRO\", \"CÓDIGO DA SANÇÃO\", \"TIPO DE PESSOA\", \"CPF OU CNPJ DO SANCIONADO\", \"NOME DO SANCIONADO\", \"RAZÃO SOCIAL - CADASTRO RECEITA\",\n         \"NOME FANTASIA - CADASTRO RECEITA\", \"NÚMERO DO PROCESSO\", \"CATEGORIA DA SANÇÃO\", CAST(NULL AS VARCHAR) AS fine, \"DATA INÍCIO SANÇÃO\", \"DATA FINAL SANÇÃO\", \"DATA PUBLICAÇÃO\", \"PUBLICAÇÃO\", \"DATA DO TRÂNSITO EM JULGADO\", \"OBSERVAÇÕES\",\n         \"ABRAGÊNCIA DA SANÇÃO\", \"ÓRGÃO SANCIONADOR\", \"UF ÓRGÃO SANCIONADOR\", \"ESFERA ÓRGÃO SANCIONADOR\", \"FUNDAMENTAÇÃO LEGAL\"\n  FROM IDENTIFIER($ceis) WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)\n  UNION ALL\n  SELECT \"CADASTRO\", \"CÓDIGO DA SANÇÃO\", \"TIPO DE PESSOA\", \"CPF OU CNPJ DO SANCIONADO\", \"NOME DO SANCIONADO\", \"RAZÃO SOCIAL - CADASTRO RECEITA\",\n         \"NOME FANTASIA - CADASTRO RECEITA\", \"NÚMERO DO PROCESSO\", \"CATEGORIA DA SANÇÃO\", \"VALOR DA MULTA\", \"DATA INÍCIO SANÇÃO\", \"DATA FINAL SANÇÃO\", \"DATA PUBLICAÇÃO\", \"PUBLICAÇÃO\", \"DATA DO TRÂNSITO EM JULGADO\", \"OBSERVAÇÕES\",\n         \"ABRAGÊNCIA DA SANÇÃO\", \"ÓRGÃO SANCIONADOR\", \"UF ÓRGÃO SANCIONADOR\", \"ESFERA ÓRGÃO SANCIONADOR\", \"FUNDAMENTAÇÃO LEGAL\"\n  FROM IDENTIFIER($cnep) WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)\n)\nSELECT DISTINCT \"CADASTRO\" AS list,\n       CAST(\"CÓDIGO DA SANÇÃO\" AS BIGINT) AS sanction_id,\n       CASE \"TIPO DE PESSOA\" WHEN 'J' THEN 'company' WHEN 'F' THEN 'person' ELSE 'foreign' END AS kind,\n       NULLIF(\"CPF OU CNPJ DO SANCIONADO\", '') AS sanctioned_id,\n       CASE WHEN \"TIPO DE PESSOA\" = 'J' AND length(\"CPF OU CNPJ DO SANCIONADO\") = 14 THEN substr(\"CPF OU CNPJ DO SANCIONADO\", 1, 8) END AS cnpj_root,\n       COALESCE(NULLIF(\"RAZÃO SOCIAL - CADASTRO RECEITA\", ''), \"NOME DO SANCIONADO\") AS name,\n       NULLIF(\"NOME FANTASIA - CADASTRO RECEITA\", '') AS trade_name,\n       \"CATEGORIA DA SANÇÃO\" AS sanction,\n       CAST(replace(replace(NULLIF(fine, ''), '.', ''), ',', '.') AS DECIMAL(18, 2)) AS fine_brl,\n       CAST(try_strptime(\"DATA INÍCIO SANÇÃO\", '%d/%m/%Y') AS DATE) AS starts_on,\n       CAST(try_strptime(\"DATA FINAL SANÇÃO\", '%d/%m/%Y') AS DATE) AS ends_on,\n       CAST(try_strptime(\"DATA PUBLICAÇÃO\", '%d/%m/%Y') AS DATE) AS published_on,\n       NULLIF(\"PUBLICAÇÃO\", '') AS published_in,\n       CAST(try_strptime(\"DATA DO TRÂNSITO EM JULGADO\", '%d/%m/%Y') AS DATE) AS final_on,\n       \"ABRAGÊNCIA DA SANÇÃO\" AS scope,\n       \"ÓRGÃO SANCIONADOR\" AS agency,\n       \"UF ÓRGÃO SANCIONADOR\" AS agency_uf,\n       \"ESFERA ÓRGÃO SANCIONADOR\" AS agency_level,\n       \"NÚMERO DO PROCESSO\" AS process,\n       \"FUNDAMENTAÇÃO LEGAL\" AS legal_basis,\n       NULLIF(\"OBSERVAÇÕES\", '') AS notes,\n       $day AS list_day,\n       now() AS fetched_at\nFROM both_lists;\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once.\nLOAD INTO 's3://vent-data/serve/sanctions.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/sanctions/' ORDER BY sanctioned_id, sanction_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("sanctions", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
