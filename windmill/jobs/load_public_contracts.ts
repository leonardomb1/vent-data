// f/data/load_public_contracts: Government contracts published or changed on the PNCP, last days (merge).
// The SQL is a copy of ~/remote/vent-data/pipelines/public_contracts.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The contracts the PNCP published or changed in the last days (PNCP_FROM and
 * PNCP_TO, YYYYMMDD, take the ones published in that span instead), one JSON
 * line each, 500 a page and two pages at a time; the portal answers 429 to more,
 * and is then left alone for a while. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const iso = (d: Date) => d.toISOString().slice(0, 10).replaceAll("-", "");
  const back = process.env.PNCP_FROM !== undefined;
  const from = process.env.PNCP_FROM ?? iso(new Date(Date.now() - 3 * 86400e3));
  const to = process.env.PNCP_TO ?? iso(new Date());
  const api = `https://pncp.gov.br/api/consulta/v1/contratos${back ? "" : "/atualizacao"}`;
  const get = async (day: string, page: number) => {
    let why = "";
    for (let t = 0; t < 15; t++) {
      let wait = 3000 * (t + 1);
      try {
        const r = await fetch(`${api}?dataInicial=${day}&dataFinal=${day}&pagina=${page}&tamanhoPagina=500`, { signal: AbortSignal.timeout(90e3) });
        if (r.status === 204) return { data: [], totalPaginas: 0 };
        if (r.ok) return await r.json();
        why = `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(30 * (t + 1), Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = String(e);
      }
      await Bun.sleep(wait);
    }
    throw new Error(`PNCP ${day} page ${page}: ${why}`);
  };
  const file = process.env.PNCP_FILE ?? `/tmp/vent_data_pncp_${process.pid}.ndjson`;
  const out = Bun.file(file).writer();
  const put = (rows: any[]) => rows.forEach((c) => out.write(JSON.stringify(c) + "\n"));
  const day = (s: string) => new Date(`${s.slice(0, 4)}-${s.slice(4, 6)}-${s.slice(6)}T00:00:00Z`);
  for (let d = day(from); d <= day(to); d = new Date(d.getTime() + 86400e3)) {
    const first = await get(iso(d), 1);
    put(first.data);
    const pages = Array.from({ length: Math.max(0, first.totalPaginas - 1) }, (_, i) => i + 2);
    await Promise.all(Array.from({ length: 2 }, async () => {
      for (let p = pages.shift(); p; p = pages.shift()) put((await get(iso(d), p)).data);
    }));
    await out.flush();
  }
  await out.end();
  return { params: { file }, clean: [file] };
}

const SQL = "-- Contracts and purchase commitments of Brazil's federal, state and city\n-- governments, as they publish them on the national procurement portal (PNCP):\n-- who buys (the body, its city), from whom (`supplier_cnpj`; `supplier_root`, its\n-- first 8 characters, is the key of cnpj_companies), what for, how much and for\n-- how long. Merged by the portal's control number, so a contract amended is\n-- replaced by its last form. A supplier who is a person is kept as such without\n-- name or CPF, and a CPF written in a company's name is dropped. Values are as each body typed them, a slip of a few zeros\n-- included: look at the median beside the sum. Data from the PNCP's open API.\n\n-- The contracts as JSON lines, fetched by windmill/fetch/public_contracts.ts.\nPARAM file STRING;\n\nLOAD INTO 's3://vent-data/lake/public_contracts/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (contract_id) AS\nSELECT json_get(rec, 'numeroControlePNCP') AS contract_id,\n       json_get(rec, 'orgaoEntidade.cnpj') AS buyer_cnpj,\n       json_get(rec, 'orgaoEntidade.razaoSocial') AS buyer,\n       json_get(rec, 'unidadeOrgao.nomeUnidade') AS buyer_unit,\n       CASE json_get(rec, 'orgaoEntidade.esferaId') WHEN 'F' THEN 'federal' WHEN 'E' THEN 'state' WHEN 'M' THEN 'municipal' WHEN 'D' THEN 'federal district' END AS buyer_level,\n       json_get(rec, 'unidadeOrgao.ufSigla') AS uf,\n       try_cast(json_get(rec, 'unidadeOrgao.codigoIbge') AS INT) AS municipality_id,\n       json_get(rec, 'unidadeOrgao.municipioNome') AS municipality,\n       json_get(rec, 'tipoPessoa') AS supplier_kind,\n       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN json_get(rec, 'niFornecedor') END AS supplier_cnpj,\n       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN substr(json_get(rec, 'niFornecedor'), 1, 8) END AS supplier_root,\n       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN trim(regexp_replace(json_get(rec, 'nomeRazaoSocialFornecedor'), '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\\.[0-9]{3}\\.[0-9]{3}-[0-9]{2})', '', 'g')) END AS supplier,\n       json_get(rec, 'tipoContrato.nome') AS kind,\n       json_get(rec, 'categoriaProcesso.nome') AS category,\n       json_get(rec, 'objetoContrato') AS subject,\n       try_cast(json_get(rec, 'valorInicial') AS DECIMAL(20, 2)) AS initial_brl,\n       try_cast(json_get(rec, 'valorGlobal') AS DECIMAL(20, 2)) AS total_brl,\n       try_cast(json_get(rec, 'dataAssinatura') AS DATE) AS signed_on,\n       try_cast(json_get(rec, 'dataVigenciaInicio') AS DATE) AS starts_on,\n       try_cast(json_get(rec, 'dataVigenciaFim') AS DATE) AS ends_on,\n       try_cast(substr(json_get(rec, 'dataPublicacaoPncp'), 1, 10) AS DATE) AS published_on,\n       json_get(rec, 'receita') = 'true' AS is_revenue,\n       json_get(rec, 'processo') AS process,\n       json_get(rec, 'numeroControlePncpCompra') AS purchase_id,\n       try_cast(json_get(rec, 'dataAtualizacaoGlobal') AS TIMESTAMP) AS updated_at,\n       now() AS fetched_at\nFROM lines($file)\nWHERE json_get(rec, 'numeroControlePNCP') IS NOT NULL\nQUALIFY row_number() OVER (PARTITION BY json_get(rec, 'numeroControlePNCP') ORDER BY json_get(rec, 'dataAtualizacaoGlobal') DESC) = 1;\n\n-- The serving snapshot vent reads: one Parquet file, replaced at once, sorted by\n-- supplier, so a company's contracts are read from a few row groups.\nLOAD INTO 's3://vent-data/serve/public_contracts.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/public_contracts/' ORDER BY supplier_cnpj, published_on, contract_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("public_contracts", SQL, got.params, ["--op-memory", "4GiB", "--spill-cap", "20GiB"]);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
