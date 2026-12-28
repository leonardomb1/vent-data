// f/data/load_open_tenders: PNCP: tenders still taking offers in all of Brazil (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/open_tenders.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Every tender still taking offers on the PNCP, one JSON line each, 50 a page
 * (the most it gives) and two pages at a time; the portal answers 429 to more,
 * and is then left alone for a while. Tenders come and go while the pages are
 * read, so a few may repeat or be missed: over 2% missing fails the load. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const until = new Date(Date.now() + 5 * 366 * 86400e3).toISOString().slice(0, 10).replaceAll("-", "");
  const get = async (page: number) => {
    let why = "";
    for (let t = 0; t < 12; t++) {
      let wait = 3000 * (t + 1);
      try {
        const r = await fetch(`https://pncp.gov.br/api/consulta/v1/contratacoes/proposta?dataFinal=${until}&pagina=${page}&tamanhoPagina=50`, { signal: AbortSignal.timeout(90e3) });
        if (r.status === 204) return { data: [], totalPaginas: 0, totalRegistros: 0 };
        const body = r.ok ? await r.json() : null;
        if (Array.isArray(body?.data)) return body;
        why = r.ok ? "an answer without tenders" : `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(30 * (t + 1), Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = String(e);
      }
      await Bun.sleep(wait);
    }
    throw new Error(`PNCP open tenders page ${page}: ${why}`);
  };
  const file = `/tmp/vent_data_open_tenders_${process.pid}.ndjson`;
  const out = Bun.file(file).writer();
  const seen = new Set<string>();
  const put = (rows: any[]) => rows.forEach((c) => {
    if (seen.has(c.numeroControlePNCP)) return;
    seen.add(c.numeroControlePNCP);
    out.write(JSON.stringify(c) + "\n");
  });
  const first = await get(1);
  put(first.data);
  const pages = Array.from({ length: Math.max(0, first.totalPaginas - 1) }, (_, i) => i + 2);
  await Promise.all(Array.from({ length: 2 }, async () => {
    for (let p = pages.shift(); p; p = pages.shift()) put((await get(p)).data);
  }));
  await out.end();
  if (seen.size < 1000 || seen.size < 0.98 * first.totalRegistros) throw new Error(`${seen.size} open tenders read of the ${first.totalRegistros} the PNCP counts`);
  return { params: { file }, clean: [file] };
}

const SQL = "-- Tenders of Brazil's federal, state and city governments still taking offers, as\n-- published on the national procurement portal (PNCP): who buys and where, what,\n-- the value estimated, how it is bought and until when offers are taken (Brasília\n-- time). The whole list is replaced at each load, so a tender closed since the last\n-- one is still here with its `closes_at` past: filter on it. `estimated_brl` is null\n-- where the body keeps it secret or typed zero, and a slip of a few zeros is\n-- possible. Accreditations (Credenciamento) may stay open for years. `url` is the\n-- tender's page, with its documents. Data from the PNCP's open API.\n\n-- The tenders as JSON lines, fetched by windmill/fetch/open_tenders.ts.\nPARAM file STRING;\n\nLOAD INTO 's3://vent-data/serve/open_tenders.parquet' REPLACE AS\nSELECT json_get(rec, 'numeroControlePNCP') AS tender_id,\n       try_cast(json_get(rec, 'unidadeOrgao.codigoIbge') AS INT) AS municipality_id,\n       json_get(rec, 'unidadeOrgao.municipioNome') AS municipality,\n       json_get(rec, 'unidadeOrgao.ufSigla') AS uf,\n       json_get(rec, 'orgaoEntidade.cnpj') AS buyer_cnpj,\n       json_get(rec, 'orgaoEntidade.razaoSocial') AS buyer,\n       json_get(rec, 'unidadeOrgao.nomeUnidade') AS buyer_unit,\n       CASE json_get(rec, 'orgaoEntidade.esferaId') WHEN 'F' THEN 'federal' WHEN 'E' THEN 'state' WHEN 'M' THEN 'municipal' WHEN 'D' THEN 'federal district' END AS buyer_level,\n       json_get(rec, 'modalidadeNome') AS method,\n       json_get(rec, 'modoDisputaNome') AS contest,\n       json_get(rec, 'srp') = 'true' AS price_register,\n       json_get(rec, 'objetoCompra') AS subject,\n       nullif(try_cast(json_get(rec, 'valorTotalEstimado') AS DECIMAL(20, 2)), 0) AS estimated_brl,\n       try_cast(json_get(rec, 'dataAberturaProposta') AS TIMESTAMP) AS opens_at,\n       try_cast(json_get(rec, 'dataEncerramentoProposta') AS TIMESTAMP) AS closes_at,\n       try_cast(json_get(rec, 'dataPublicacaoPncp') AS TIMESTAMP) AS published_at,\n       json_get(rec, 'situacaoCompraNome') AS status,\n       json_get(rec, 'numeroCompra') AS tender_number,\n       json_get(rec, 'processo') AS process,\n       json_get(rec, 'amparoLegal.nome') AS legal_basis,\n       json_get(rec, 'linkSistemaOrigem') AS offer_site,\n       'https://pncp.gov.br/app/editais/' || json_get(rec, 'orgaoEntidade.cnpj') || '/' || json_get(rec, 'anoCompra') || '/' || json_get(rec, 'sequencialCompra') AS url,\n       now() AS fetched_at\nFROM lines($file)\nWHERE json_get(rec, 'numeroControlePNCP') IS NOT NULL\nORDER BY municipality_id, closes_at, tender_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("open_tenders", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
