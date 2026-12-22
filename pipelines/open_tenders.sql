-- Tenders of Brazil's federal, state and city governments still taking offers, as
-- published on the national procurement portal (PNCP): who buys and where, what,
-- the value estimated, how it is bought and until when offers are taken (Brasília
-- time). The whole list is replaced at each load, so a tender closed since the last
-- one is still here with its `closes_at` past: filter on it. `estimated_brl` is null
-- where the body keeps it secret or typed zero, and a slip of a few zeros is
-- possible. Accreditations (Credenciamento) may stay open for years. `url` is the
-- tender's page, with its documents. Data from the PNCP's open API.

-- The tenders as JSON lines, fetched by windmill/fetch/open_tenders.ts.
PARAM file STRING;

LOAD INTO 's3://vent-data/serve/open_tenders.parquet' REPLACE AS
SELECT json_get(rec, 'numeroControlePNCP') AS tender_id,
       try_cast(json_get(rec, 'unidadeOrgao.codigoIbge') AS INT) AS municipality_id,
       json_get(rec, 'unidadeOrgao.municipioNome') AS municipality,
       json_get(rec, 'unidadeOrgao.ufSigla') AS uf,
       json_get(rec, 'orgaoEntidade.cnpj') AS buyer_cnpj,
       json_get(rec, 'orgaoEntidade.razaoSocial') AS buyer,
       json_get(rec, 'unidadeOrgao.nomeUnidade') AS buyer_unit,
       CASE json_get(rec, 'orgaoEntidade.esferaId') WHEN 'F' THEN 'federal' WHEN 'E' THEN 'state' WHEN 'M' THEN 'municipal' WHEN 'D' THEN 'federal district' END AS buyer_level,
       json_get(rec, 'modalidadeNome') AS method,
       json_get(rec, 'modoDisputaNome') AS contest,
       json_get(rec, 'srp') = 'true' AS price_register,
       json_get(rec, 'objetoCompra') AS subject,
       nullif(try_cast(json_get(rec, 'valorTotalEstimado') AS DECIMAL(20, 2)), 0) AS estimated_brl,
       try_cast(json_get(rec, 'dataAberturaProposta') AS TIMESTAMP) AS opens_at,
       try_cast(json_get(rec, 'dataEncerramentoProposta') AS TIMESTAMP) AS closes_at,
       try_cast(json_get(rec, 'dataPublicacaoPncp') AS TIMESTAMP) AS published_at,
       json_get(rec, 'situacaoCompraNome') AS status,
       json_get(rec, 'numeroCompra') AS tender_number,
       json_get(rec, 'processo') AS process,
       json_get(rec, 'amparoLegal.nome') AS legal_basis,
       json_get(rec, 'linkSistemaOrigem') AS offer_site,
       'https://pncp.gov.br/app/editais/' || json_get(rec, 'orgaoEntidade.cnpj') || '/' || json_get(rec, 'anoCompra') || '/' || json_get(rec, 'sequencialCompra') AS url,
       now() AS fetched_at
FROM lines($file)
WHERE json_get(rec, 'numeroControlePNCP') IS NOT NULL
ORDER BY municipality_id, closes_at, tender_id;
