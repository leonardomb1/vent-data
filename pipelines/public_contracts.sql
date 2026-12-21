-- Contracts and purchase commitments of Brazil's federal, state and city
-- governments, as they publish them on the national procurement portal (PNCP):
-- who buys (the body, its city), from whom (`supplier_cnpj`; `supplier_root`, its
-- first 8 characters, is the key of cnpj_companies), what for, how much and for
-- how long. Merged by the portal's control number, so a contract amended is
-- replaced by its last form. A supplier who is a person is kept as such without
-- name or CPF, and a CPF written in a company's name is dropped. Values are as each body typed them, a slip of a few zeros
-- included: look at the median beside the sum. Data from the PNCP's open API.

-- The contracts as JSON lines, fetched by windmill/fetch/public_contracts.ts.
PARAM file STRING;

LOAD INTO 's3://vent-data/lake/public_contracts/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (contract_id) AS
SELECT json_get(rec, 'numeroControlePNCP') AS contract_id,
       json_get(rec, 'orgaoEntidade.cnpj') AS buyer_cnpj,
       json_get(rec, 'orgaoEntidade.razaoSocial') AS buyer,
       json_get(rec, 'unidadeOrgao.nomeUnidade') AS buyer_unit,
       CASE json_get(rec, 'orgaoEntidade.esferaId') WHEN 'F' THEN 'federal' WHEN 'E' THEN 'state' WHEN 'M' THEN 'municipal' WHEN 'D' THEN 'federal district' END AS buyer_level,
       json_get(rec, 'unidadeOrgao.ufSigla') AS uf,
       try_cast(json_get(rec, 'unidadeOrgao.codigoIbge') AS INT) AS municipality_id,
       json_get(rec, 'unidadeOrgao.municipioNome') AS municipality,
       json_get(rec, 'tipoPessoa') AS supplier_kind,
       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN json_get(rec, 'niFornecedor') END AS supplier_cnpj,
       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN substr(json_get(rec, 'niFornecedor'), 1, 8) END AS supplier_root,
       CASE WHEN json_get(rec, 'tipoPessoa') = 'PJ' THEN trim(regexp_replace(json_get(rec, 'nomeRazaoSocialFornecedor'), '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}-[0-9]{2})', '', 'g')) END AS supplier,
       json_get(rec, 'tipoContrato.nome') AS kind,
       json_get(rec, 'categoriaProcesso.nome') AS category,
       json_get(rec, 'objetoContrato') AS subject,
       try_cast(json_get(rec, 'valorInicial') AS DECIMAL(20, 2)) AS initial_brl,
       try_cast(json_get(rec, 'valorGlobal') AS DECIMAL(20, 2)) AS total_brl,
       try_cast(json_get(rec, 'dataAssinatura') AS DATE) AS signed_on,
       try_cast(json_get(rec, 'dataVigenciaInicio') AS DATE) AS starts_on,
       try_cast(json_get(rec, 'dataVigenciaFim') AS DATE) AS ends_on,
       try_cast(substr(json_get(rec, 'dataPublicacaoPncp'), 1, 10) AS DATE) AS published_on,
       json_get(rec, 'receita') = 'true' AS is_revenue,
       json_get(rec, 'processo') AS process,
       json_get(rec, 'numeroControlePncpCompra') AS purchase_id,
       try_cast(json_get(rec, 'dataAtualizacaoGlobal') AS TIMESTAMP) AS updated_at,
       now() AS fetched_at
FROM lines($file)
WHERE json_get(rec, 'numeroControlePNCP') IS NOT NULL
QUALIFY row_number() OVER (PARTITION BY json_get(rec, 'numeroControlePNCP') ORDER BY json_get(rec, 'dataAtualizacaoGlobal') DESC) = 1;

-- The serving snapshot vent reads: one Parquet file, replaced at once, sorted by
-- supplier, so a company's contracts are read from a few row groups.
LOAD INTO 's3://vent-data/serve/public_contracts.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/public_contracts/' ORDER BY supplier_cnpj, published_on, contract_id;
