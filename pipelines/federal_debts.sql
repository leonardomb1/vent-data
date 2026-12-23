-- What companies in Brazil owe the federal government and the workers' severance fund
-- (FGTS), as the federal debt office (PGFN) publishes each quarter:
--   federal_debts     one row a debt and company that answers for it
--   federal_debtors   one row a company (all its branches), with its totals
-- Only debts sent to PGFN for collection are in: not recent ones still with the
-- Receita Federal, nor states', cities' or labour courts'. So a company that is not
-- here may still have debts, and one that is may hold a valid certificate, when its
-- debts are negotiated, guaranteed or suspended. `role` tells the main debtor from
-- those who answer with it (co-responsible, joint): the same debt is then in several
-- rows, so sums over many companies take the main debtor's only. People are left out,
-- and a CPF inside a sole trader's name is cut out. Values are as of the
-- quarter's end, with interest and fees. The files are downloaded first
-- (windmill/fetch/federal_debts.ts). Brazilian federal open data.

-- The folder of the zips, their members as kind|zip|member, comma-separated, and the
-- quarter, as 2026-Q3.
PARAM dir STRING;
PARAM files STRING;
PARAM quarter STRING;

FOR EACH ROW OF (
  SELECT split_part(f, '|', 1) AS kind, split_part(f, '|', 2) AS zip, split_part(f, '|', 3) AS member,
         CASE WHEN f LIKE 'social%' THEN 'TIPO_CREDITO' ELSE 'RECEITA_PRINCIPAL' END AS owed
  FROM (SELECT $files AS all_files FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_files, ',')) AS f
) AS (kind, zip, member, owed)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/federal_debts/${quarter}/${member}.parquet' REPLACE AS
  SELECT translate("CPF_CNPJ", './-', '') AS cnpj, NULLIF(trim(regexp_replace("NOME_DEVEDOR", ' *[0-9]{3}[. ]?[0-9]{3}[. ]?[0-9]{3}[-. ]?[0-9]{2}', '')), '') AS name, NULLIF("UF_DEVEDOR", '') AS uf, $kind AS kind,
         CASE upper(strip_accents("TIPO_DEVEDOR")) WHEN 'PRINCIPAL' THEN 'main' WHEN 'CORRESPONSAVEL' THEN 'co-responsible' WHEN 'SOLIDARIO' THEN 'joint' ELSE lower("TIPO_DEVEDOR") END AS role,
         "NUMERO_INSCRICAO" AS debt_id,
         CASE "TIPO_SITUACAO_INSCRICAO" WHEN 'Em cobrança' THEN 'in collection' WHEN 'Benefício Fiscal' THEN 'negotiated' WHEN 'Em negociação' THEN 'negotiating' WHEN 'Garantia' THEN 'guaranteed'
              WHEN 'Suspenso por decisão judicial' THEN 'suspended by a court' ELSE "TIPO_SITUACAO_INSCRICAO" END AS status,
         "SITUACAO_INSCRICAO" AS status_detail, "${owed}" AS owed_for,
         CASE WHEN "DATA_INSCRICAO" NOT LIKE '%/1000' THEN CAST(try_strptime("DATA_INSCRICAO", '%d/%m/%Y') AS DATE) END AS registered_on,
         "INDICADOR_AJUIZADO" = 'SIM' AS in_court, CAST("VALOR_CONSOLIDADO" AS DOUBLE) AS brl
  FROM '${dir}/${zip} :: ${member}' WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  WHERE "TIPO_PESSOA" = 'Pessoa jurídica' AND length("CPF_CNPJ") = 18;
END FOR;

LOAD INTO 's3://vent-data/serve/federal_debts.parquet' REPLACE AS
SELECT substr(cnpj, 1, 8) AS cnpj_root, cnpj, name, uf, kind, role, debt_id, status, status_detail, owed_for, registered_on, in_court, brl, $quarter AS quarter, now() AS fetched_at
FROM 's3://vent-data/lake/federal_debts/${quarter}/'
ORDER BY cnpj_root, cnpj, brl DESC;

LOAD INTO 's3://vent-data/serve/federal_debtors.parquet' REPLACE AS
SELECT cnpj_root, arg_max(name, brl) AS name, arg_max(uf, brl) AS uf, sum(CASE WHEN role = 'main' THEN 1 ELSE 0 END) AS debts,
       round(sum(CASE WHEN role = 'main' THEN brl ELSE 0 END), 2) AS brl,
       round(sum(CASE WHEN role = 'main' AND kind = 'tax' THEN brl ELSE 0 END), 2) AS tax_brl,
       round(sum(CASE WHEN role = 'main' AND kind = 'social security' THEN brl ELSE 0 END), 2) AS social_security_brl,
       round(sum(CASE WHEN role = 'main' AND kind = 'fgts' THEN brl ELSE 0 END), 2) AS fgts_brl,
       round(sum(CASE WHEN role = 'main' AND status = 'in collection' THEN brl ELSE 0 END), 2) AS in_collection_brl,
       round(sum(CASE WHEN role = 'main' AND status IN ('negotiated', 'negotiating') THEN brl ELSE 0 END), 2) AS negotiated_brl,
       round(sum(CASE WHEN role = 'main' AND status IN ('guaranteed', 'suspended by a court') THEN brl ELSE 0 END), 2) AS guaranteed_or_suspended_brl,
       round(sum(CASE WHEN role = 'main' AND in_court THEN brl ELSE 0 END), 2) AS in_court_brl,
       sum(CASE WHEN role <> 'main' THEN 1 ELSE 0 END) AS others_debts, round(sum(CASE WHEN role <> 'main' THEN brl ELSE 0 END), 2) AS others_debts_brl,
       min(registered_on) AS oldest_on, max(registered_on) AS newest_on, max(quarter) AS quarter, now() AS fetched_at
FROM 's3://vent-data/serve/federal_debts.parquet'
GROUP BY cnpj_root
ORDER BY cnpj_root;
