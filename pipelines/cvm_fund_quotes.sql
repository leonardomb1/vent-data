-- CVM daily fund report (Informe Diário): each fund class's and subclass's
-- quota, net assets, daily inflows and outflows and number of shareholders, for
-- each of the last `months` months (the month in progress counts as one),
-- merged by fund, subclass and day, so a day CVM republishes is replaced. Files
-- from December 2023 on use the CVM 175 column names (CNPJ_FUNDO_CLASSE,
-- ID_SUBCLASSE); a CNPJ is kept as its 14 digits, as the registry and every
-- other table keep it, and a fund without subclasses has subclass ''. A file may repeat
-- a line word for word, which counts once. While funds moved to CVM 175 a fund
-- may be listed under the old type FI and its new class type the same day with
-- the same figures: the new type is kept. On the rare day a file holds two
-- different reports of one fund, nothing says which is the correction, and the
-- one with the larger net assets is kept, so a run always keeps the same one.
-- Data from CVM's open-data portal (ODbL).
-- The files are read as text (all_varchar, basalt 0.19.1):
-- a quota has more digits than a float keeps. The table has deletion vectors, as
-- a merge touches two months of three years: it writes those rows only, not the
-- file they were in.

-- Months back to refetch, the current one included; larger values backfill to
-- 2023-12.
PARAM months INT DEFAULT 2;

FOR EACH ROW OF (
  SELECT strftime(current_date - INTERVAL (range) MONTH, '%Y%m') AS ym
  FROM RANGE($months)
) AS (ym)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/cvm_fund_quotes/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (cnpj, subclass, date) AS
  SELECT translate(CNPJ_FUNDO_CLASSE, './-', '') AS cnpj,
         COALESCE(ID_SUBCLASSE, '') AS subclass,
         CAST(DT_COMPTC AS DATE) AS date,
         TP_FUNDO_CLASSE AS fund_type,
         CAST(VL_QUOTA AS DECIMAL(27, 12)) AS quota,
         CAST(VL_TOTAL AS DECIMAL(20, 2)) AS portfolio_value,
         CAST(VL_PATRIM_LIQ AS DECIMAL(20, 2)) AS net_assets,
         CAST(CAPTC_DIA AS DECIMAL(20, 2)) AS inflows,
         CAST(RESG_DIA AS DECIMAL(20, 2)) AS outflows,
         CAST(NR_COTST AS BIGINT) AS shareholders,
         now() AS fetched_at
  FROM 'https://dados.cvm.gov.br/dados/FI/DOC/INF_DIARIO/DADOS/inf_diario_fi_${ym}.zip :: inf_diario_fi_${ym}.csv' WITH (encoding = 'latin1', delimiter = ';', all_varchar = true)
  QUALIFY row_number() OVER (PARTITION BY CNPJ_FUNDO_CLASSE, COALESCE(ID_SUBCLASSE, ''), DT_COMPTC
                             ORDER BY CASE WHEN TP_FUNDO_CLASSE = 'FI' THEN 1 ELSE 0 END, CAST(VL_PATRIM_LIQ AS DECIMAL(20, 2)) DESC) = 1;
END FOR;

-- The serving snapshots vent reads: Parquet files, each rewritten whole after the
-- merge (an R2 object is replaced at once, so a reader sees the old file or the
-- new one).
LOAD INTO 's3://vent-data/serve/cvm_fund_quotes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_quotes/';

-- The same quotes sorted by fund, with the CNPJ as a number too (`cnpj_id`): one
-- fund's history is then in one or two row groups, where the file above, in the
-- order the months came, is read for one day of every fund.
LOAD INTO 's3://vent-data/serve/cvm_fund_quotes_by_fund.parquet' REPLACE AS
SELECT *, CAST(cnpj AS BIGINT) AS cnpj_id FROM 's3://vent-data/lake/cvm_fund_quotes/'
ORDER BY cnpj_id, date;

-- What funds/<cnpj> answers, one row a class, put together here so a request reads
-- one small file: the class and its fund from the registry, its managers and
-- providers, and its latest report of the last 45 days.
LOAD INTO 's3://vent-data/serve/cvm_fund_pages.parquet' REPLACE AS
WITH c AS (
  SELECT * FROM 's3://vent-data/serve/cvm_fund_classes.parquet'
),
latest AS (
  SELECT cnpj, date, quota, net_assets, shareholders
  FROM 's3://vent-data/serve/cvm_fund_quotes.parquet'
  WHERE subclass = '' AND date >= current_date - INTERVAL 45 DAY
  QUALIFY row_number() OVER (PARTITION BY cnpj ORDER BY date DESC) = 1
),
managers AS (
  SELECT m.fund_id, string_agg(coalesce(m.manager, 'natural person (PF)'), '; ' ORDER BY m.manager) AS managers
  FROM 's3://vent-data/serve/cvm_fund_managers.parquet' m
  WHERE m.fund_id IN (SELECT fund_id FROM c)
  GROUP BY m.fund_id
),
providers AS (
  SELECT p.class_id,
         string_agg(CASE WHEN p.role = 'custodian' THEN p.provider END, '; ' ORDER BY p.provider) AS custodians,
         string_agg(CASE WHEN p.role = 'controller' THEN p.provider END, '; ' ORDER BY p.provider) AS controllers
  FROM 's3://vent-data/serve/cvm_fund_class_providers.parquet' p
  WHERE p.class_id IN (SELECT class_id FROM c)
  GROUP BY p.class_id
)
SELECT c.cnpj, c.name, c.class_type, c.classification, c.anbima_classification, c.benchmark,
       c.status, c.status_since, c.started_on, c.target_investors, c.exclusive, c.structure,
       f.cnpj AS fund_cnpj, f.name AS fund_name, f.administrator, mg.managers, pr.custodians, pr.controllers,
       c.auditor, l.date AS quote_date, l.quota, l.net_assets, l.shareholders
FROM c
LEFT JOIN 's3://vent-data/serve/cvm_funds.parquet' f ON f.fund_id = c.fund_id
LEFT JOIN managers mg ON mg.fund_id = c.fund_id
LEFT JOIN providers pr ON pr.class_id = c.class_id
LEFT JOIN latest l ON l.cnpj = c.cnpj
ORDER BY c.cnpj;
