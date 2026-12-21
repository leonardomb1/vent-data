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
-- a quota has more digits than a float keeps.

-- Months back to refetch, the current one included; larger values backfill to
-- 2023-12.
PARAM months INT DEFAULT 2;

FOR EACH ROW OF (
  SELECT strftime(current_date - INTERVAL (range) MONTH, '%Y%m') AS ym
  FROM RANGE($months)
) AS (ym)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/cvm_fund_quotes/' WITH (format = 'delta') UPSERT ON (cnpj, subclass, date) AS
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

-- The serving snapshot vent reads: one Parquet file, rewritten whole after the
-- merge (an R2 object is replaced at once, so a reader sees the old file or the
-- new one).
LOAD INTO 's3://vent-data/serve/cvm_fund_quotes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_quotes/';
