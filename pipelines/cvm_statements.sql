-- CVM listed companies' financial statements: every line of the annual (DFP)
-- and quarterly (ITR) filings, consolidated and individual, for each year from
-- `from_year` on: balance sheet assets (BPA) and liabilities (BPP), income
-- (DRE), comprehensive income (DRA), cash flow by the direct (DFC_MD) and
-- indirect (DFC_MI) method, value added (DVA) and changes in equity (DMPL, one
-- line per equity column). Merged by filing, statement, company, date,
-- version, period and account, so a year CVM republishes is replaced; the table
-- takes deletion vectors, so a merge marks the rows it replaces instead of
-- rewriting the large files compaction leaves. A period
-- is its start and end: a quarterly filing reports both the quarter and the
-- year to date, and a balance sheet, a position on one day, has its start equal
-- to its end. `period` says whether it is the filing's current or previous
-- one. Values are in reais: CVM reports most in thousands (MIL), which are
-- multiplied out. A CNPJ is kept as its 14 digits. CVM's files may repeat a
-- line word for word, which counts once; on the rare line a file holds twice
-- with different values, nothing says which is the correction, and the larger
-- is kept, so a run always keeps the same one. Data from CVM's open-data portal
-- (ODbL).
-- The files are read as text (all_varchar, basalt 0.19.1):
-- a value can have more digits than a float keeps.

-- First year to refetch; the default is last year, as filings for it still
-- arrive. DFP files start in 2010, ITR in 2011.
PARAM from_year INT DEFAULT 0;

LET first = CASE WHEN $from_year > 0 THEN $from_year ELSE CAST(strftime(current_date, '%Y') AS INT) - 1 END;

-- Balance sheets: a position on one day.
FOR EACH ROW OF (
  WITH y AS (SELECT range FROM RANGE($first, CAST(strftime(current_date, '%Y') AS INT) + 1))
  SELECT d.doc, CAST(y.range AS VARCHAR) AS year, s.stmt, c.scope
  FROM (VALUES ('dfp', 2010), ('itr', 2011)) AS d(doc, since)
  CROSS JOIN y
  CROSS JOIN (VALUES ('BPA'), ('BPP')) AS s(stmt)
  CROSS JOIN (VALUES ('con'), ('ind')) AS c(scope)
  WHERE y.range >= d.since
) AS (doc, year, stmt, scope)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/cvm_statements/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (filing, statement, consolidated, cnpj, ref_date, version, period_start, period_end, account, equity_column) AS
  SELECT upper($doc) AS filing,
         $stmt AS statement,
         $scope = 'con' AS consolidated,
         translate(CNPJ_CIA, './-', '') AS cnpj,
         CAST(CD_CVM AS VARCHAR) AS cvm_code,
         DENOM_CIA AS company,
         CAST(DT_REFER AS DATE) AS ref_date,
         CAST(VERSAO AS INT) AS version,
         CASE ORDEM_EXERC WHEN 'ÚLTIMO' THEN 'current' ELSE 'previous' END AS period,
         CAST(DT_FIM_EXERC AS DATE) AS period_start,
         CAST(DT_FIM_EXERC AS DATE) AS period_end,
         CD_CONTA AS account,
         DS_CONTA AS description,
         '' AS equity_column,
         CAST(VL_CONTA AS DECIMAL(24, 2)) * CASE ESCALA_MOEDA WHEN 'MIL' THEN 1000 ELSE 1 END AS value,
         MOEDA AS currency,
         ST_CONTA_FIXA = 'S' AS standard_account,
         now() AS fetched_at
  FROM IDENTIFIER('https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/' || upper($doc) || '/DADOS/' || $doc || '_cia_aberta_' || $year || '.zip :: ' || $doc || '_cia_aberta_' || $stmt || '_' || $scope || '_' || $year || '.csv') WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  QUALIFY row_number() OVER (PARTITION BY CNPJ_CIA, DT_REFER, VERSAO, DT_FIM_EXERC, DT_FIM_EXERC, CD_CONTA, ''
                             ORDER BY CAST(VL_CONTA AS DECIMAL(24, 2)) DESC) = 1;
END FOR;

-- Statements over a period.
FOR EACH ROW OF (
  WITH y AS (SELECT range FROM RANGE($first, CAST(strftime(current_date, '%Y') AS INT) + 1))
  SELECT d.doc, CAST(y.range AS VARCHAR) AS year, s.stmt, c.scope
  FROM (VALUES ('dfp', 2010), ('itr', 2011)) AS d(doc, since)
  CROSS JOIN y
  CROSS JOIN (VALUES ('DRE'), ('DRA'), ('DFC_MD'), ('DFC_MI'), ('DVA')) AS s(stmt)
  CROSS JOIN (VALUES ('con'), ('ind')) AS c(scope)
  WHERE y.range >= d.since
) AS (doc, year, stmt, scope)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/cvm_statements/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (filing, statement, consolidated, cnpj, ref_date, version, period_start, period_end, account, equity_column) AS
  SELECT upper($doc) AS filing,
         $stmt AS statement,
         $scope = 'con' AS consolidated,
         translate(CNPJ_CIA, './-', '') AS cnpj,
         CAST(CD_CVM AS VARCHAR) AS cvm_code,
         DENOM_CIA AS company,
         CAST(DT_REFER AS DATE) AS ref_date,
         CAST(VERSAO AS INT) AS version,
         CASE ORDEM_EXERC WHEN 'ÚLTIMO' THEN 'current' ELSE 'previous' END AS period,
         CAST(DT_INI_EXERC AS DATE) AS period_start,
         CAST(DT_FIM_EXERC AS DATE) AS period_end,
         CD_CONTA AS account,
         DS_CONTA AS description,
         '' AS equity_column,
         CAST(VL_CONTA AS DECIMAL(24, 2)) * CASE ESCALA_MOEDA WHEN 'MIL' THEN 1000 ELSE 1 END AS value,
         MOEDA AS currency,
         ST_CONTA_FIXA = 'S' AS standard_account,
         now() AS fetched_at
  FROM IDENTIFIER('https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/' || upper($doc) || '/DADOS/' || $doc || '_cia_aberta_' || $year || '.zip :: ' || $doc || '_cia_aberta_' || $stmt || '_' || $scope || '_' || $year || '.csv') WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  QUALIFY row_number() OVER (PARTITION BY CNPJ_CIA, DT_REFER, VERSAO, DT_INI_EXERC, DT_FIM_EXERC, CD_CONTA, ''
                             ORDER BY CAST(VL_CONTA AS DECIMAL(24, 2)) DESC) = 1;
END FOR;

-- Changes in equity: one line per account and equity column.
FOR EACH ROW OF (
  WITH y AS (SELECT range FROM RANGE($first, CAST(strftime(current_date, '%Y') AS INT) + 1))
  SELECT d.doc, CAST(y.range AS VARCHAR) AS year, s.stmt, c.scope
  FROM (VALUES ('dfp', 2010), ('itr', 2011)) AS d(doc, since)
  CROSS JOIN y
  CROSS JOIN (VALUES ('DMPL')) AS s(stmt)
  CROSS JOIN (VALUES ('con'), ('ind')) AS c(scope)
  WHERE y.range >= d.since
) AS (doc, year, stmt, scope)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/cvm_statements/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (filing, statement, consolidated, cnpj, ref_date, version, period_start, period_end, account, equity_column) AS
  SELECT upper($doc) AS filing,
         $stmt AS statement,
         $scope = 'con' AS consolidated,
         translate(CNPJ_CIA, './-', '') AS cnpj,
         CAST(CD_CVM AS VARCHAR) AS cvm_code,
         DENOM_CIA AS company,
         CAST(DT_REFER AS DATE) AS ref_date,
         CAST(VERSAO AS INT) AS version,
         CASE ORDEM_EXERC WHEN 'ÚLTIMO' THEN 'current' ELSE 'previous' END AS period,
         CAST(DT_INI_EXERC AS DATE) AS period_start,
         CAST(DT_FIM_EXERC AS DATE) AS period_end,
         CD_CONTA AS account,
         DS_CONTA AS description,
         COALESCE(COLUNA_DF, '') AS equity_column,
         CAST(VL_CONTA AS DECIMAL(24, 2)) * CASE ESCALA_MOEDA WHEN 'MIL' THEN 1000 ELSE 1 END AS value,
         MOEDA AS currency,
         ST_CONTA_FIXA = 'S' AS standard_account,
         now() AS fetched_at
  FROM IDENTIFIER('https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/' || upper($doc) || '/DADOS/' || $doc || '_cia_aberta_' || $year || '.zip :: ' || $doc || '_cia_aberta_' || $stmt || '_' || $scope || '_' || $year || '.csv') WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  QUALIFY row_number() OVER (PARTITION BY CNPJ_CIA, DT_REFER, VERSAO, DT_INI_EXERC, DT_FIM_EXERC, CD_CONTA, COALESCE(COLUNA_DF, '')
                             ORDER BY CAST(VL_CONTA AS DECIMAL(24, 2)) DESC) = 1;
END FOR;

-- The serving snapshot vent reads: one Parquet file, rewritten whole after the
-- merge, sorted by company, with the CNPJ also as a number (`cnpj_id`): a
-- reader filtering on it reads one company's row groups alone (their min/max
-- skip the rest). The sort spills to
-- disk; its job runs on the heavy worker with --op-memory 6GiB --spill-cap 60GiB.
LOAD INTO 's3://vent-data/serve/cvm_statements.parquet' REPLACE AS
SELECT *, CAST(cnpj AS BIGINT) AS cnpj_id FROM 's3://vent-data/lake/cvm_statements/'
ORDER BY cnpj_id, filing, statement, ref_date;

-- One row a company, so that a search by name does not read every line filed.
LOAD INTO 's3://vent-data/serve/cvm_companies.parquet' REPLACE AS
SELECT cnpj, max_by(cvm_code, ref_date) AS cvm_code, max_by(company, ref_date) AS company, max(CASE WHEN filing = 'DFP' THEN ref_date END) AS latest_annual, max(CASE WHEN filing = 'ITR' THEN ref_date END) AS latest_quarterly, now() AS fetched_at
FROM 's3://vent-data/serve/cvm_statements.parquet'
GROUP BY cnpj
ORDER BY company;
