-- Every property transfer São Paulo city's transfer tax (ITBI) was paid on, from
-- 2006: the property (its tax register number `sql_id`, address, land and built
-- area, use, standard, year built), the declared price, the city's reference
-- value, the share transferred and how it was financed. Buyers and sellers are
-- not published. `paid_month` is the month the tax was paid; the sale may be
-- older. One workbook a year, one sheet a month, linked from the city's page;
-- the running year's file carries the day it was made and holds the months
-- before it. A sheet has no key, so a row is known by its month and its place in
-- the month sorted by property, day and value (`line`), and a month read again
-- replaces its lines. Columns are read by position, as some years' titles are
-- wrong. Published by law (Lei 18.161/2024) by the Prefeitura de São Paulo.

-- The workbook, downloaded: read over the web, its site sends every one of the
-- many small reads through a redirect. The Windmill job finds the running
-- year's link on the city's page and downloads it (windmill/fetch/sp_itbi.ts).
PARAM file STRING;
-- The year it holds, and the months of it there are.
PARAM year INT;
PARAM months INT DEFAULT 12;

FOR EACH ROW OF (
  SELECT abbr || '-' || CAST($year AS VARCHAR) AS sheet, CAST($year AS VARCHAR) || '-' || lpad(CAST(num AS VARCHAR), 2, '0') || '-01' AS mon
  FROM (VALUES (1, 'JAN'), (2, 'FEV'), (3, 'MAR'), (4, 'ABR'), (5, 'MAI'), (6, 'JUN'), (7, 'JUL'), (8, 'AGO'), (9, 'SET'), (10, 'OUT'), (11, 'NOV'), (12, 'DEZ')) AS n(num, abbr)
  WHERE num <= $months ORDER BY num
) AS (sheet, mon)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/sp_itbi/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (paid_month, line) AS
  WITH x AS (
    SELECT *, row_number() OVER (ORDER BY A, J, I, R, D, P, L) AS rn FROM '${file}' WITH (format = 'xlsx', sheet = '${sheet}', header = false, range = 'A2:AB')
  )
  SELECT CAST($mon AS DATE) AS paid_month,
         CAST(rn AS INT) AS line,
         lpad(CAST(A AS VARCHAR), 11, '0') AS sql_id,
         try_cast(CAST(J AS VARCHAR) AS DATE) AS sold_on,
         regexp_replace(CAST(H AS VARCHAR), '^[0-9]+\. *', '') AS nature,
         try_cast(CAST(I AS VARCHAR) AS DECIMAL(18, 2)) AS declared_brl,
         try_cast(CAST(K AS VARCHAR) AS DECIMAL(18, 2)) AS reference_brl,
         try_cast(CAST(L AS VARCHAR) AS DOUBLE) AS share_pct,
         try_cast(CAST(N AS VARCHAR) AS DECIMAL(18, 2)) AS taxed_brl,
         regexp_replace(CAST(O AS VARCHAR), '^[0-9]+\. *', '') AS financing,
         try_cast(CAST(P AS VARCHAR) AS DECIMAL(18, 2)) AS financed_brl,
         CAST(B AS VARCHAR) AS street,
         CAST(C AS VARCHAR) AS number,
         CAST(D AS VARCHAR) AS complement,
         CAST(E AS VARCHAR) AS district,
         lpad(CAST(G AS VARCHAR), 8, '0') AS cep,
         try_cast(CAST(T AS VARCHAR) AS DOUBLE) AS land_m2,
         try_cast(CAST(W AS VARCHAR) AS DOUBLE) AS built_m2,
         try_cast(CAST(V AS VARCHAR) AS DOUBLE) AS ideal_fraction,
         try_cast(CAST(X AS VARCHAR) AS INT) AS use_code,
         CAST(Y AS VARCHAR) AS use,
         try_cast(CAST(Z AS VARCHAR) AS INT) AS standard_code,
         trim(CAST(AA AS VARCHAR)) AS standard,
         try_cast(CAST(AB AS VARCHAR) AS INT) AS year_built,
         CAST(Q AS VARCHAR) AS registry,
         CAST(R AS VARCHAR) AS registration,
         now() AS fetched_at
  FROM x WHERE try_cast(CAST(A AS VARCHAR) AS BIGINT) IS NOT NULL;
END FOR;

-- The serving snapshot vent reads: one Parquet file, replaced at once, by CEP
-- and sale day, so a neighbourhood reads few row groups.
LOAD INTO 's3://vent-data/serve/sp_itbi.parquet' REPLACE AS
SELECT *, try_cast(cep AS INT) AS cep_id FROM 's3://vent-data/lake/sp_itbi/' ORDER BY cep_id, sold_on;
