-- Central Bank ESTBAN: what each bank's branches in each municipality hold at
-- the end of a month: home and real-estate loans outstanding (account 169), all
-- loans (160) and savings deposits (420), in reais. Merged by month,
-- municipality and bank. A loan counts where its branch is, not where the
-- property is. The file has two title lines and two layouts (66 columns to
-- 2022, 54 since), so each line is read whole and its fields picked by its own
-- width; a bank whose branches sent nothing has null balances. Published about
-- three months after the month's end; July 2023 came out with every balance
-- blank, and is missing. Data from the Banco Central do Brasil.

-- First month to fetch, YYYY-MM-01; empty refetches the last seven months.
PARAM since STRING DEFAULT '';

FOR EACH ROW OF (
  WITH m AS (
    SELECT range AS k, coalesce(try_cast($since AS DATE), CAST(date_trunc('month', current_date) - INTERVAL 8 MONTH AS DATE)) AS d0
    FROM range(400)
  ), d AS (SELECT CAST(d0 + INTERVAL (k) MONTH AS DATE) AS month FROM m)
  SELECT strftime(month, '%Y%m') AS ym,
         strftime(month, '%Y%m') || CASE WHEN month >= DATE '2022-12-01' THEN '_ESTBAN.csv.zip' ELSE '_ESTBAN.ZIP' END AS file
  FROM d WHERE month < date_trunc('month', current_date) - INTERVAL 2 MONTH
) AS (ym, file)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/estban_real_estate/' WITH (format = 'delta', table_properties = 'delta.enableDeletionVectors=true') UPSERT ON (month, municipality_id, bank_cnpj) AS
  WITH l AS (
    SELECT decode(rec, 'latin1') AS s
    FROM lines('https://www.bcb.gov.br/content/estatisticas/estatistica_bancaria_estban/municipio/${file} :: ${ym}_ESTBAN.CSV')
  ), r AS (
    SELECT s, split_part(s, ';', 55) <> '' OR split_part(s, ';', 66) <> '' AS wide
    FROM l WHERE regexp_matches(s, '^[0-9]{6};')
  ), f AS (
    SELECT s,
           CASE WHEN wide THEN split_part(s, ';', 66) ELSE split_part(s, ';', 54) END AS ibge,
           CASE WHEN wide THEN split_part(s, ';', 30) ELSE split_part(s, ';', 24) END AS housing,
           CASE WHEN wide THEN split_part(s, ';', 22) ELSE split_part(s, ';', 19) END AS credit,
           CASE WHEN wide THEN split_part(s, ';', 43) ELSE split_part(s, ';', 35) END AS savings
    FROM r
  )
  SELECT CAST(strptime($ym || '01', '%Y%m%d') AS DATE) AS month,
         CAST(trim(ibge) AS INT) AS municipality_id,
         split_part(s, ';', 2) AS uf,
         trim(split_part(s, ';', 5)) AS bank_cnpj,
         trim(split_part(s, ';', 6)) AS bank,
         CAST(nullif(trim(split_part(s, ';', 8)), '') AS INT) AS branches,
         CAST(nullif(trim(housing), '') AS DECIMAL(20, 2)) AS housing_loans_brl,
         CAST(nullif(trim(credit), '') AS DECIMAL(20, 2)) AS loans_brl,
         CAST(nullif(trim(savings), '') AS DECIMAL(20, 2)) AS savings_brl,
         now() AS fetched_at
  FROM f WHERE trim(ibge) <> ''
  QUALIFY row_number() OVER (PARTITION BY trim(ibge), split_part(s, ';', 5) ORDER BY housing DESC) = 1;
END FOR;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/estban_real_estate.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/estban_real_estate/' ORDER BY municipality_id, month;
