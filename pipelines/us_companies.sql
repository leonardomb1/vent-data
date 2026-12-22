-- What the companies listed in the US report to the SEC in their accounts, since
-- 2009:
--   us_companies          each company: tickers, industry (SIC), where it is
--   us_company_facts      every figure of their yearly and quarterly reports, one
--                         for each period: some 55 million, one row a figure
--   us_company_concepts   what each accounting concept is (us-gaap, ifrs-full, dei)
--   us_company_accounts   the main lines side by side by company and period:
--                         revenue, profit, assets, debt, cash
-- A figure printed by several filings is kept once, from the latest accounts that
-- have it; `form` says which, and a proxy statement's (DEF 14A) is not checked as
-- accounts are and never used for us_company_accounts, which holds companies that
-- report in dollars. There, a profit over five times the assets, or assets over
-- 10 trillion dollars, is taken for a slip in the filing and left empty. A flow has `start_date` and `end_date`, a balance only
-- `end_date`. Companies choose their concepts: revenue has several names, tried in
-- order for us_company_accounts, and banks may have none. A fourth quarter is
-- rarely reported alone. The files are made first by windmill/fetch/us_companies.ts.
-- US government work, public domain.

-- The folder of the prepared files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/us_company_facts.parquet' REPLACE AS
SELECT CAST(f.cik AS INT) AS cik, f.taxonomy, f.concept, f.unit,
       CAST(NULLIF(f.start, '') AS DATE) AS start_date, CAST(f."end" AS DATE) AS end_date, CAST(f.value AS DOUBLE) AS value,
       f.frame, f.form, CAST(f.filed AS DATE) AS filed_on, f.filing, now() AS fetched_at
FROM (SELECT * FROM '${dir}/facts.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) f
ORDER BY cik, concept, unit, end_date;

LOAD INTO 's3://vent-data/serve/us_company_concepts.parquet' REPLACE AS
SELECT c.taxonomy, c.concept, NULLIF(c.label, '') AS label, now() AS fetched_at
FROM (SELECT * FROM '${dir}/concepts.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) c
ORDER BY concept, taxonomy;

LOAD INTO 's3://vent-data/serve/us_companies.parquet' REPLACE AS
WITH t AS (
  SELECT CAST(cik AS INT) AS cik, max(name) AS name, string_agg(ticker, ', ' ORDER BY length(ticker), ticker) AS tickers, max(NULLIF(exchange, '')) AS exchange
  FROM (SELECT * FROM '${dir}/tickers.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) x
  GROUP BY CAST(cik AS INT)
),
s AS (
  SELECT CAST(cik AS INT) AS cik, NULLIF(sic, '') AS sic, NULLIF(countryba, '') AS country, NULLIF(stprba, '') AS state, NULLIF(cityba, '') AS city,
         NULLIF(countryinc, '') AS incorporated_in, NULLIF(fye, '') AS fiscal_year_ends
  FROM (SELECT 0 AS age, * FROM '${dir}/set_0.zip :: sub.txt' WITH (format = 'csv', delimiter = '\t', all_varchar = true) UNION ALL SELECT 1 AS age, * FROM '${dir}/set_1.zip :: sub.txt' WITH (format = 'csv', delimiter = '\t', all_varchar = true) UNION ALL SELECT 2 AS age, * FROM '${dir}/set_2.zip :: sub.txt' WITH (format = 'csv', delimiter = '\t', all_varchar = true) UNION ALL SELECT 3 AS age, * FROM '${dir}/set_3.zip :: sub.txt' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) y
  QUALIFY row_number() OVER (PARTITION BY cik ORDER BY age, filed DESC) = 1
)
SELECT CAST(n.cik AS INT) AS cik, COALESCE(t.name, n.name) AS company, t.tickers, t.exchange, s.sic, s.city, s.state, s.country, s.incorporated_in, s.fiscal_year_ends,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/names.csv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) n
LEFT JOIN t ON t.cik = CAST(n.cik AS INT)
LEFT JOIN s ON s.cik = CAST(n.cik AS INT)
ORDER BY cik;

LOAD INTO 's3://vent-data/serve/us_company_accounts.parquet' REPLACE AS
WITH f AS (
  SELECT cik, frame, concept, value, end_date, filed_on,
         CASE WHEN regexp_matches(frame, '^CY[0-9]{4}$') THEN 'year' WHEN frame LIKE '%I' THEN 'balance' ELSE 'quarter' END AS kind
  FROM 's3://vent-data/serve/us_company_facts.parquet'
  WHERE form NOT LIKE '% 14A' AND unit IN ('USD', 'USD/shares') AND taxonomy IN ('us-gaap', 'ifrs-full') AND concept IN (
    'RevenueFromContractWithCustomerExcludingAssessedTax', 'RevenueFromContractWithCustomerIncludingAssessedTax', 'Revenues', 'SalesRevenueNet', 'Revenue',
    'OperatingIncomeLoss', 'NetIncomeLoss', 'ProfitLoss', 'EarningsPerShareDiluted', 'DilutedEarningsLossPerShare', 'NetCashProvidedByUsedInOperatingActivities',
    'CashFlowsFromUsedInOperatingActivities', 'PaymentsToAcquirePropertyPlantAndEquipment', 'ResearchAndDevelopmentExpense',
    'Assets', 'Liabilities', 'StockholdersEquity', 'Equity', 'CashAndCashEquivalentsAtCarryingValue', 'CashAndCashEquivalents', 'LongTermDebt', 'LongTermDebtNoncurrent')
),
flows AS (
  SELECT cik, kind AS period, frame, max(end_date) AS end_date, max(filed_on) AS filed_on,
         COALESCE(max(CASE WHEN concept = 'Revenues' THEN value END), max(CASE WHEN concept = 'RevenueFromContractWithCustomerExcludingAssessedTax' THEN value END),
                  max(CASE WHEN concept = 'RevenueFromContractWithCustomerIncludingAssessedTax' THEN value END), max(CASE WHEN concept = 'SalesRevenueNet' THEN value END),
                  max(CASE WHEN concept = 'Revenue' THEN value END)) AS revenue_usd,
         max(CASE WHEN concept = 'OperatingIncomeLoss' THEN value END) AS operating_income_usd,
         COALESCE(max(CASE WHEN concept = 'NetIncomeLoss' THEN value END), max(CASE WHEN concept = 'ProfitLoss' THEN value END)) AS net_income_usd,
         COALESCE(max(CASE WHEN concept = 'EarningsPerShareDiluted' THEN value END), max(CASE WHEN concept = 'DilutedEarningsLossPerShare' THEN value END)) AS diluted_eps_usd,
         COALESCE(max(CASE WHEN concept = 'NetCashProvidedByUsedInOperatingActivities' THEN value END), max(CASE WHEN concept = 'CashFlowsFromUsedInOperatingActivities' THEN value END)) AS operating_cash_flow_usd,
         max(CASE WHEN concept = 'PaymentsToAcquirePropertyPlantAndEquipment' THEN value END) AS capital_spending_usd,
         max(CASE WHEN concept = 'ResearchAndDevelopmentExpense' THEN value END) AS research_usd
  FROM f WHERE kind <> 'balance'
  GROUP BY cik, kind, frame
),
balances AS (
  SELECT cik, end_date,
         max(CASE WHEN concept = 'Assets' THEN value END) AS assets_usd, max(CASE WHEN concept = 'Liabilities' THEN value END) AS liabilities_usd,
         COALESCE(max(CASE WHEN concept = 'StockholdersEquity' THEN value END), max(CASE WHEN concept = 'Equity' THEN value END)) AS equity_usd,
         COALESCE(max(CASE WHEN concept = 'CashAndCashEquivalentsAtCarryingValue' THEN value END), max(CASE WHEN concept = 'CashAndCashEquivalents' THEN value END)) AS cash_usd,
         COALESCE(max(CASE WHEN concept = 'LongTermDebt' THEN value END), max(CASE WHEN concept = 'LongTermDebtNoncurrent' THEN value END)) AS long_term_debt_usd
  FROM f WHERE kind = 'balance'
  GROUP BY cik, end_date
)
SELECT l.cik, l.period, l.frame, l.end_date, l.filed_on, l.revenue_usd, l.operating_income_usd,
       CASE WHEN abs(l.net_income_usd) > 1e9 AND abs(l.net_income_usd) > 5 * b.assets_usd THEN NULL ELSE l.net_income_usd END AS net_income_usd, l.diluted_eps_usd, l.operating_cash_flow_usd,
       l.capital_spending_usd, l.research_usd, CASE WHEN b.assets_usd < 1e13 THEN b.assets_usd END AS assets_usd, b.liabilities_usd, b.equity_usd, b.cash_usd, b.long_term_debt_usd, now() AS fetched_at
FROM flows l LEFT JOIN balances b ON b.cik = l.cik AND b.end_date = l.end_date
ORDER BY cik, period, end_date;
