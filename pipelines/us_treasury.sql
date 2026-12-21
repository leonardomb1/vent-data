-- The US Treasury:
--   us_treasury_yields  what its bonds yield each business day since 1990, by time
--                       to maturity, in % a year (merged; revisions replace)
--   us_federal_debt     the federal debt to the cent each business day since 1993
--   us_federal_budget   what the government took in and spent each month since
--                       March 2015, by kind of tax and by purpose, in dollars; the
--                       fiscal year starts in October
-- The files are made first by windmill/fetch/us_treasury.ts. US government work,
-- public domain.

-- The folder of the prepared files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/us_treasury_yields/' WITH (format = 'delta') UPSERT ON (date, months) AS
SELECT CAST(y.date AS DATE) AS date, y.maturity, CAST(y.months AS DOUBLE) AS months, CAST(y.pct AS DOUBLE) AS yield_pct, now() AS fetched_at
FROM (SELECT * FROM '${dir}/yields.csv' WITH (format = 'csv', all_varchar = true)) y;
LOAD INTO 's3://vent-data/serve/us_treasury_yields.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_treasury_yields/' ORDER BY date, months;

LOAD INTO 's3://vent-data/lake/us_federal_debt/' WITH (format = 'delta') REPLACE AS
SELECT CAST(d.record_date AS DATE) AS date,
       CAST(NULLIF(d.tot_pub_debt_out_amt, '') AS DECIMAL(20, 2)) AS total_usd,
       CAST(NULLIF(d.debt_held_public_amt, '') AS DECIMAL(20, 2)) AS held_by_public_usd,
       CAST(NULLIF(d.intragov_hold_amt, '') AS DECIMAL(20, 2)) AS held_by_government_usd, now() AS fetched_at
FROM (SELECT * FROM '${dir}/debt.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) d;
LOAD INTO 's3://vent-data/serve/us_federal_debt.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_federal_debt/' ORDER BY date;

LOAD INTO 's3://vent-data/lake/us_federal_budget/' WITH (format = 'delta') REPLACE AS
SELECT CAST(date_trunc('month', CAST(b.record_date AS DATE)) AS DATE) AS month, CAST(b.record_fiscal_year AS INT) AS fiscal_year,
       CASE WHEN b.sequence_number_cd LIKE '1%' THEN 'receipts' ELSE 'outlays' END AS flow,
       CASE WHEN b.record_type_cd = 'SL' THEN 'Total' ELSE trim(b.classification_desc) END AS category,
       b.record_type_cd = 'SL' AS is_total,
       CAST(b.current_month_rcpt_outly_amt AS DECIMAL(20, 2)) AS usd,
       CAST(NULLIF(b.current_fytd_rcpt_outly_amt, '') AS DECIMAL(20, 2)) AS fiscal_year_to_date_usd, now() AS fetched_at
FROM (SELECT * FROM '${dir}/budget.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) b
WHERE b.current_month_rcpt_outly_amt <> '';
LOAD INTO 's3://vent-data/serve/us_federal_budget.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_federal_budget/' ORDER BY month, flow, category;
