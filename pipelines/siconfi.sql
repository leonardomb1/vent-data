-- What every Brazilian city and state collects, spends and owes, year by year since
-- 2014, from the yearly accounts (DCA) each sends the Treasury (Siconfi):
--   city_accounts    every line kept, one serving file a year
--   city_finances    one row per city or state and year, the lines people ask for
-- In city_finances revenue is what is left after what is passed on by law
-- (FUNDEB, the cities' share of state taxes), and moves between two arms of the
-- same government are left out of revenue and spending. Own taxes have overdue tax,
-- fines and interest in them, which until 2017 were accounts apart. Spending is what was
-- committed, `spent_brl`, and what was paid, `paid_brl`; the purposes and kinds are
-- committed. `people` is the health ministry's estimate for the year, as the one the
-- Treasury gives is years old. A body that has not reported a year has no row, and what it reports is
-- not audited: a few have lines that are plainly wrong, kept as they came. `doubtful`
-- marks those whose revenue is missing, or under half or over twice their spending. Reais of the year. The
-- accounts are asked first, one body at a time (windmill/fetch/siconfi.ts).
-- Brazilian federal open data.

-- The folder of the prepared files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (year)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/city_accounts/${year}.parquet' REPLACE AS
  SELECT CAST($year AS INT) AS year, CAST(a.id AS INT) AS body_id, CASE WHEN length(a.id) = 7 THEN 'city' ELSE 'state' END AS body_kind,
         coalesce(m.municipality, s.state) AS body, a.uf, a.part, a.stage, a.account_code, a.account, CAST(a.brl AS DOUBLE) AS brl, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) a
  LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON CAST(m.municipality_id AS VARCHAR) = a.id
  LEFT JOIN (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS id, min(state) AS state FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)) s ON s.id = a.id
  WHERE length(a.id) IN (2, 7)
  ORDER BY body_id, part, stage, account_code;
  LOAD INTO 's3://vent-data/lake/city_finances/${year}.parquet' REPLACE AS
  WITH p AS (
    SELECT a.id, CAST(a.people AS BIGINT) AS people, a.part, a.stage, a.account, substr(a.account_code, 1, 12) AS long_code,
           CASE WHEN a.part IN ('revenue', 'balance') THEN substr(a.account_code, 1, 9) ELSE substr(a.account_code, 1, 7) END AS code,
           CASE WHEN a.stage LIKE 'less %' THEN -abs(CAST(a.brl AS DOUBLE)) ELSE CAST(a.brl AS DOUBLE) END AS brl
    FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) a
    WHERE length(a.id) IN (2, 7)
  )
  SELECT CAST($year AS INT) AS year, id, max(people) AS people,
         sum(CASE WHEN part = 'revenue' AND code IN ('RO1.0.0.0', 'RO2.0.0.0') THEN brl END) AS revenue_brl,
         sum(CASE WHEN part = 'revenue' AND (code = 'RO1.1.0.0' OR (CAST($year AS INT) < 2018 AND long_code IN ('RO1.9.1.1.00', 'RO1.9.1.3.00', 'RO1.9.3.1.00'))) THEN brl END) AS own_taxes_brl,
         sum(CASE WHEN part = 'revenue' AND code = 'RO1.7.0.0' THEN brl END) AS transfers_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE 'Despesas%Exceto%' THEN brl END) AS spent_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'paid' AND account LIKE 'Despesas%Exceto%' THEN brl END) AS paid_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '10 - %' THEN brl END) AS health_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '12 - %' THEN brl END) AS education_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '06 - %' THEN brl END) AS policing_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '08 - %' THEN brl END) AS social_care_brl,
         sum(CASE WHEN part = 'spending by purpose' AND stage = 'committed' AND account LIKE '01 - %' THEN brl END) AS legislature_brl,
         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code = 'DO3.1.0' THEN brl WHEN part = 'spending by kind' AND stage = 'committed' AND account LIKE '3.1.91.00%' THEN -brl END) AS payroll_brl,
         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code = 'DO4.4.0' THEN brl WHEN part = 'spending by kind' AND stage = 'committed' AND account LIKE '4.4.91.00%' THEN -brl END) AS investment_brl,
         sum(CASE WHEN part = 'spending by kind' AND stage = 'committed' AND code IN ('DO3.2.0', 'DO4.6.0') THEN brl END) AS debt_service_brl,
         sum(CASE WHEN part = 'balance' AND account LIKE '2._.2.0.0.00.00 - %' THEN brl END) AS loans_brl,
         sum(CASE WHEN part = 'balance' AND account LIKE '1.1.1.0.0.00.00 - %' THEN brl END) AS cash_brl
  FROM p GROUP BY id;
END FOR;

LOAD INTO 's3://vent-data/serve/city_finances.parquet' REPLACE AS
WITH c AS (
  SELECT year, CAST(municipality_id AS VARCHAR) AS id, sum(people) AS people FROM 's3://vent-data/serve/population_ages.parquet' WHERE year >= 2014 GROUP BY year, CAST(municipality_id AS VARCHAR)
),
people AS (SELECT year, id, people FROM c UNION ALL SELECT year, substr(id, 1, 2), sum(people) FROM c GROUP BY year, substr(id, 1, 2))
SELECT f.year, CAST(f.id AS INT) AS body_id, CASE WHEN length(f.id) = 7 THEN 'city' ELSE 'state' END AS body_kind, coalesce(m.municipality, s.state) AS body, coalesce(m.uf, s.uf) AS uf, coalesce(p.people, f.people) AS people,
       f.revenue_brl, f.own_taxes_brl, f.transfers_brl, f.spent_brl, f.paid_brl, f.health_brl, f.education_brl, f.policing_brl, f.social_care_brl, f.legislature_brl,
       f.payroll_brl, f.investment_brl, f.debt_service_brl, f.loans_brl, f.cash_brl,
       coalesce(f.revenue_brl NOT BETWEEN 0.5 * f.spent_brl AND 2 * f.spent_brl, true) AS doubtful, now() AS fetched_at
FROM 's3://vent-data/lake/city_finances/' f
LEFT JOIN people p ON p.year = f.year AND p.id = f.id
LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON CAST(m.municipality_id AS VARCHAR) = f.id
LEFT JOIN (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS id, min(state) AS state, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)) s ON s.id = f.id
ORDER BY body_id, year;
