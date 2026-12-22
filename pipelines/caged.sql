-- Formal jobs in Brazil month by month since 2020: hires and dismissals that
-- employers declare to the labour ministry (Novo CAGED), counted, never one by one:
--   jobs_city         by city and section of the economy
--   jobs_activity     by state and activity (CNAE, 7 digits)
--   jobs_occupation   by state and occupation (CBO, 6 digits)
-- `balance` is hires less dismissals: the change in jobs, not how many there are.
-- `hire_pay_brl` is the average monthly pay of those hired, in reais of the month,
-- over `paid_hires`: as the ministry does, it leaves out on-call work and pay under
-- 0.3 or over 150 minimum wages. Each month also brings moves of earlier months,
-- declared late or struck out, so a month settles over the year after it; the
-- counts here follow the date of the move with every correction so far. A few
-- moves name no city, or no state either: their rows have none. Civil servants and
-- informal work are not in CAGED. The files are downloaded and unpacked
-- first (windmill/fetch/caged.ts). Brazilian federal open data.

-- The folder of the prepared files and their months, comma-separated.
PARAM dir STRING;
PARAM months STRING;

FOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/caged/${ym}.parquet' REPLACE AS
  WITH wages (year, wage) AS (VALUES ('2020', 1045.0), ('2021', 1100.0), ('2022', 1212.0), ('2023', 1320.0), ('2024', 1412.0), ('2025', 1518.0), ('2026', 1621.0)),
  a AS (
    SELECT 1 AS way, "competênciamov" AS month, "uf" AS state, "município" AS city, "seção" AS section, "subclasse" AS activity, "cbo2002ocupação" AS occupation, "saldomovimentação" AS move, "indtrabintermitente" AS on_call, "salário" AS pay
    FROM (SELECT * FROM '${dir}/${ym}MOV.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    UNION ALL
    SELECT 1, "competênciamov", "uf", "município", "seção", "subclasse", "cbo2002ocupação", "saldomovimentação", "indtrabintermitente", "salário"
    FROM (SELECT * FROM '${dir}/${ym}FOR.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    UNION ALL
    SELECT -1, "competênciamov", "uf", "município", "seção", "subclasse", "cbo2002ocupação", "saldomovimentação", "indtrabintermitente", "salário"
    FROM (SELECT * FROM '${dir}/${ym}EXC.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
  ),
  p AS (
    SELECT a.way, a.month, a.state, a.city, a.section, a.activity, a.occupation, a.move, try_cast(replace(a.pay, ',', '.') AS DOUBLE) AS pay, a.on_call, w.wage
    FROM a LEFT JOIN wages w ON w.year = CASE WHEN substr(a.month, 1, 4) > '2026' THEN '2026' ELSE substr(a.month, 1, 4) END
  )
  SELECT $ym AS declared, month, state, city, section, activity, occupation,
         sum(CASE WHEN move = '1' THEN way ELSE 0 END) AS hires, sum(CASE WHEN move = '-1' THEN way ELSE 0 END) AS dismissals,
         sum(CASE WHEN move = '1' AND on_call <> '1' AND pay BETWEEN 0.3 * wage AND 150 * wage THEN way ELSE 0 END) AS paid_hires,
         sum(CASE WHEN move = '1' AND on_call <> '1' AND pay BETWEEN 0.3 * wage AND 150 * wage THEN way * pay ELSE 0 END) AS pay_total
  FROM p
  GROUP BY month, state, city, section, activity, occupation;
END FOR;

LOAD INTO 's3://vent-data/serve/jobs_city.parquet' REPLACE AS
WITH sections (section, sector) AS (
  VALUES ('A', 'Farming, forestry and fishing'), ('B', 'Mining'), ('C', 'Manufacturing'), ('D', 'Electricity and gas'), ('E', 'Water, sewage and waste'), ('F', 'Construction'),
         ('G', 'Trade and vehicle repair'), ('H', 'Transport, storage and mail'), ('I', 'Hotels and restaurants'), ('J', 'Information and communication'), ('K', 'Finance and insurance'),
         ('L', 'Real estate'), ('M', 'Professional and technical services'), ('N', 'Administrative and support services'), ('O', 'Government'), ('P', 'Education'), ('Q', 'Health and social care'),
         ('R', 'Arts, culture and sport'), ('S', 'Other services'), ('T', 'Household work'), ('U', 'International bodies'), ('Z', 'Not stated')
),
states AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),
g AS (
  SELECT month, state, city, section, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total
  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, city, section
)
SELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, m.municipality_id, m.municipality, coalesce(m.uf, t.uf) AS uf, g.section, s.sector,
       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at
FROM g LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = CASE WHEN g.city LIKE '53%' THEN '530010' ELSE g.city END
LEFT JOIN sections s ON s.section = g.section LEFT JOIN states t ON t.code = g.state
ORDER BY municipality_id, section, month;

LOAD INTO 's3://vent-data/serve/jobs_activity.parquet' REPLACE AS
WITH states AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),
names AS (SELECT lpad(CAST("Código" AS VARCHAR), 7, '0') AS code, "Descrição" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'subclasse')) x),
g AS (
  SELECT month, state, section, lpad(activity, 7, '0') AS activity, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total
  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, section, lpad(activity, 7, '0')
)
SELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, s.uf, g.section, g.activity AS activity_code, n.name AS activity,
       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at
FROM g LEFT JOIN states s ON s.code = g.state LEFT JOIN names n ON n.code = g.activity
ORDER BY activity_code, uf, month;

LOAD INTO 's3://vent-data/serve/jobs_occupation.parquet' REPLACE AS
WITH states AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),
names AS (SELECT lpad(CAST("Código" AS VARCHAR), 6, '0') AS code, "Descrição" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'cbo2002ocupação')) x),
g AS (
  SELECT month, state, lpad(occupation, 6, '0') AS occupation, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total
  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, lpad(occupation, 6, '0')
)
SELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, s.uf, g.occupation AS occupation_code, n.name AS occupation,
       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at
FROM g LEFT JOIN states s ON s.code = g.state LEFT JOIN names n ON n.code = g.occupation
ORDER BY occupation_code, uf, month;
