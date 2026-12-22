-- Brazil's main economic indicators from IBGE, each series whole from its start:
-- prices, unemployment, informal work, pay, shops, services, industry and GDP, some
-- by state too: ibge_indicators, one row a series, area and period. `date` is the
-- first day of the month or quarter; a three-month average is dated by its last
-- month. IBGE revises past values, so all are fetched again. IBGE's SIDRA (tables
-- 1737, 1736, 6381, 8513, 6390, 4099, 8529, 5436, 8880, 8688, 8888, 5932, 1621 and
-- 1846). Brazilian federal open data.

FOR EACH ROW OF (SELECT * FROM (VALUES
  ('ipca_index', 'Consumer prices, IPCA: index (December 1993 = 100)', 'index', 'month', 't/1737/n1/all/v/2266/p/all'),
  ('ipca_month', 'Consumer prices, IPCA: change in the month', '%', 'month', 't/1737/n1/all/v/63/p/all'),
  ('ipca_12_months', 'Consumer prices, IPCA: change in 12 months', '%', 'month', 't/1737/n1/all/v/2265/p/all'),
  ('inpc_month', 'Consumer prices of lower-income families, INPC: change in the month', '%', 'month', 't/1736/n1/all/v/44/p/all'),
  ('inpc_12_months', 'Consumer prices of lower-income families, INPC: change in 12 months', '%', 'month', 't/1736/n1/all/v/2292/p/all'),
  ('unemployment', 'Unemployment rate, average of three months ending in this one', '%', 'three months', 't/6381/n1/all/v/4099/p/all'),
  ('informality', 'Workers without formal ties, average of three months ending in this one', '%', 'three months', 't/8513/n1/all/v/12466/p/all'),
  ('real_income', 'Average monthly pay from all jobs in prices of the latest quarter, average of three months ending in this one', 'BRL', 'three months', 't/6390/n1/all/v/5933/p/all'),
  ('unemployment_state', 'Unemployment rate by state', '%', 'quarter', 't/4099/n3/all/v/4099/p/all'),
  ('informality_state', 'Workers without formal ties by state', '%', 'quarter', 't/8529/n3/all/v/12466/p/all'),
  ('real_income_state', 'Average monthly pay from all jobs by state in prices of the latest quarter', 'BRL', 'quarter', 't/5436/n3/all/v/5933/p/all/c2/6794'),
  ('retail_volume', 'Retail sales volume, seasonally adjusted (2022 = 100)', 'index', 'month', 't/8880/n1/all/v/7170/p/all/c11046/56734'),
  ('retail_volume_state', 'Retail sales volume by state, seasonally adjusted (2022 = 100)', 'index', 'month', 't/8880/n3/all/v/7170/p/all/c11046/56734'),
  ('services_volume', 'Services volume, seasonally adjusted (2022 = 100)', 'index', 'month', 't/8688/n1/all/v/7168/p/all/c11046/56726/c12355/107071'),
  ('industry_output', 'Industrial output, seasonally adjusted (2022 = 100)', 'index', 'month', 't/8888/n1/all/v/12607/p/all/c544/129314'),
  ('industry_output_state', 'Industrial output by state, seasonally adjusted (2022 = 100)', 'index', 'month', 't/8888/n3/all/v/12607/p/all/c544/129314'),
  ('gdp_growth_quarter', 'GDP: change from the quarter before, seasonally adjusted', '%', 'quarter', 't/5932/n1/all/v/6564/p/all/c11255/90707'),
  ('gdp_growth_year_ago', 'GDP: change from the same quarter a year before', '%', 'quarter', 't/5932/n1/all/v/6561/p/all/c11255/90707'),
  ('gdp_growth_4_quarters', 'GDP: change in four quarters', '%', 'quarter', 't/5932/n1/all/v/6562/p/all/c11255/90707'),
  ('gdp_volume', 'GDP: volume, seasonally adjusted (1995 = 100)', 'index', 'quarter', 't/1621/n1/all/v/584/p/all/c11255/90707'),
  ('gdp', 'GDP at current prices: total', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/90707'),
  ('gdp_farming', 'GDP at current prices: farming', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/90687'),
  ('gdp_industry', 'GDP at current prices: industry', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/90691'),
  ('gdp_services', 'GDP at current prices: services', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/90696'),
  ('gdp_household_spending', 'GDP at current prices: what households spend', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/93404'),
  ('gdp_government_spending', 'GDP at current prices: what the government spends', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/93405'),
  ('gdp_investment', 'GDP at current prices: fixed investment', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/93406'),
  ('gdp_exports', 'GDP at current prices: exports', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/93407'),
  ('gdp_imports', 'GDP at current prices: imports', 'BRL million', 'quarter', 't/1846/n1/all/v/585/p/all/c11255/93408')
) AS s(id, title, unit, frequency, query)) AS (id, title, unit, frequency, query)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/ibge_indicators/${id}.parquet' REPLACE AS
  SELECT $id AS indicator, $title AS title, CASE WHEN "NC" = '1' THEN 'BR' ELSE m.uf END AS area,
         CASE WHEN $frequency = 'quarter' THEN make_date(CAST(substr("D3C", 1, 4) AS INT), CAST(substr("D3C", 5, 2) AS INT) * 3 - 2, 1)
              ELSE make_date(CAST(substr("D3C", 1, 4) AS INT), CAST(substr("D3C", 5, 2) AS INT), 1) END AS date,
         try_cast("V" AS DOUBLE) AS value, $unit AS unit, $frequency AS frequency, now() AS fetched_at
  FROM (SELECT * FROM 'https://apisidra.ibge.gov.br/values/${query}?formato=json' WITH (format = 'json')) x
  LEFT JOIN (SELECT CAST(min(municipality_id) / 100000 AS INT) AS code, uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY uf) m ON CAST(m.code AS VARCHAR) = x."D1C"
  WHERE try_cast("V" AS DOUBLE) IS NOT NULL AND "NC" IN ('1', '3');
END FOR;

LOAD INTO 's3://vent-data/serve/ibge_indicators.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ibge_indicators/' ORDER BY indicator, area, date;
