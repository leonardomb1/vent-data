-- Each Brazilian municipality's economy and population by year, from 2002: GDP
-- at current prices, the taxes in it, and the value added by farming, industry,
-- services (government apart) and government, in reais; and the people living
-- there, IBGE's estimate or the 2022 census count. `gdp_per_capita_brl` is null
-- in a year without a population (2007, 2010 and 2023). GDP comes out about two
-- years late, so the last years have the population alone, and IBGE has not
-- given the parts of GDP for 2022 and 2023. IBGE revises past
-- years: each is fetched again and replaced. Data from IBGE's SIDRA (tables
-- 5938, 6579 and 4709).

-- First year to fetch; IBGE revises the last ones.
PARAM from_year INT DEFAULT 2018;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS year FROM RANGE($from_year, 2024)) AS (year)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/municipal_gdp/' WITH (format = 'delta') UPSERT ON (municipality_id, year) AS
  SELECT CAST("D1C" AS INT) AS municipality_id,
         CAST("D3C" AS INT) AS year,
         max(CASE WHEN "D2C" = '37' THEN try_cast("V" AS BIGINT) END) * 1000 AS gdp_brl,
         max(CASE WHEN "D2C" = '543' THEN try_cast("V" AS BIGINT) END) * 1000 AS taxes_brl,
         max(CASE WHEN "D2C" = '513' THEN try_cast("V" AS BIGINT) END) * 1000 AS farming_brl,
         max(CASE WHEN "D2C" = '517' THEN try_cast("V" AS BIGINT) END) * 1000 AS industry_brl,
         max(CASE WHEN "D2C" = '6575' THEN try_cast("V" AS BIGINT) END) * 1000 AS services_brl,
         max(CASE WHEN "D2C" = '525' THEN try_cast("V" AS BIGINT) END) * 1000 AS government_brl,
         now() AS fetched_at
  FROM 'https://apisidra.ibge.gov.br/values/t/5938/n6/all/v/37,543,513,517,6575,525/p/${year}?formato=json' WITH (format = 'json')
  WHERE "NC" = '6'
  GROUP BY "D1C", "D3C";
END FOR;

LOAD INTO 's3://vent-data/lake/municipal_population/' WITH (format = 'delta') REPLACE AS
SELECT CAST("D1C" AS INT) AS municipality_id, CAST("D3C" AS INT) AS year, try_cast("V" AS BIGINT) AS population, 'estimate' AS source, now() AS fetched_at
FROM 'https://apisidra.ibge.gov.br/values/t/6579/n6/all/v/9324/p/2002-2014?formato=json' WITH (format = 'json')
WHERE "NC" = '6' AND try_cast("V" AS BIGINT) IS NOT NULL
UNION ALL
SELECT CAST("D1C" AS INT) , CAST("D3C" AS INT) , try_cast("V" AS BIGINT) , 'estimate', now() 
FROM 'https://apisidra.ibge.gov.br/values/t/6579/n6/all/v/9324/p/last%2010?formato=json' WITH (format = 'json')
WHERE "NC" = '6' AND try_cast("V" AS BIGINT) IS NOT NULL
UNION ALL
SELECT CAST("D1C" AS INT), CAST("D3C" AS INT), try_cast("V" AS BIGINT), 'census', now()
FROM 'https://apisidra.ibge.gov.br/values/t/4709/n6/all/v/93/p/2022?formato=json' WITH (format = 'json')
WHERE "NC" = '6' AND try_cast("V" AS BIGINT) IS NOT NULL;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/municipal_economy.parquet' REPLACE AS
SELECT COALESCE(g.municipality_id, p.municipality_id) AS municipality_id,
       m.municipality, m.uf,
       COALESCE(g.year, p.year) AS year,
       p.population,
       p.source AS population_source,
       g.gdp_brl,
       round(CAST(g.gdp_brl AS DOUBLE) / p.population, 2) AS gdp_per_capita_brl,
       g.taxes_brl, g.farming_brl, g.industry_brl, g.services_brl, g.government_brl,
       COALESCE(g.fetched_at, p.fetched_at) AS fetched_at
FROM 's3://vent-data/lake/municipal_gdp/' g
FULL JOIN 's3://vent-data/lake/municipal_population/' p ON p.municipality_id = g.municipality_id AND p.year = g.year
LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = COALESCE(g.municipality_id, p.municipality_id)
ORDER BY municipality_id, year;
