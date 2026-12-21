-- USDA's Production, Supply and Distribution (PSD): for each farm commodity,
-- country and marketing year, area, yield, output, trade, use and stocks, since
-- 1960, with USDA's forecast for the year ahead. The file is whole and holds the
-- latest figure only, so the table is replaced. It is downloaded first
-- (windmill/fetch/usda_psd.ts). A marketing year is not the calendar year and
-- starts in another month for each crop and country; `updated` is the month USDA
-- last changed the row. US government work, public domain.

-- The folder of the downloaded file.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/usda_psd/' WITH (format = 'delta') REPLACE AS
SELECT trim(p.Commodity_Description) AS commodity,
       trim(p.Country_Name) AS country,
       p.Country_Code AS country_code,
       CAST(p.Market_Year AS INT) AS market_year,
       trim(p.Attribute_Description) AS measure,
       CAST(p.Value AS DOUBLE) AS value,
       translate(p.Unit_Description, '()', '') AS unit,
       CASE WHEN CAST(p.Month AS INT) BETWEEN 1 AND 12 THEN make_date(CAST(p.Calendar_Year AS INT), CAST(p.Month AS INT), 1) END AS updated,
       p.Commodity_Code AS commodity_code,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/psd.zip :: psd_alldata.csv' WITH (format = 'csv', all_varchar = true)) p;

LOAD INTO 's3://vent-data/serve/usda_psd.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/usda_psd/' ORDER BY commodity, country, market_year, measure;
