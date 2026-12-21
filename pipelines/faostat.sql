-- FAO, the UN's food agency (FAOSTAT), by country and year:
--   fao_production  crops and livestock since 1961: area, output, yield, animals
--   fao_prices      what farmers were paid since 1991, by year and month
-- `is_group` marks regions and world totals, and China as FAO adds it up
-- (mainland, Hong Kong, Macao and Taiwan), which must not be added to countries.
-- `quality` says whether a figure is official or FAO's estimate. The files are
-- whole, so the tables are replaced; they are downloaded first
-- (windmill/fetch/faostat.ts). FAO, CC BY 4.0, and not to be used to promote a
-- business.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/fao_production.parquet' REPLACE AS
SELECT f."Item" AS product, f."Area" AS country, f."Element" AS measure, CAST(f."Year" AS INT) AS year,
       CAST(f."Value" AS DOUBLE) AS value, f."Unit" AS unit, CASE f."Flag" WHEN 'A' THEN 'official' WHEN 'E' THEN 'estimated' WHEN 'I' THEN 'imputed' WHEN 'X' THEN 'other organisation' ELSE f."Flag" END AS quality,
       CAST(f."Area Code" AS INT) >= 5000 OR f."Area Code" = '351' AS is_group,
       replace(f."Area Code (M49)", '''', '') AS m49, CAST(f."Item Code" AS INT) AS item_code, now() AS fetched_at
FROM (SELECT * FROM '${dir}/production.zip :: Production_Crops_Livestock_E_All_Data_(Normalized).csv' WITH (format = 'csv', all_varchar = true, encoding = 'utf8')) f
WHERE f."Value" <> ''
ORDER BY product, country, measure, year;

LOAD INTO 's3://vent-data/serve/fao_prices.parquet' REPLACE AS
SELECT f."Item" AS product, f."Area" AS country, f."Element" AS measure, CAST(f."Year" AS INT) AS year,
       CASE WHEN f."Months" = 'Annual value' THEN 'year' ELSE f."Months" END AS month,
       CAST(f."Value" AS DOUBLE) AS value, f."Unit" AS unit, CASE f."Flag" WHEN 'A' THEN 'official' WHEN 'E' THEN 'estimated' WHEN 'I' THEN 'imputed' WHEN 'X' THEN 'other organisation' ELSE f."Flag" END AS quality,
       replace(f."Area Code (M49)", '''', '') AS m49, CAST(f."Item Code" AS INT) AS item_code, now() AS fetched_at
FROM (SELECT * FROM '${dir}/prices.zip :: Prices_E_All_Data_(Normalized).csv' WITH (format = 'csv', all_varchar = true, encoding = 'utf8')) f
WHERE f."Value" <> ''
ORDER BY product, country, measure, year, month;
