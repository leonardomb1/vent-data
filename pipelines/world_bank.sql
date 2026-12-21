-- The World Bank's World Development Indicators: some 1,500 measures of every
-- country and region by year since 1960 (economy, people, health, education,
-- energy, environment):
--   wdi_series     what each indicator measures, its source and licence
--   wdi_countries  each country's region and income group; regions have neither
--   wdi_data       the values
-- Only indicators under CC BY 4.0 are kept, all but SIPRI's six on arms and
-- soldiers. The file is whole, so the tables are replaced; it is downloaded first
-- (windmill/fetch/world_bank.ts). It has a column a year: the load stops when a new
-- one comes, until it is listed here.

-- The folder of the downloaded file.
PARAM dir STRING;

LET last_year = (SELECT max(split_part(trim(l.rec, chr(13)), ',', -1)) FROM lines('${dir}/wdi.zip :: WDICSV.csv') l WHERE l.n = 1);

LOAD INTO 's3://vent-data/serve/wdi_series.parquet' REPLACE AS
SELECT s."Series Code" AS indicator_id, s."Indicator Name" AS name, s."Topic" AS topic, s."Unit of measure" AS unit, s."Long definition" AS definition,
       s."Aggregation method" AS aggregation, s."Source" AS source, s."License Type" AS licence, now() AS fetched_at
FROM (SELECT * FROM '${dir}/wdi.zip :: WDISeries.csv' WITH (format = 'csv', all_varchar = true)) s
WHERE s."License Type" = 'CC BY-4.0' AND CAST(CASE WHEN $last_year = '2025' THEN '1' ELSE 'the file now reaches ' || $last_year || ', list its column' END AS INT) = 1
ORDER BY indicator_id;

LOAD INTO 's3://vent-data/serve/wdi_countries.parquet' REPLACE AS
SELECT c."Country Code" AS iso3, c."2-alpha code" AS iso2, c."Short Name" AS country, NULLIF(c."Region", '') AS region, NULLIF(c."Income Group", '') AS income_group,
       NULLIF(c."Currency Unit", '') AS currency, COALESCE(c."Region", '') = '' AS is_group, now() AS fetched_at
FROM (SELECT * FROM '${dir}/wdi.zip :: WDICountry.csv' WITH (format = 'csv', all_varchar = true)) c
ORDER BY iso3;

LOAD INTO 's3://vent-data/serve/wdi_data.parquet' REPLACE AS
SELECT u.column4 AS indicator_id, u.column2 AS iso3, CAST(u.year AS INT) AS year, CAST(u.value AS DOUBLE) AS value, now() AS fetched_at
FROM (SELECT * FROM '${dir}/wdi.zip :: WDICSV.csv' WITH (format = 'csv', header = false, all_varchar = true)) w
UNPIVOT (value FOR year IN (column5 AS '1960', column6 AS '1961', column7 AS '1962', column8 AS '1963', column9 AS '1964', column10 AS '1965', column11 AS '1966', column12 AS '1967', column13 AS '1968', column14 AS '1969', column15 AS '1970', column16 AS '1971', column17 AS '1972', column18 AS '1973', column19 AS '1974', column20 AS '1975', column21 AS '1976', column22 AS '1977', column23 AS '1978', column24 AS '1979', column25 AS '1980', column26 AS '1981', column27 AS '1982', column28 AS '1983', column29 AS '1984', column30 AS '1985', column31 AS '1986', column32 AS '1987', column33 AS '1988', column34 AS '1989', column35 AS '1990', column36 AS '1991', column37 AS '1992', column38 AS '1993', column39 AS '1994', column40 AS '1995', column41 AS '1996', column42 AS '1997', column43 AS '1998', column44 AS '1999', column45 AS '2000', column46 AS '2001', column47 AS '2002', column48 AS '2003', column49 AS '2004', column50 AS '2005', column51 AS '2006', column52 AS '2007', column53 AS '2008', column54 AS '2009', column55 AS '2010', column56 AS '2011', column57 AS '2012', column58 AS '2013', column59 AS '2014', column60 AS '2015', column61 AS '2016', column62 AS '2017', column63 AS '2018', column64 AS '2019', column65 AS '2020', column66 AS '2021', column67 AS '2022', column68 AS '2023', column69 AS '2024', column70 AS '2025')) AS u
WHERE u.column4 <> 'Indicator Code' AND trim(u.value) <> ''
  AND u.column4 IN (SELECT indicator_id FROM 's3://vent-data/serve/wdi_series.parquet')
ORDER BY indicator_id, iso3, year;
