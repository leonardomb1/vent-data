-- FEMA: every disaster the US declared since 1953 and the counties it covered:
-- storms, floods, fires, the pandemic. One row a county and declaration. The file
-- is whole, so the table is replaced. OpenFEMA; US government work, public domain
-- (FEMA does not endorse this service).

LOAD INTO 's3://vent-data/lake/us_disasters/' WITH (format = 'delta') REPLACE AS
SELECT CAST(d."disasterNumber" AS INT) AS disaster, d."state" AS state, d."designatedArea" AS area,
       CASE WHEN d."fipsCountyCode" <> '000' THEN d."fipsStateCode" || d."fipsCountyCode" END AS fips,
       CASE d."declarationType" WHEN 'DR' THEN 'major disaster' WHEN 'EM' THEN 'emergency' WHEN 'FM' THEN 'fire' WHEN 'FS' THEN 'fire' ELSE d."declarationType" END AS declaration,
       d."incidentType" AS incident, d."declarationTitle" AS title,
       CAST(substr(d."declarationDate", 1, 10) AS DATE) AS declared_on,
       TRY_CAST(substr(d."incidentBeginDate", 1, 10) AS DATE) AS began_on, TRY_CAST(substr(d."incidentEndDate", 1, 10) AS DATE) AS ended_on,
       d."iaProgramDeclared" = '1' AS help_to_people, d."paProgramDeclared" = '1' AS help_to_governments, now() AS fetched_at
FROM (SELECT * FROM 'https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries.csv' WITH (format = 'csv', all_varchar = true)) d;
LOAD INTO 's3://vent-data/serve/us_disasters.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_disasters/' ORDER BY declared_on, disaster, state, area;
