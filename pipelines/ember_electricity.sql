-- Ember's monthly electricity by country and source: energy generated, its share
-- and its emissions, for some 90 countries and the regions they add up to.
-- `aggregate` marks sources that sum others (fossil, clean, renewables, total
-- generation) and demand, which must not be added to the rest. The file is whole,
-- so the table is replaced. Ember, CC BY 4.0.

LOAD INTO 's3://vent-data/lake/ember_electricity/' WITH (format = 'delta') REPLACE AS
SELECT e."Area" AS area,
       NULLIF(e."ISO 3 code", '') AS iso3,
       CASE WHEN e."Area type" = 'Region' THEN 'region' ELSE 'country' END AS area_type,
       CAST(e."Date" AS DATE) AS month,
       e."Electricity source" AS source,
       lower(e."Is aggregated source") = 'true' AS aggregate,
       CAST(NULLIF(e."Generation (TWh)", '') AS DOUBLE) AS twh,
       CAST(NULLIF(e."Share of generation (%)", '') AS DOUBLE) AS share_pct,
       CAST(NULLIF(e."Emissions (MtCO2e)", '') AS DOUBLE) AS emissions_mtco2e,
       CAST(NULLIF(e."Emissions intensity (gCO2e/kWh)", '') AS DOUBLE) AS intensity_gco2e_kwh,
       NULLIF(e."Continent", '') AS continent,
       now() AS fetched_at
FROM (SELECT * FROM 'https://files.ember-energy.org/public-downloads/generation/outputs/release_generation_monthly_global.csv' WITH (format = 'csv', all_varchar = true)) e;

LOAD INTO 's3://vent-data/serve/ember_electricity.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ember_electricity/' ORDER BY area, source, month;
