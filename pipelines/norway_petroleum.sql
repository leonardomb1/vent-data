-- Norway's oil and gas, field by field, and the water behind its power plants:
--   norway_oil_production  each field's oil, gas, NGL and condensate sold a month,
--                          and the water that came up, since 1971
--   norway_oil_fields      each field: operator, status, what it held and what is left
--   norway_oil_owners      who owns how much of each field today
--   norway_oil_wells       every exploration well: where, when, by whom, what it found
--   norway_reservoirs      how full the reservoirs are, week by week since 1995, by
--                          power price area and in all Norway
-- Oil, NGL and condensate in millions of m3, gas in billions of m3; oil
-- equivalents add them up. All are replaced whole. Downloaded first (windmill/
-- fetch/norway_petroleum.ts). NLOD, Norwegian Offshore Directorate and NVE.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/norway_oil_production.parquet' REPLACE AS
SELECT p.prfInformationCarrier AS field, CAST(p.prfNpdidInformationCarrier AS BIGINT) AS field_id, CAST(p.prfYear || '-' || lpad(p.prfMonth, 2, '0') || '-01' AS DATE) AS month,
       CAST(p.prfPrdOilNetMillSm3 AS DOUBLE) AS oil_million_m3, CAST(p.prfPrdGasNetBillSm3 AS DOUBLE) AS gas_billion_m3, CAST(p.prfPrdNGLNetMillSm3 AS DOUBLE) AS ngl_million_m3,
       CAST(p.prfPrdCondensateNetMillSm3 AS DOUBLE) AS condensate_million_m3, CAST(p.prfPrdOeNetMillSm3 AS DOUBLE) AS oil_equivalent_million_m3, CAST(p.prfPrdProducedWaterInFieldMillSm3 AS DOUBLE) AS water_million_m3, now() AS fetched_at
FROM (SELECT * FROM '${dir}/field_production_monthly.csv' WITH (format = 'csv', all_varchar = true)) p
ORDER BY field, month;

LOAD INTO 's3://vent-data/serve/norway_oil_fields.parquet' REPLACE AS
SELECT f.fldName AS field, CAST(f.fldNpdidField AS BIGINT) AS field_id, NULLIF(f.cmpLongName, '') AS operator, f.fldCurrentActivitySatus AS status, f.fldMainArea AS sea, NULLIF(f.fldHcType, '') AS holds, NULLIF(f.fldMainSupplyBase, '') AS supply_base,
       f.wlbName AS discovery_well, TRY_CAST(strptime(f.wlbCompletionDate, '%d.%m.%Y') AS DATE) AS discovered,
       CAST(r.fldRecoverableOil AS DOUBLE) AS oil_million_m3, CAST(r.fldRecoverableGas AS DOUBLE) AS gas_billion_m3, CAST(r.fldRecoverableOE AS DOUBLE) AS oil_equivalent_million_m3,
       CAST(r.fldRemainingOil AS DOUBLE) AS oil_left_million_m3, CAST(r.fldRemainingGas AS DOUBLE) AS gas_left_billion_m3, CAST(r.fldRemainingOE AS DOUBLE) AS oil_equivalent_left_million_m3, CAST(r.fldVersion AS INT) AS reserves_year, now() AS fetched_at
FROM (SELECT * FROM '${dir}/field.csv' WITH (format = 'csv', all_varchar = true)) f
LEFT JOIN (SELECT * FROM (SELECT * FROM '${dir}/field_reserves.csv' WITH (format = 'csv', all_varchar = true)) x QUALIFY row_number() OVER (PARTITION BY fldNpdidField ORDER BY CAST(fldVersion AS INT) DESC) = 1) r ON r.fldNpdidField = f.fldNpdidField
ORDER BY field;

LOAD INTO 's3://vent-data/serve/norway_oil_owners.parquet' REPLACE AS
SELECT o.fldName AS field, CAST(o.fldNpdidField AS BIGINT) AS field_id, o.cmpLongName AS company, CAST(o.fldCompanyShare AS DOUBLE) AS share_pct, now() AS fetched_at
FROM (SELECT * FROM '${dir}/field_licensee_hst.csv' WITH (format = 'csv', all_varchar = true)) o
WHERE COALESCE(o.fldLicenseeTo, '') = '' AND COALESCE(o.fldOwnerTo, '') = ''
ORDER BY field, share_pct DESC;

LOAD INTO 's3://vent-data/serve/norway_oil_wells.parquet' REPLACE AS
SELECT w.wlbWellboreName AS well, NULLIF(w.wlbDrillingOperator, '') AS operator, w.wlbPurpose AS purpose, NULLIF(w.wlbStatus, '') AS status, NULLIF(w.wlbContent, '') AS found, NULLIF(w.wlbField, '') AS field, NULLIF(w.wlbDiscovery, '') AS discovery,
       w.wlbMainArea AS sea, TRY_CAST(strptime(w.wlbEntryDate, '%d.%m.%Y') AS DATE) AS started, TRY_CAST(strptime(w.wlbCompletionDate, '%d.%m.%Y') AS DATE) AS completed, TRY_CAST(w.wlbTotalDepth AS DOUBLE) AS depth_m, TRY_CAST(w.wlbWaterDepth AS DOUBLE) AS water_depth_m,
       TRY_CAST(w.wlbNsDecDeg AS DOUBLE) AS latitude, TRY_CAST(w.wlbEwDecDeg AS DOUBLE) AS longitude, now() AS fetched_at
FROM (SELECT * FROM '${dir}/wellbore_exploration_all.csv' WITH (format = 'csv', all_varchar = true)) w
ORDER BY started, well;

LOAD INTO 's3://vent-data/serve/norway_reservoirs.parquet' REPLACE AS
SELECT CASE n.omrType WHEN 'NO' THEN 'NO' WHEN 'EL' THEN 'NO' || CAST(n.omrnr AS VARCHAR) ELSE 'basin ' || CAST(n.omrnr AS VARCHAR) END AS area, CAST(n.dato_Id AS DATE) AS date, CAST(n.iso_aar AS INT) AS iso_year, CAST(n.iso_uke AS INT) AS iso_week,
       CAST(n.fyllingsgrad AS DOUBLE) * 100 AS full_pct, CAST(n.fylling_TWh AS DOUBLE) AS stored_twh, CAST(n.kapasitet_TWh AS DOUBLE) AS capacity_twh, now() AS fetched_at
FROM (SELECT * FROM '${dir}/reservoirs.json' WITH (format = 'json')) n
ORDER BY area, date;
