-- ONS, the national grid operator: one year (this one by default) of daily load
-- (ons_load), daily reservoir storage (ons_reservoirs) and the hourly energy
-- balance by source (ons_balance: hydro, thermal, wind, solar, load, exchange),
-- each merged by subsystem and day or hour, so ONS's revisions replace what was
-- there. Older files hold numbers as text, empty where nothing was measured
-- (wind and solar before they existed), which reads as NULL; 2026's file pads
-- the subsystem ids to three characters, so they are trimmed. ONS open data is
-- CC BY.

-- The year; 0 for this one.
PARAM year INT DEFAULT 0;

LET y = CAST(CASE WHEN $year = 0 THEN CAST(strftime(current_date, '%Y') AS INT) ELSE $year END AS VARCHAR);

LOAD INTO 's3://vent-data/lake/ons_load/' WITH (format = 'delta') UPSERT ON (subsystem, date) AS
SELECT trim(id_subsistema) AS subsystem,
       CAST(din_instante AS DATE) AS date,
       CAST(NULLIF(trim(CAST(val_cargaenergiamwmed AS VARCHAR)), '') AS DOUBLE) AS load_mwavg,
       now() AS fetched_at
FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/carga_energia_di/CARGA_ENERGIA_${y}.parquet'
WHERE NULLIF(trim(CAST(val_cargaenergiamwmed AS VARCHAR)), '') IS NOT NULL;

LOAD INTO 's3://vent-data/lake/ons_reservoirs/' WITH (format = 'delta') UPSERT ON (subsystem, date) AS
SELECT trim(id_subsistema) AS subsystem,
       CAST(ear_data AS DATE) AS date,
       CAST(NULLIF(trim(CAST(ear_max_subsistema AS VARCHAR)), '') AS DOUBLE) AS capacity_mwmonth,
       CAST(NULLIF(trim(CAST(ear_verif_subsistema_mwmes AS VARCHAR)), '') AS DOUBLE) AS stored_mwmonth,
       CAST(NULLIF(trim(CAST(ear_verif_subsistema_percentual AS VARCHAR)), '') AS DOUBLE) AS stored_pct,
       now() AS fetched_at
FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/ear_subsistema_di/EAR_DIARIO_SUBSISTEMA_${y}.parquet'
WHERE NULLIF(trim(CAST(ear_verif_subsistema_percentual AS VARCHAR)), '') IS NOT NULL;

LOAD INTO 's3://vent-data/lake/ons_balance/' WITH (format = 'delta', partition_by = 'year') UPSERT ON (subsystem, time) AS
SELECT trim(id_subsistema) AS subsystem,
       CAST(din_instante AS TIMESTAMP) AS time,
       CAST($y AS INT) AS year,
       CAST(NULLIF(trim(CAST(val_gerhidraulica AS VARCHAR)), '') AS DOUBLE) AS hydro_mwavg,
       CAST(NULLIF(trim(CAST(val_gertermica AS VARCHAR)), '') AS DOUBLE) AS thermal_mwavg,
       CAST(NULLIF(trim(CAST(val_gereolica AS VARCHAR)), '') AS DOUBLE) AS wind_mwavg,
       CAST(NULLIF(trim(CAST(val_gersolar AS VARCHAR)), '') AS DOUBLE) AS solar_mwavg,
       CAST(NULLIF(trim(CAST(val_carga AS VARCHAR)), '') AS DOUBLE) AS load_mwavg,
       CAST(NULLIF(trim(CAST(val_intercambio AS VARCHAR)), '') AS DOUBLE) AS exchange_mwavg,
       now() AS fetched_at
FROM 'https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/balanco_energia_subsistema_ho/BALANCO_ENERGIA_SUBSISTEMA_${y}.parquet';

-- The serving snapshots vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/ons_load.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_load/';
LOAD INTO 's3://vent-data/serve/ons_reservoirs.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_reservoirs/';
LOAD INTO 's3://vent-data/serve/ons_balance.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_balance/';
