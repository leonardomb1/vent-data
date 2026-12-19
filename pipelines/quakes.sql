-- USGS earthquakes worldwide from a GeoJSON feed (all_hour, all_day, all_week,
-- all_month, significant_month, ...), merged by event id, so a magnitude or
-- status USGS revises is replaced. USGS data is public domain.

-- The feed to read.
PARAM feed STRING DEFAULT 'all_day';

LOAD INTO 's3://vent-data/lake/quakes/' WITH (format = 'delta') UPSERT ON (id) AS
SELECT id,
       to_timestamp(CAST(json_get(properties, 'time') AS DOUBLE) / 1000) AS time,
       to_timestamp(CAST(json_get(properties, 'updated') AS DOUBLE) / 1000) AS updated,
       CAST(json_get(properties, 'mag') AS DOUBLE) AS mag,
       json_get(properties, 'magType') AS mag_type,
       json_get(properties, 'place') AS place,
       CAST(json_get(geometry, 'coordinates[1]') AS DOUBLE) AS lat,
       CAST(json_get(geometry, 'coordinates[0]') AS DOUBLE) AS lon,
       CAST(json_get(geometry, 'coordinates[2]') AS DOUBLE) AS depth_km,
       json_get(properties, 'type') AS event_type,
       json_get(properties, 'status') AS status,
       json_get(properties, 'alert') AS alert,
       CAST(json_get(properties, 'tsunami') AS INT) = 1 AS tsunami,
       CAST(json_get(properties, 'felt') AS INT) AS felt_reports,
       CAST(json_get(properties, 'sig') AS INT) AS significance,
       json_get(properties, 'url') AS url,
       now() AS fetched_at
FROM 'https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/${feed}.geojson' WITH (format = 'json', items = 'features');

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/quakes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/quakes/';
