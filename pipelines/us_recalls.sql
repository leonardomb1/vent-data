-- FDA: foods, drugs and medical devices recalled in the US since 2004 (devices
-- 2002): who, what, why, where it was sold and how grave it is (Class I may kill,
-- III is unlikely to harm). The files are whole, so the table is replaced. They are
-- downloaded first (windmill/fetch/us_recalls.ts). openFDA,
-- CC0; not to be relied on for medical decisions.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/us_recalls/' WITH (format = 'delta') REPLACE AS
WITH f AS (
  SELECT 'food' AS kind, r FROM (SELECT results FROM '${dir}/food.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r
  UNION ALL
  SELECT 'drug' AS kind, r FROM (SELECT results FROM '${dir}/drug.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r
  UNION ALL
  SELECT 'device' AS kind, r FROM (SELECT results FROM '${dir}/device.zip' WITH (format = 'json')) t CROSS JOIN UNNEST(JSON_EACH(t.results)) AS r
)
SELECT kind, NULLIF(trim(json_get(r, 'recall_number')), '') AS recall_id, NULLIF(trim(json_get(r, 'recalling_firm')), '') AS firm, NULLIF(trim(json_get(r, 'product_description')), '') AS product, NULLIF(trim(json_get(r, 'reason_for_recall')), '') AS reason,
       NULLIF(trim(json_get(r, 'classification')), '') AS class, NULLIF(trim(json_get(r, 'status')), '') AS status, NULLIF(trim(json_get(r, 'voluntary_mandated')), '') AS started_by,
       NULLIF(trim(json_get(r, 'distribution_pattern')), '') AS sold_in, NULLIF(trim(json_get(r, 'product_quantity')), '') AS quantity,
       NULLIF(trim(json_get(r, 'city')), '') AS city, NULLIF(trim(json_get(r, 'state')), '') AS state, NULLIF(trim(json_get(r, 'country')), '') AS country,
       CAST(try_strptime(json_get(r, 'recall_initiation_date'), '%Y%m%d') AS DATE) AS started_on, CAST(try_strptime(json_get(r, 'report_date'), '%Y%m%d') AS DATE) AS reported_on, CAST(try_strptime(json_get(r, 'termination_date'), '%Y%m%d') AS DATE) AS ended_on, now() AS fetched_at
FROM f;
LOAD INTO 's3://vent-data/serve/us_recalls.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_recalls/' ORDER BY reported_on, recall_id;
