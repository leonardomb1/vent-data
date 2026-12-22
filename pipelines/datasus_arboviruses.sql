-- DATASUS: dengue since 2000, chikungunya and Zika since the mid 2010s, by the city
-- the person lives in and the month the case was notified (SINAN), counted, never one
-- by one: arbovirus_city, one serving file a year. `cases` are the probable ones, all
-- but those ruled out; `deaths` those of the disease. The latest year is preliminary
-- and still grows. The files are downloaded and unpacked first
-- (windmill/fetch/datasus_arboviruses.ts). Brazilian federal open data.

-- The folder of the prepared files and their years, comma-separated.
PARAM dir STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/arbovirus_city/${y}.parquet' REPLACE AS
  WITH a AS (
    SELECT "DISEASE" AS disease, substr("DT_NOTIFIC", 1, 6) AS ym,
           CASE WHEN "ID_MN_RESI" LIKE '53%' THEN '530010' ELSE substr("ID_MN_RESI", 1, 6) END AS city,
           COALESCE(NULLIF("CLASSI_FIN", ''), "CON_CLASSI", '') AS class, COALESCE(NULLIF("EVOLUCAO", ''), "CON_EVOLUC", '') AS outcome
    FROM (SELECT * FROM '${dir}/${y}/*.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
    WHERE "DT_NOTIFIC" LIKE $y || '%'
  ),
  n AS (
    SELECT disease, ym, city, count(*) AS cases, count(CASE WHEN outcome = '2' THEN 1 END) AS deaths
    FROM a WHERE NOT (disease = 'zika' AND class = '2') AND NOT (disease <> 'zika' AND class = '5')
    GROUP BY disease, ym, city
  )
  SELECT CAST(substr(n.ym, 1, 4) || '-' || substr(n.ym, 5, 2) || '-01' AS DATE) AS month, n.disease, m.municipality_id, m.uf, n.cases, n.deaths, now() AS fetched_at
  FROM n JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = n.city
  ORDER BY disease, municipality_id, month;
END FOR;
