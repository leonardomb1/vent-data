-- BEA's US national accounts (NIPA): GDP, income, spending, saving, trade and
-- prices, by year since 1929, quarter since 1947 and month since 1959:
--   us_bea_series  what each series measures and the table it is printed in
--   us_bea_data    its values
-- BEA prints dollars in millions: they are stored in dollars (`value` already
-- carries the series' scale). Quarterly and monthly dollars are at annual rates
-- unless the name says otherwise. A period is stored as its first day. The files
-- are whole, so both tables are replaced. US government work, public domain.

LOAD INTO 's3://vent-data/serve/us_bea_series.parquet' REPLACE AS
SELECT s."%SeriesCode" AS series_id, s."SeriesLabel" AS name, s."MetricName" AS metric, s."CalculationType" AS calculation,
       CAST(s."DefaultScale" AS INT) AS scale, t."TableTitle" AS first_table, s."TableId:LineNo" AS tables, now() AS fetched_at
FROM (SELECT * FROM 'https://apps.bea.gov/national/Release/TXT/SeriesRegister.txt' WITH (format = 'csv', all_varchar = true)) s
LEFT JOIN (SELECT * FROM 'https://apps.bea.gov/national/Release/TXT/TablesRegister.txt' WITH (format = 'csv', all_varchar = true)) t
  ON t."TableId" = split_part(s."TableId:LineNo", ':', 1)
ORDER BY series_id;

LOAD INTO 's3://vent-data/serve/us_bea_data.parquet' REPLACE AS
WITH q AS (
  SELECT 'year' AS frequency, "%SeriesCode" AS code, "Period" AS period, "Value" AS value FROM 'https://apps.bea.gov/national/Release/TXT/NipaDataA.txt' WITH (format = 'csv', all_varchar = true)
  UNION ALL
  SELECT 'quarter' AS frequency, "%SeriesCode" AS code, "Period" AS period, "Value" AS value FROM 'https://apps.bea.gov/national/Release/TXT/NipaDataQ.txt' WITH (format = 'csv', all_varchar = true)
  UNION ALL
  SELECT 'month' AS frequency, "%SeriesCode" AS code, "Period" AS period, "Value" AS value FROM 'https://apps.bea.gov/national/Release/TXT/NipaDataM.txt' WITH (format = 'csv', all_varchar = true)
)
SELECT q.code AS series_id, q.frequency,
       CASE WHEN length(q.period) = 4 THEN make_date(CAST(q.period AS INT), 1, 1)
            WHEN substr(q.period, 5, 1) = 'Q' THEN make_date(CAST(substr(q.period, 1, 4) AS INT), CAST(substr(q.period, 6, 1) AS INT) * 3 - 2, 1)
            ELSE make_date(CAST(substr(q.period, 1, 4) AS INT), CAST(substr(q.period, 6, 2) AS INT), 1) END AS date,
       CAST(replace(q.value, ',', '') AS DOUBLE) * power(10, -s.scale) AS value, now() AS fetched_at
FROM q JOIN 's3://vent-data/serve/us_bea_series.parquet' s ON s.series_id = q.code
ORDER BY series_id, frequency, date;
