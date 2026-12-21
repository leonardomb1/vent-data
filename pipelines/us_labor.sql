-- The US Bureau of Labor Statistics, month by month: consumer prices since 1950 and
-- producer prices, unemployment, jobs by sector, pay and hours, job openings, and
-- each state's unemployment and jobs since 1976 and 1990:
--   us_labor_series  what each series measures, its unit and place
--   us_labor_data    its values (merged: the BLS revises recent months)
-- `adjusted` series have the seasons taken out: use them to compare months, and the
-- others to compare a month with the year before. The BLS is asked first by
-- windmill/fetch/us_labor.ts, which lists the series. US government work, public
-- domain; BLS.gov cannot vouch for the data or analyses derived from these data
-- after they have been retrieved from BLS.gov.

-- The folder of the prepared files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/us_labor_series.parquet' REPLACE AS
SELECT s.series_id, s.subject, s.name, s.unit, s.place, s.adjusted = 'true' AS adjusted, now() AS fetched_at
FROM (SELECT * FROM '${dir}/series.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) s
ORDER BY series_id;

LOAD INTO 's3://vent-data/lake/us_labor_data/' WITH (format = 'delta') UPSERT ON (series_id, date) AS
SELECT d.series_id, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, d.preliminary = 'true' AS preliminary, now() AS fetched_at
FROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) d;
LOAD INTO 's3://vent-data/serve/us_labor_data.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_labor_data/' ORDER BY series_id, date;
