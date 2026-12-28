-- The weather of each German state and of Germany by month, for temperature and
-- rain since 1881 and sunshine since 1951 (the weather service, DWD):
--   germany_weather  mean temperature, rain and hours of sun, each beside what the
--                    same month was like from 1991 to 2020
-- Brandenburg comes with Berlin, Lower Saxony with Hamburg and Bremen. Downloaded
-- first (windmill/fetch/germany_weather.ts). CC BY 4.0, Deutscher Wetterdienst.

-- The folder of the downloaded sheet.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/germany_weather.parquet' REPLACE AS
WITH w AS (
  SELECT CASE state WHEN 'Deutschland' THEN 'Germany' WHEN 'Brandenburg/Berlin' THEN 'Brandenburg and Berlin' WHEN 'Niedersachsen/Hamburg/Bremen' THEN 'Niedersachsen, Hamburg and Bremen' WHEN 'Baden-Wuerttemberg' THEN 'Baden-Württemberg' WHEN 'Thueringen' THEN 'Thüringen' ELSE state END AS state, CAST(month AS DATE) AS month,
         max(CASE WHEN what = 'temperature' THEN CAST(value AS DOUBLE) END) AS temperature_c, max(CASE WHEN what = 'rain' THEN CAST(value AS DOUBLE) END) AS rain_mm, max(CASE WHEN what = 'sun' THEN CAST(value AS DOUBLE) END) AS sun_hours
  FROM (SELECT * FROM '${dir}/weather.csv' WITH (format = 'csv', all_varchar = true)) r
  WHERE state NOT IN ('Thueringen/Sachsen-Anhalt', 'Brandenburg', 'Niedersachsen')
  GROUP BY state, month
),
n AS (SELECT state, month(month) AS m, avg(temperature_c) AS t, avg(rain_mm) AS r, avg(sun_hours) AS s FROM w WHERE month BETWEEN DATE '1991-01-01' AND DATE '2020-12-31' GROUP BY state, month(month))
SELECT w.state, w.month, w.temperature_c, n.t AS usual_temperature_c, w.rain_mm, n.r AS usual_rain_mm, w.sun_hours, n.s AS usual_sun_hours, now() AS fetched_at
FROM w JOIN n ON n.state = w.state AND n.m = month(w.month)
ORDER BY state, month;
