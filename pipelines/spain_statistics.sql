-- The main figures of Spain's statistics institute (INE), down to its provinces and
-- municipalities where it has them: consumer and house prices, homes sold, rents,
-- tourist flats, people, work, companies, hotels, tourists, pay, mortgages, incomes:
-- spain_data    the values; a series is named in INE's Spanish words
-- spain_series  the series of each dataset, how far they reach and at what level
-- The datasets are INE's table numbers, listed and turned into rows by windmill/
-- fetch/spain_statistics.ts, whole, so all is replaced. CC BY 4.0, INE (www.ine.es);
-- made from its data.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/spain_data.parquet' REPLACE AS
SELECT d.dataset, d.series, NULLIF(d.place_id, '') AS place_id, d.place, d.level, d.period, CAST(d.date AS DATE) AS date, CAST(d.value AS DOUBLE) AS value, now() AS fetched_at
FROM (SELECT * FROM '${dir}/data.csv' WITH (format = 'csv', all_varchar = true)) d
ORDER BY dataset, series, place, date;

LOAD INTO 's3://vent-data/serve/spain_series.parquet' REPLACE AS
SELECT d.dataset, t.title, d.series, count(DISTINCT d.place) AS places, string_agg(DISTINCT d.level, ', ') AS levels, min(d.period) AS first_period, max(d.period) AS last_period, now() AS fetched_at
FROM 's3://vent-data/serve/spain_data.parquet' d JOIN (SELECT * FROM '${dir}/titles.csv' WITH (format = 'csv', all_varchar = true)) t ON t.dataset = d.dataset
GROUP BY d.dataset, t.title, d.series
ORDER BY dataset, series;
