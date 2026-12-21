-- ANP: what every oil and gas well in Brazil gave each month from 2005 to
-- December 2023, the last ANP put on its open-data page (state totals go on in
-- anp_production). A well may feed several plants, whose shares are added up; the
-- rates are a day's average over the whole month. `presal` marks wells ANP lists
-- as pre-salt, which it does from 2014. The archives are read first by
-- windmill/fetch/anp_wells.ts. Run by hand: nothing new has come since. Brazilian
-- federal open data.

-- The folder of the prepared file.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/anp_wells/' WITH (format = 'delta') REPLACE AS
SELECT w.well,
       make_date(CAST(substr(w.month, 1, 4) AS INT), CAST(substr(w.month, 6, 2) AS INT), 1) AS month,
       max(w.place) AS place,
       max(CASE w.presal WHEN 'true' THEN true WHEN 'false' THEN false END) AS presal,
       max(w.state) AS state,
       max(w.basin) AS basin,
       max(w.field) AS field,
       max(w.operator) AS operator,
       sum(CAST(replace(replace(NULLIF(w.oil, ''), '.', ''), ',', '.') AS DOUBLE)) AS oil_bbl_day,
       sum(CAST(replace(replace(NULLIF(w.condensate, ''), '.', ''), ',', '.') AS DOUBLE)) AS condensate_bbl_day,
       sum(CAST(replace(replace(NULLIF(w.gas_associated, ''), '.', ''), ',', '.') AS DOUBLE)) AS gas_associated_thousand_m3_day,
       sum(CAST(replace(replace(NULLIF(w.gas_free, ''), '.', ''), ',', '.') AS DOUBLE)) AS gas_free_thousand_m3_day,
       sum(CAST(replace(replace(NULLIF(w.water, ''), '.', ''), ',', '.') AS DOUBLE)) AS water_bbl_day,
       max(CAST(replace(replace(NULLIF(w.hours, ''), '.', ''), ',', '.') AS DOUBLE)) AS hours,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/wells.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) w
GROUP BY w.well, w.month;
LOAD INTO 's3://vent-data/serve/anp_wells.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_wells/' ORDER BY field, well, month;
