-- The Kp index, how disturbed the Earth's magnetic field is, each three hours since
-- 1932: 0 quiet to 9 an extreme storm, in thirds. From 5 on it is a storm: `storm_g`
-- is NOAA's scale, G1 to G5. `ap` is the same on a straight scale, in nanotesla, fit
-- to average. The last weeks are `definitive` false: they may change. From GFZ Helmholtz
-- Centre for Geosciences, CC BY 4.0; cite Matzka et al. (2021),
-- doi:10.1029/2020SW002641. The file is downloaded first (windmill/fetch/kp_index.ts).

PARAM file STRING;

LOAD INTO 's3://vent-data/serve/kp_index.parquet' REPLACE AS
SELECT CAST(starts_at AS TIMESTAMP) AS starts_at, CAST(kp AS DOUBLE) AS kp, nullif(CAST(ap AS INT), -1) AS ap,
       CASE WHEN CAST(kp AS DOUBLE) >= 9 THEN 5 WHEN CAST(kp AS DOUBLE) >= 8 THEN 4 WHEN CAST(kp AS DOUBLE) >= 7 THEN 3 WHEN CAST(kp AS DOUBLE) >= 6 THEN 2 WHEN CAST(kp AS DOUBLE) >= 5 THEN 1 ELSE 0 END AS storm_g, definitive = '1' AS definitive, now() AS fetched_at
FROM '${file}' WITH (all_varchar = true)
WHERE CAST(kp AS DOUBLE) >= 0
ORDER BY starts_at;
