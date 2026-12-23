-- Stars near or bright, with their distance, brightness and colour: the HYG database by
-- David Nash, put together from the Hipparcos, Yale and Gliese catalogues, CC BY-SA 4.0:
-- whoever builds on this table must share alike. Loaded by hand from the released file
-- (codeberg.org/astronexus/hyg, data/hyg/CURRENT), as its site asks robots not to come.
-- A lower `magnitude` is brighter: 6 is the faintest the eye sees. `light_years` is null
-- where the distance was never measured well. Coordinates are of the year 2000.

-- The released file, gzip or not.
PARAM file STRING;

LOAD INTO 's3://vent-data/serve/stars.parquet' REPLACE AS
SELECT CAST(id AS INT) AS star_id, nullif(proper, '') AS name, nullif(bf, '') AS designation, try_cast(nullif(hip, '') AS INT) AS hipparcos, try_cast(nullif(hd, '') AS INT) AS henry_draper, nullif(con, '') AS constellation,
       CAST(round(CAST(ra AS DOUBLE) * 15, 6) AS DOUBLE) AS ra_deg, CAST(dec AS DOUBLE) AS dec_deg, CASE WHEN CAST(dist AS DOUBLE) < 100000 THEN CAST(round(CAST(dist AS DOUBLE) * 3.26156, 2) AS DOUBLE) END AS light_years,
       CAST(mag AS DOUBLE) AS magnitude, CAST(absmag AS DOUBLE) AS absolute_magnitude, try_cast(nullif(lum, '') AS DOUBLE) AS luminosity_suns, nullif(spect, '') AS spectral_type, try_cast(nullif(ci, '') AS DOUBLE) AS colour_index, nullif(var, '') AS variable_name, now() AS fetched_at
FROM '${file}' WITH (format = 'csv', all_varchar = true)
WHERE proper IS DISTINCT FROM 'Sol'
ORDER BY magnitude, star_id;
