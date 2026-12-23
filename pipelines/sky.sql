-- Things of the sky:
--   eclipses             eclipses of the Sun and Moon from 1901 to 2100: when, what kind,
--                        and where on Earth they are greatest. "Eclipse Predictions by
--                        Fred Espenak (NASA's GSFC)"
--   gravitational_waves  mergers of black holes and neutron stars heard by LIGO, Virgo
--                        and KAGRA, each by its latest catalogue. GWOSC, CC BY 4.0
--   deep_sky             galaxies, nebulae and clusters of the NGC and IC catalogues,
--                        Messier's too. OpenNGC by Mattia Verga, CC BY-SA 4.0: whoever
--                        builds on this table must share alike
-- An eclipse's `greatest_at` is UTC to about a minute, less the forecast difference
-- between the Earth's turning and clocks, unsure by minutes near 2100. A Moon eclipse
-- is seen wherever the Moon is up, best at `lat` and `lon`; a Sun one only near there.
-- A deep-sky `magnitude` is in blue light where `blue_magnitude` says so, a little fainter
-- than what the eye sees. Black holes' masses are in Suns; `low` and `high` give the 90% range. The files are
-- downloaded first (windmill/fetch/sky.ts).

PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/eclipses.parquet' REPLACE AS
SELECT what, CAST(greatest_at_tt AS TIMESTAMP) - INTERVAL (CAST(delta_t_s AS INT)) SECOND AS greatest_at, type, CAST(magnitude AS DOUBLE) AS magnitude, CAST(lat AS DOUBLE) AS lat, CAST(lon AS DOUBLE) AS lon,
       CAST(nullif(sun_altitude, '') AS INT) AS sun_altitude_deg, CAST(nullif(path_km, '') AS INT) AS path_km, CAST(nullif(duration_s, '') AS INT) AS duration_s, CAST(saros AS INT) AS saros, number AS catalog_number, now() AS fetched_at
FROM '${dir}/eclipses.csv' WITH (all_varchar = true) ORDER BY greatest_at;

LOAD INTO 's3://vent-data/serve/gravitational_waves.parquet' REPLACE AS
WITH e AS (
  SELECT json_get(rec, 'commonName') AS event, json_get(rec, 'catalog') AS catalog, CAST(json_get(rec, 'version') AS INT) AS version, CAST(json_get(rec, 'GPS') AS DOUBLE) AS gps, rec
  FROM lines('${dir}/waves.ndjson')
)
SELECT event, to_timestamp(gps + 315964800 - CASE WHEN gps >= 1167264018 THEN 18 WHEN gps >= 1119744017 THEN 17 ELSE 16 END) AS heard_at,
       CASE WHEN CAST(json_get(rec, 'mass_1_source') AS DOUBLE) < 3 THEN 'two neutron stars' WHEN CAST(json_get(rec, 'mass_2_source') AS DOUBLE) < 3 THEN 'a black hole and a lighter object, perhaps a neutron star' WHEN json_get(rec, 'mass_2_source') IS NOT NULL THEN 'two black holes' END AS kind,
       CAST(json_get(rec, 'mass_1_source') AS DOUBLE) AS mass_1_suns, CAST(json_get(rec, 'mass_2_source') AS DOUBLE) AS mass_2_suns, CAST(json_get(rec, 'final_mass_source') AS DOUBLE) AS final_mass_suns,
       CAST(round(CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) * 0.00326156, 2) AS DOUBLE) AS distance_billion_ly,
       CAST(round((CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) + CAST(json_get(rec, 'luminosity_distance_lower') AS DOUBLE)) * 0.00326156, 2) AS DOUBLE) AS distance_low, CAST(round((CAST(json_get(rec, 'luminosity_distance') AS DOUBLE) + CAST(json_get(rec, 'luminosity_distance_upper') AS DOUBLE)) * 0.00326156, 2) AS DOUBLE) AS distance_high,
       CAST(json_get(rec, 'redshift') AS DOUBLE) AS redshift, CAST(json_get(rec, 'network_matched_filter_snr') AS DOUBLE) AS signal_to_noise, CAST(json_get(rec, 'p_astro') AS DOUBLE) AS probability_real, CAST(json_get(rec, 'far') AS DOUBLE) AS false_alarms_a_year, catalog, now() AS fetched_at
FROM e
WHERE NOT (lower(catalog) LIKE '%marginal%' OR lower(catalog) LIKE '%auxiliary%' OR lower(catalog) LIKE '%preliminary%' OR lower(catalog) LIKE 'initial%')
QUALIFY row_number() OVER (PARTITION BY event ORDER BY catalog LIKE 'GWTC%' DESC, CAST(regexp_extract(catalog, 'GWTC-(\d+(\.\d+)?)', 1) AS DOUBLE) DESC NULLS LAST, version DESC) = 1
ORDER BY heard_at;

LOAD INTO 's3://vent-data/serve/deep_sky.parquet' REPLACE AS
WITH n AS (
  SELECT * FROM '${dir}/NGC.csv' WITH (delimiter = ';', all_varchar = true)
  UNION ALL SELECT * FROM '${dir}/addendum.csv' WITH (delimiter = ';', all_varchar = true)
)
SELECT "Name" AS name, CASE WHEN "M" <> '' THEN 'M' || CAST(CAST("M" AS INT) AS VARCHAR) END AS messier, nullif("Common names", '') AS common_name,
       CASE "Type" WHEN 'G' THEN 'galaxy' WHEN 'GPair' THEN 'pair of galaxies' WHEN 'GTrpl' THEN 'three galaxies' WHEN 'GGroup' THEN 'group of galaxies' WHEN 'OCl' THEN 'open cluster' WHEN 'GCl' THEN 'globular cluster' WHEN 'Cl+N' THEN 'cluster with nebula' WHEN '*Ass' THEN 'association of stars'
            WHEN 'PN' THEN 'planetary nebula' WHEN 'Neb' THEN 'nebula' WHEN 'HII' THEN 'star-forming nebula' WHEN 'EmN' THEN 'emission nebula' WHEN 'RfN' THEN 'reflection nebula' WHEN 'DrkN' THEN 'dark nebula' WHEN 'SNR' THEN 'supernova remnant' WHEN 'Nova' THEN 'nova' WHEN '*' THEN 'star' WHEN '**' THEN 'double star' ELSE 'other' END AS kind,
       nullif("Const", '') AS constellation,
       CAST(round((CAST(split_part("RA", ':', 1) AS DOUBLE) + CAST(split_part("RA", ':', 2) AS DOUBLE) / 60 + CAST(split_part("RA", ':', 3) AS DOUBLE) / 3600) * 15, 5) AS DOUBLE) AS ra_deg,
       CAST(round(CASE WHEN "Dec" LIKE '-%' THEN -1 ELSE 1 END * (abs(CAST(split_part("Dec", ':', 1) AS DOUBLE)) + CAST(split_part("Dec", ':', 2) AS DOUBLE) / 60 + CAST(split_part("Dec", ':', 3) AS DOUBLE) / 3600), 5) AS DOUBLE) AS dec_deg,
       coalesce(try_cast(nullif("V-Mag", '') AS DOUBLE), try_cast(nullif("B-Mag", '') AS DOUBLE)) AS magnitude, nullif("V-Mag", '') IS NULL AND nullif("B-Mag", '') IS NOT NULL AS blue_magnitude, try_cast(nullif("MajAx", '') AS DOUBLE) AS size_arcmin, try_cast(nullif("MinAx", '') AS DOUBLE) AS width_arcmin, nullif("Hubble", '') AS hubble_type, try_cast(nullif("Redshift", '') AS DOUBLE) AS redshift, nullif("Identifiers", '') AS other_names, now() AS fetched_at
FROM n WHERE "Type" NOT IN ('Dup', 'NonEx') AND "RA" <> ''
ORDER BY constellation, magnitude NULLS LAST, name;
