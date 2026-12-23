-- Every rocket launch and everything put in space, from Jonathan McDowell's General
-- Catalog of Artificial Space Objects (GCAT), CC BY 4.0:
--   space_launches  launches since 1942, to orbit and not: when, rocket, site, who,
--                   and whether it worked
--   space_objects   satellites, rocket stages and debris in the US catalogue: owner,
--                   country, orbit, mass, and whether it is still up
-- `outcome` is of the rocket, not the satellite. Times are UTC; a vague date (`1958
-- Q1`, a month) has its first day in `launched_on` and stays as written in
-- `launched_text`. A country is the owner's at the time: SU is the Soviet Union, and
-- bodies such as ESA have codes of their own (I-ESA). An object docked or attached to
-- another is `attached`; its later life is not told here. Cite: data from GCAT (J.
-- McDowell, planet4589.org/space/gcat). The files are downloaded first
-- (windmill/fetch/space_objects.ts).

PARAM dir STRING;

CREATE VIEW orgs AS SELECT "Code" AS code, "StateCode" AS country, coalesce("EName", "Name") AS name FROM '${dir}/orgs.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)
QUALIFY row_number() OVER (PARTITION BY "Code" ORDER BY "Name") = 1;

LOAD INTO 's3://vent-data/serve/space_launches.parquet' REPLACE AS
SELECT l."Launch_Tag" AS launch_id,
       try_cast(l."Launch_Date_day" AS DATE) AS launched_on, nullif(l."Launch_Date_time", '') AS utc_time, l."Launch_Date" AS launched_text,
       CASE substr(l."LaunchCode", 1, 1) WHEN 'O' THEN 'orbital' WHEN 'D' THEN 'deep space' WHEN 'S' THEN 'suborbital' WHEN 'M' THEN 'missile' WHEN 'T' THEN 'test' WHEN 'A' THEN 'atmospheric' WHEN 'H' THEN 'high altitude' WHEN 'R' THEN 'reentry test'
            WHEN 'X' THEN 'from another world' WHEN 'L' THEN 'lofted missile test' WHEN 'N' THEN 'near orbital' WHEN 'Y' THEN 'suborbital with people' END AS kind,
       CASE WHEN l."LaunchCode" LIKE '_S' THEN 'success' WHEN l."LaunchCode" LIKE '_F' THEN 'failure' WHEN l."LaunchCode" LIKE '_S__' OR l."LaunchCode" LIKE '_F__' THEN 'partial' WHEN l."LaunchCode" LIKE '_E%' THEN 'exploded on the pad' WHEN l."LaunchCode" LIKE '_A%' THEN 'aborted on the pad' ELSE 'unknown' END AS outcome,
       l."LV_Type" AS rocket, l."Variant" AS variant, l."Flight_ID" AS flight, coalesce(l."Mission", l."Flight") AS mission, l."Agency" AS agency_code, a.name AS agency, a.country AS agency_country,
       l."Launch_Site" AS site_code, coalesce(s."EName", s."Name") AS site, s."StateCode" AS site_country, try_cast(s."Latitude" AS DOUBLE) AS site_lat, try_cast(s."Longitude" AS DOUBLE) AS site_lon, l."Launch_Pad" AS pad,
       try_cast(l."Apogee" AS DOUBLE) AS apogee_km, nullif(try_cast(l."OrbPay" AS DOUBLE), 0) AS payload_tonnes, l."Category" AS category, now() AS fetched_at
FROM (SELECT * FROM '${dir}/launches.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)) l
LEFT JOIN orgs a ON a.code = split_part(l."Agency", '/', 1)
LEFT JOIN (SELECT * FROM '${dir}/sites.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true) QUALIFY row_number() OVER (PARTITION BY "Site" ORDER BY "TStart" DESC) = 1) s ON s."Site" = l."Launch_Site"
WHERE substr(l."LaunchCode", 1, 1) <> 'Z'
ORDER BY launched_on, launch_id;

LOAD INTO 's3://vent-data/serve/space_objects.parquet' REPLACE AS
WITH o AS (
  SELECT * FROM '${dir}/objects.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)
  UNION ALL SELECT * FROM '${dir}/objects100k.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)
), p AS (
  SELECT "JCAT" AS id, "Class" AS class, "Category" AS category, "Result" AS result, "Program" AS program FROM '${dir}/payloads.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)
  UNION ALL SELECT "JCAT", "Class", "Category", "Result", "Program" FROM '${dir}/payloads100k.tsv' WITH (format = 'csv', delimiter = '\t', all_varchar = true)
)
SELECT o."JCAT" AS object_id, try_cast(o."Satcat" AS INT) AS norad_id, o."Piece" AS cospar_id, o."Name" AS name,
       CASE substr(o."Type", 1, 1) WHEN 'P' THEN 'satellite' WHEN 'R' THEN 'rocket stage' WHEN 'C' THEN 'part' WHEN 'D' THEN 'debris' ELSE 'other' END AS kind,
       CASE WHEN o."Status" IN ('O', 'O?') THEN 'in orbit' WHEN o."Status" = 'OX' THEN 'in orbit, lost track' WHEN o."Status" IN ('AO', 'AO IN', 'DK', 'GRP', 'ATT', 'TFR') THEN 'attached' WHEN o."Status" IN ('R', 'R?', 'AR', 'AR IN') THEN 'fell back' WHEN o."Status" = 'D' THEN 'brought down'
            WHEN o."Status" IN ('L', 'L?', 'AL', 'AL IN') THEN 'landed' WHEN o."Status" IN ('DSO', 'DSA', 'DSA IN') THEN 'left for deep space' WHEN o."Status" = 'E' THEN 'blew up' WHEN o."Status" = 'ERR' THEN 'never existed' ELSE 'other' END AS status, o."Status" AS status_code,
       o."Launch_Tag" AS launch_id, try_cast(o."LDate_day" AS DATE) AS launched_on,
       try_cast(o."DDate_day" AS DATE) AS ended_on,
       o."State" AS country, o."Owner" AS owner_code, w.name AS owner, o."Manufacturer" AS maker_code, o."Bus" AS model, p.program,
       CASE substr(p.class, 1, 1) WHEN 'A' THEN 'amateur or academic' WHEN 'B' THEN 'commercial' WHEN 'C' THEN 'civil government' WHEN 'D' THEN 'military' END AS sector,
       p.category AS purpose_code, CASE p.result WHEN 'S' THEN 'worked' WHEN 'F' THEN 'failed' WHEN 'N' THEN 'no test' WHEN 'U' THEN 'unknown' END AS result,
       nullif(try_cast(o."Mass" AS DOUBLE), 0) AS mass_kg, try_cast(o."Perigee" AS DOUBLE) AS perigee_km, try_cast(o."Apogee" AS DOUBLE) AS apogee_km, try_cast(o."Inc" AS DOUBLE) AS inclination_deg, o."OpOrbit" AS orbit, now() AS fetched_at
FROM o LEFT JOIN p ON p.id = o."JCAT" LEFT JOIN orgs w ON w.code = split_part(o."Owner", '/', 1)
ORDER BY object_id;
