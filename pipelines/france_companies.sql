-- France's register of companies (INSEE's Sirene), once a month:
--   france_companies       every legal entity, open or closed, and every open sole
--                          trader: what it does, its size, when it began
--   france_establishments  each open place of business, where it is and its activity
--   nace_activities        what each activity code means, in English, in Europe's old
--                          (2008) and new (2025) lists; France adds a letter
-- A sole trader is a person: the name and the street are left out, whether or not
-- they asked INSEE to hide them, as INSEE leaves it to whoever reuses the file to
-- honour the latest wish and this copy may be a month old. activity_2025 is the
-- code of the new list, which the register turns to on 2027-01-05. Staff is a band;
-- employees_min is where it starts. Downloaded first (windmill/fetch/
-- france_companies.ts). Licence Ouverte 2.0, INSEE.

-- The folder of the downloaded files, and the day they were made.
PARAM dir STRING;
PARAM as_of DATE;

LOAD INTO 's3://vent-data/serve/france_companies.parquet' REPLACE AS
SELECT CAST(u.siren AS BIGINT) AS siren, CASE WHEN u.categorieJuridiqueUniteLegale <> 1000 AND u.statutDiffusionUniteLegale = 'O' THEN COALESCE(u.denominationUniteLegale, u.denominationUsuelle1UniteLegale) END AS name,
       CASE WHEN u.categorieJuridiqueUniteLegale <> 1000 AND u.statutDiffusionUniteLegale = 'O' THEN u.sigleUniteLegale END AS short_name, u.categorieJuridiqueUniteLegale = 1000 AS sole_trader, u.categorieJuridiqueUniteLegale AS legal_form,
       u.activitePrincipaleUniteLegale AS activity_code, u.activitePrincipaleNAF25UniteLegale AS activity_2025, u.categorieEntreprise AS size_class, u.trancheEffectifsUniteLegale AS staff_band,
       CASE u.trancheEffectifsUniteLegale WHEN '00' THEN 0 WHEN '01' THEN 1 WHEN '02' THEN 3 WHEN '03' THEN 6 WHEN '11' THEN 10 WHEN '12' THEN 20 WHEN '21' THEN 50 WHEN '22' THEN 100 WHEN '31' THEN 200 WHEN '32' THEN 250 WHEN '41' THEN 500 WHEN '42' THEN 1000 WHEN '51' THEN 2000 WHEN '52' THEN 5000 WHEN '53' THEN 10000 END AS employees_min,
       u.anneeEffectifsUniteLegale AS staff_year, u.dateCreationUniteLegale AS created, u.etatAdministratifUniteLegale = 'A' AS open, CASE WHEN u.etatAdministratifUniteLegale = 'C' THEN u.dateDebut END AS closed,
       u.economieSocialeSolidaireUniteLegale = 'O' AS social_economy, u.societeMissionUniteLegale = 'O' AS mission_company, CAST(u.siren || u.nicSiegeUniteLegale AS BIGINT) AS head_office_siret, $as_of AS as_of, now() AS fetched_at
FROM '${dir}/units.parquet' u
WHERE u.categorieJuridiqueUniteLegale <> 1000 OR u.etatAdministratifUniteLegale = 'A'
ORDER BY siren;

LOAD INTO 's3://vent-data/serve/france_establishments.parquet' REPLACE AS
SELECT CAST(e.siret AS BIGINT) AS siret, CAST(e.siren AS BIGINT) AS siren, e.etablissementSiege AS head_office, u.sole_trader,
       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN COALESCE(u.name, e.denominationUsuelleEtablissement) END AS company,
       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN COALESCE(e.enseigne1Etablissement, e.denominationUsuelleEtablissement) END AS sign,
       e.activitePrincipaleEtablissement AS activity_code, e.activitePrincipaleNAF25Etablissement AS activity_2025,
       CASE e.trancheEffectifsEtablissement WHEN '00' THEN 0 WHEN '01' THEN 1 WHEN '02' THEN 3 WHEN '03' THEN 6 WHEN '11' THEN 10 WHEN '12' THEN 20 WHEN '21' THEN 50 WHEN '22' THEN 100 WHEN '31' THEN 200 WHEN '32' THEN 250 WHEN '41' THEN 500 WHEN '42' THEN 1000 WHEN '51' THEN 2000 WHEN '52' THEN 5000 WHEN '53' THEN 10000 END AS employees_min,
       e.dateCreationEtablissement AS created,
       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN NULLIF(trim(COALESCE(e.numeroVoieEtablissement || ' ', '') || COALESCE(e.typeVoieEtablissement || ' ', '') || COALESCE(e.libelleVoieEtablissement, '')), '') END AS address,
       e.codePostalEtablissement AS postal_code, e.codeCommuneEtablissement AS commune_id, COALESCE(e.libelleCommuneEtablissement, e.libelleCommuneEtrangerEtablissement) AS commune,
       CASE WHEN e.codeCommuneEtablissement LIKE '97%' THEN substr(e.codeCommuneEtablissement, 1, 3) ELSE substr(e.codeCommuneEtablissement, 1, 2) END AS department, $as_of AS as_of, now() AS fetched_at
FROM '${dir}/places.parquet' e
JOIN (SELECT siren, categorieJuridiqueUniteLegale = 1000 AS sole_trader, CASE WHEN statutDiffusionUniteLegale = 'O' THEN COALESCE(denominationUniteLegale, denominationUsuelle1UniteLegale) END AS name FROM '${dir}/units.parquet' WHERE etatAdministratifUniteLegale = 'A') u ON u.siren = e.siren
WHERE e.etatAdministratifEtablissement = 'A'
ORDER BY department, commune_id, activity_code, siret;

LOAD INTO 's3://vent-data/serve/nace_activities.parquet' REPLACE AS
SELECT CAST(a.version AS INT) AS version, a.code, a.name, now() AS fetched_at
FROM (SELECT * FROM '${dir}/activities.csv' WITH (format = 'csv', all_varchar = true)) a
ORDER BY version, code;
