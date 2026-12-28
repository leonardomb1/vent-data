-- The contracts France's State, regions, cities and hospitals give, from 2018 and
-- fuller each year, small ones that never reach the EU's journal included:
--   france_public_contracts  a row for each contract and winner, as it stands after
--                            its changes
-- eur is the whole contract's, given again for each winner: share_eur divides it.
-- A framework's is a ceiling, and some buyers type nonsense, which the source marks:
-- add up share_eur of the rows that are summable. Companies are known by their SIRET,
-- whose first nine digits are france_companies' siren. Downloaded first (windmill/
-- fetch/france_public_contracts.ts). Licence Ouverte 2.0, gathered by Colin Maudry
-- (decp.info) from the buyers' own declarations.

-- The folder of the downloaded file.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/france_public_contracts.parquet' REPLACE AS
WITH d AS (
  SELECT *, count(*) OVER (PARTITION BY uid) AS winners, COALESCE(lower(nature) LIKE 'accord%', false) OR COALESCE(lower(techniques) LIKE '%accord-cadre%', false) OR COALESCE(lower(techniques) LIKE '%acquisition dynamique%', false) AS framework
  FROM '${dir}/decp.parquet' WHERE COALESCE(donneesActuelles, true)
)
SELECT d.uid AS contract_id, CASE WHEN d.dateNotification BETWEEN DATE '2010-01-01' AND current_date THEN d.dateNotification END AS signed, d.datePublicationDonnees AS published,
       TRY_CAST(d.acheteur_id AS BIGINT) AS buyer_siret, d.acheteur_nom AS buyer, d.acheteur_categorie AS buyer_kind, d.acheteur_commune_code AS buyer_commune_id, d.acheteur_commune_nom AS buyer_commune, d.acheteur_departement_code AS buyer_department, d.acheteur_region_nom AS buyer_region,
       d.titulaire_id AS winner_id, TRY_CAST(CASE WHEN d.titulaire_typeIdentifiant = 'SIRET' THEN substr(d.titulaire_id, 1, 9) END AS BIGINT) AS winner_siren, d.titulaire_nom AS winner, d.titulaire_categorie AS winner_size, d.titulaire_departement_code AS winner_department, d.titulaire_activite_code AS winner_activity_code, d.titulaire_distance AS distance_km,
       d.objet AS title, d.codeCPV AS cpv, d.type AS nature, d.procedure AS procedure_type, d.dureeMois AS months, d.offresRecues AS bids, d.montant AS eur, d.montant / d.winners AS share_eur, d.winners, d.framework, d.montant_anomalie IS NOT NULL AS doubtful,
       NOT d.framework AND d.montant_anomalie IS NULL AND d.montant IS NOT NULL AS summable, now() AS fetched_at
FROM d
ORDER BY buyer_department, buyer_siret, signed;
