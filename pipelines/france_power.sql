-- France's power, half-hour by half-hour since 2012: what it uses, what makes it,
-- what crosses its borders and how much CO2 each kWh costs (RTE's éCO2mix):
--   france_power  megawatts at each time; the hour is France's
-- Imports are positive and exports negative; pumping is water lifted to be used
-- later. The figures of the last weeks come a quarter of an hour apart, straight
-- from the meters, and are checked later (checked = false until then): take an
-- average, not a sum. Downloaded first (windmill/fetch/france_power.ts). Licence
-- Ouverte 2.0, RTE.

-- The folder of the downloaded files.
PARAM dir STRING;

LET last_checked = (SELECT max(CAST(date AS DATE)) FROM '${dir}/checked.parquet' WHERE consommation IS NOT NULL);

LOAD INTO 's3://vent-data/serve/france_power.parquet' REPLACE AS
SELECT p.*, now() AS fetched_at FROM (
  SELECT CAST(date AS DATE) AS date, heure AS time, TRY_CAST(consommation AS INT) AS used_mw, TRY_CAST(nucleaire AS INT) AS nuclear_mw, TRY_CAST(eolien AS INT) AS wind_mw, TRY_CAST(solaire AS INT) AS solar_mw, TRY_CAST(hydraulique AS INT) AS hydro_mw, TRY_CAST(gaz AS INT) AS gas_mw, TRY_CAST(charbon AS INT) AS coal_mw, TRY_CAST(fioul AS INT) AS oil_mw, TRY_CAST(bioenergies AS INT) AS bioenergy_mw, TRY_CAST(pompage AS INT) AS pumping_mw, TRY_CAST(ech_physiques AS INT) AS net_imports_mw, TRY_CAST(ech_comm_angleterre AS INT) AS from_britain_mw, TRY_CAST(ech_comm_espagne AS INT) AS from_spain_mw, TRY_CAST(ech_comm_italie AS INT) AS from_italy_mw, TRY_CAST(ech_comm_suisse AS INT) AS from_switzerland_mw, TRY_CAST(ech_comm_allemagne_belgique AS INT) AS from_germany_belgium_mw, TRY_CAST(taux_co2 AS INT) AS co2_g_kwh, true AS checked
  FROM '${dir}/checked.parquet' WHERE consommation IS NOT NULL
  UNION ALL
  SELECT CAST(date AS DATE) AS date, heure AS time, TRY_CAST(consommation AS INT) AS used_mw, TRY_CAST(nucleaire AS INT) AS nuclear_mw, TRY_CAST(eolien AS INT) AS wind_mw, TRY_CAST(solaire AS INT) AS solar_mw, TRY_CAST(hydraulique AS INT) AS hydro_mw, TRY_CAST(gaz AS INT) AS gas_mw, TRY_CAST(charbon AS INT) AS coal_mw, TRY_CAST(fioul AS INT) AS oil_mw, TRY_CAST(bioenergies AS INT) AS bioenergy_mw, TRY_CAST(pompage AS INT) AS pumping_mw, TRY_CAST(ech_physiques AS INT) AS net_imports_mw, TRY_CAST(ech_comm_angleterre AS INT) AS from_britain_mw, TRY_CAST(ech_comm_espagne AS INT) AS from_spain_mw, TRY_CAST(ech_comm_italie AS INT) AS from_italy_mw, TRY_CAST(ech_comm_suisse AS INT) AS from_switzerland_mw, TRY_CAST(ech_comm_allemagne_belgique AS INT) AS from_germany_belgium_mw, TRY_CAST(taux_co2 AS INT) AS co2_g_kwh, false AS checked
  FROM '${dir}/recent.parquet' WHERE consommation IS NOT NULL AND CAST(date AS DATE) > $last_checked
) p
ORDER BY date, time;
