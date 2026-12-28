-- Everything that makes or stores power in Germany and must be registered, from
-- balcony panels to power stations (Marktstammdatenregister):
--   germany_power_units            each unit: source, size, where, since when; some
--                                  ten million, seven of them solar
--   germany_power_by_municipality  the same added up by municipality, source and
--                                  year of start: units, kW, batteries' kWh
-- The register hides where private people's small units stand but for their postal
-- code. Names of units and wind parks are given from 100 kW up only, as small ones
-- are often called after their owner, and operators only when they are companies or
-- public bodies. The register withholds the town of large power stations. Pumped
-- storage gives its lake's whole energy at each turbine, and some of the lakes are
-- in Austria: do not add that up. faces, technology, building_use and the like are the register's
-- German words. Downloaded and read first (windmill/fetch/germany_power_units.ts).
-- Data licence Germany, attribution 2.0, Bundesnetzagentur.

-- The folder of the sheets, and the day of the register.
PARAM dir STRING;
PARAM as_of DATE;

LOAD INTO 's3://vent-data/serve/germany_power_units.parquet' REPLACE AS
SELECT u.unit_id, CASE u.source WHEN 'Solare Strahlungsenergie' THEN 'solar' WHEN 'Speicher' THEN CASE u.technology WHEN 'Pumpspeicher' THEN 'pumped storage' WHEN 'Batterie' THEN 'battery' ELSE 'other storage' END WHEN 'Wind' THEN CASE WHEN u.wind_place LIKE '%See' THEN 'offshore wind' ELSE 'onshore wind' END WHEN 'Wasser' THEN 'hydro' WHEN 'Biomasse' THEN 'biomass'
         WHEN 'Erdgas' THEN 'natural gas' WHEN 'Steinkohle' THEN 'hard coal' WHEN 'Braunkohle' THEN 'brown coal' WHEN 'Mineralölprodukte' THEN 'oil' WHEN 'Kernenergie' THEN 'nuclear' WHEN 'Geothermie' THEN 'geothermal' WHEN 'nicht biogener Abfall' THEN 'waste' WHEN 'andere Gase' THEN 'other gases' WHEN 'Grubengas' THEN 'mine gas' WHEN 'Klärschlamm' THEN 'sewage sludge' WHEN 'Wärme' THEN 'heat' WHEN 'Wasserstoff' THEN 'hydrogen' WHEN 'Solarthermie' THEN 'solar heat' WHEN 'Druck aus Gasleitungen' THEN 'gas pipe pressure' WHEN 'Druck aus Wasserleitungen' THEN 'water pipe pressure' WHEN '2494' THEN 'nuclear' ELSE lower(u.source) END AS source,
       CASE u.status WHEN 'In Betrieb' THEN 'running' WHEN 'In Planung' THEN 'planned' WHEN 'Vorübergehend stillgelegt' THEN 'stopped for now' WHEN 'Endgültig stillgelegt' THEN 'closed' ELSE u.status END AS status,
       NULLIF(u.state, '') AS state, NULLIF(u.district, '') AS district, NULLIF(u.municipality, '') AS municipality, NULLIF(u.municipality_id, '') AS municipality_id, NULLIF(u.postal_code, '') AS postal_code,
       TRY_CAST(NULLIF(u.started, '') AS DATE) AS started, TRY_CAST(NULLIF(u.planned, '') AS DATE) AS planned, TRY_CAST(NULLIF(u.retired, '') AS DATE) AS closed, TRY_CAST(NULLIF(u.registered, '') AS DATE) AS registered,
       TRY_CAST(u.gross_kw AS DOUBLE) AS gross_kw, TRY_CAST(u.net_kw AS DOUBLE) AS net_kw, b.kwh AS storage_kwh, NULLIF(u.name, '') AS name, replace(o.name, '＆', '&') AS operator, NULLIF(u.operator_id, '') AS operator_id,
       CASE u.solar_kind WHEN 'Gebäudesolaranlage' THEN 'on a building' WHEN 'Freiflächensolaranlage' THEN 'on the ground' WHEN 'Steckerfertige Solaranlage (sog. Balkonkraftwerk)' THEN 'balcony' ELSE NULLIF(u.solar_kind, '') END AS solar_kind,
       TRY_CAST(u.modules AS INT) AS modules, NULLIF(u.faces, '') AS faces, NULLIF(u.building_use, '') AS building_use, NULLIF(u.maker, '') AS maker, NULLIF(u.model, '') AS model, TRY_CAST(u.hub_m AS DOUBLE) AS hub_m, TRY_CAST(u.rotor_m AS DOUBLE) AS rotor_m, NULLIF(u.wind_park, '') AS wind_park,
       NULLIF(u.fuel, '') AS fuel, NULLIF(u.technology, '') AS technology, NULLIF(u.battery, '') AS battery, u.checked = 'Geprüft' AS checked, TRY_CAST(NULLIF(u.latitude, '') AS DOUBLE) AS latitude, TRY_CAST(NULLIF(u.longitude, '') AS DOUBLE) AS longitude, $as_of AS as_of, now() AS fetched_at
FROM (SELECT * FROM '${dir}/u_*.csv' WITH (format = 'csv', all_varchar = true)) u
LEFT JOIN (SELECT unit_id, sum(CAST(kwh AS DOUBLE)) AS kwh FROM (SELECT * FROM '${dir}/b_*.csv' WITH (format = 'csv', all_varchar = true)) x GROUP BY unit_id) b ON b.unit_id = u.unit_id
LEFT JOIN (SELECT operator_id, max(name) AS name FROM (SELECT * FROM '${dir}/o_*.csv' WITH (format = 'csv', all_varchar = true)) x GROUP BY operator_id) o ON o.operator_id = u.operator_id
ORDER BY source, municipality_id, unit_id;

LOAD INTO 's3://vent-data/serve/germany_power_by_municipality.parquet' REPLACE AS
SELECT municipality_id, max(municipality) AS municipality, max(district) AS district, max(state) AS state, source, status, year(COALESCE(started, planned)) AS year, count(*) AS units, sum(net_kw) AS net_kw, sum(storage_kwh) AS storage_kwh, $as_of AS as_of, now() AS fetched_at
FROM 's3://vent-data/serve/germany_power_units.parquet'
GROUP BY municipality_id, source, status, year(COALESCE(started, planned))
ORDER BY municipality_id, source, status, year;
