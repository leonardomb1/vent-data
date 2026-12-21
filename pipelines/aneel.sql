-- ANEEL, the electricity regulator:
--   aneel_plants    every power plant it licensed: fuel, phase (running, being
--                   built, not started), capacity, place, dates and owners
--   aneel_tariffs   what each distributor may charge each kind of customer since
--                   2010: TUSD (the grid) and TE (the energy), before taxes
--   aneel_flags     the tariff flag of each month since 2015 and what it adds
--   aneel_rooftop   small generation at homes and businesses (mostly rooftop
--                   solar): how many and how much, by city, month and customer
-- Each file is whole, so each table is replaced. They are downloaded first
-- (windmill/fetch/aneel.ts), by the relay in Brazil. Rooftop units are counted
-- here because the file names their owners; a plant's owners are kept only where
-- they read as companies. ANEEL open data, ODbL.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/aneel_plants/' WITH (format = 'delta') REPLACE AS
SELECT p."CodCEG" AS aneel_code,
       trim(p."NomEmpreendimento") AS plant,
       NULLIF(p."SigUFPrincipal", '') AS uf,
       p."SigTipoGeracao" AS type,
       CASE p."DscFaseUsina" WHEN 'Operação' THEN 'running' WHEN 'Construção' THEN 'being built' WHEN 'Construção não iniciada' THEN 'not started' ELSE p."DscFaseUsina" END AS phase,
       trim(p."DscOrigemCombustivel") AS origin,
       trim(p."NomFonteCombustivel") AS fuel,
       p."DscTipoOutorga" AS licence,
       CAST(NULLIF(p."DatEntradaOperacao", '') AS DATE) AS started_on,
       CAST(NULLIF(replace(p."MdaPotenciaOutorgadaKw", ',', '.'), '') AS DOUBLE) AS licensed_kw,
       CAST(NULLIF(replace(p."MdaPotenciaFiscalizadaKw", ',', '.'), '') AS DOUBLE) AS inspected_kw,
       CAST(NULLIF(replace(p."MdaGarantiaFisicaKw", ',', '.'), '') AS DOUBLE) AS firm_kw,
       CAST(NULLIF(replace(p."NumCoordNEmpreendimento", ',', '.'), '') AS DOUBLE) AS latitude,
       CAST(NULLIF(replace(p."NumCoordEEmpreendimento", ',', '.'), '') AS DOUBLE) AS longitude,
       CAST(NULLIF(p."DatFimVigencia", '') AS DATE) AS licence_ends_on,
       trim(p."DscMuninicpios") AS municipalities,
       CASE WHEN regexp_matches(upper(p."DscPropriRegimePariticipacao"), '(S[./]?A\b|LTDA|EIRELI|\bSPE\b|COOPERATIVA|ENERG|COMPANHIA|\bCIA\b|INDÚSTRIA|INDUSTRIA)') THEN trim(p."DscPropriRegimePariticipacao") END AS owners,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/plants.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) p;
LOAD INTO 's3://vent-data/serve/aneel_plants.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/aneel_plants/' ORDER BY uf, type, plant;

LOAD INTO 's3://vent-data/lake/aneel_tariffs/' WITH (format = 'delta') REPLACE AS
SELECT t."SigAgente" AS distributor,
       lpad(CAST(t."NumCNPJDistribuidora" AS VARCHAR), 14, '0') AS cnpj,
       t."DatInicioVigencia" AS valid_from,
       t."DatFimVigencia" AS valid_to,
       CASE t."DscBaseTarifaria" WHEN 'Tarifa de Aplicação' THEN 'charged' WHEN 'Base Econômica' THEN 'economic base' ELSE t."DscBaseTarifaria" END AS basis,
       t."DscSubGrupo" AS subgroup,
       t."DscModalidadeTarifaria" AS plan,
       NULLIF(t."DscClasse", 'Não se aplica') AS customer_class,
       NULLIF(t."DscSubClasse", 'Não se aplica') AS customer_subclass,
       NULLIF(t."DscDetalhe", 'Não se aplica') AS detail,
       NULLIF(t."NomPostoTarifario", 'Não se aplica') AS time_of_day,
       t."DscUnidadeTerciaria" AS unit,
       NULLIF(t."SigAgenteAcessante", 'Não se aplica') AS accessing_agent,
       t."VlrTUSD" AS tusd_brl,
       t."VlrTE" AS te_brl,
       t."DscREH" AS resolution,
       now() AS fetched_at
FROM '${dir}/tariffs.parquet' t;
LOAD INTO 's3://vent-data/serve/aneel_tariffs.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/aneel_tariffs/' ORDER BY distributor, valid_from, subgroup;

LOAD INTO 's3://vent-data/lake/aneel_flags/' WITH (format = 'delta') REPLACE AS
SELECT CAST(f."DatCompetencia" AS DATE) AS month,
       f."NomBandeiraAcionada" AS flag,
       CAST(replace(f."VlrAdicionalBandeira", ',', '.') AS DOUBLE) AS extra_brl_mwh,
       now() AS fetched_at
FROM (SELECT * FROM '${dir}/flags.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f;
LOAD INTO 's3://vent-data/serve/aneel_flags.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/aneel_flags/' ORDER BY month;

LOAD INTO 's3://vent-data/lake/aneel_rooftop/' WITH (format = 'delta') REPLACE AS
SELECT CAST(g."CodMunicipioIbge" AS INT) AS municipality_id,
       max(g."SigUF") AS uf,
       CAST(date_trunc('month', g."DthAtualizaCadastralEmpreend") AS DATE) AS month,
       g."SigTipoGeracao" AS type,
       trim(g."DscClasseConsumo") AS customer_class,
       g."SigAgente" AS distributor,
       count(*) AS units,
       sum(g."QtdUCRecebeCredito") AS customers_credited,
       sum(g."MdaPotenciaInstaladaKW") AS capacity_kw,
       now() AS fetched_at
FROM '${dir}/rooftop.parquet' g
GROUP BY g."CodMunicipioIbge", CAST(date_trunc('month', g."DthAtualizaCadastralEmpreend") AS DATE), g."SigTipoGeracao", trim(g."DscClasseConsumo"), g."SigAgente";
LOAD INTO 's3://vent-data/serve/aneel_rooftop.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/aneel_rooftop/' ORDER BY municipality_id, month;
