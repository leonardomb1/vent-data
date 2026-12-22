-- Brazil's foreign trade in goods since 1997, from the ministry's Comex Stat raw
-- data (MDIC, Secex):
--   trade_monthly   each month's exports and imports by product (NCM, 8 digits),
--                   country and state: weight, quantity, dollars; one file a year
--   trade_products  the same by month and product alone, all years in one file
--   trade_states    the same by month, state and country alone
--   trade_cities    each month's exports and imports by city, product group (SH4)
--                   and country: weight and dollars; one file a year
--   trade_ports     each month's exports and imports by customs office (a port, an
--                   airport, a border), way of transport, product group (SH4) and
--                   country; one file a year
--   trade_ncm       what each NCM code is, and its groups (SH6, SH4, SH2)
--   trade_country_names  each country's code and names
-- The ministry republishes this year's and last year's files as it corrects them,
-- so a year is replaced whole. The files are downloaded and checked against its
-- totals first (windmill/fetch/foreign_trade.ts). Only trade_ports keeps the
-- customs office, the one that cleared the goods. Values are FOB, in
-- current dollars; an export's state is where the goods were made or grown, an
-- import's where the buyer is. A city is the seat of the company that exported or
-- imported, not where the goods were made. The city files number the states their
-- own way (São Paulo 34, Mato Grosso do Sul 52, Goiás 53, Distrito Federal 54), so
-- a city is found by its state and its code's last five digits, which are
-- IBGE's. Brazilian federal open data.

-- The folder of the downloaded files, and the years in it.
PARAM dir STRING;
PARAM first_year INT;
PARAM last_year INT;

FOR EACH ROW OF (
  SELECT CAST($first_year + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - $first_year + 1 AS INT))
) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/trade_monthly/${y}.parquet' REPLACE AS
  WITH t AS (
    SELECT 'export' AS flow, CO_MES, CO_NCM, CO_PAIS, SG_UF_NCM, QT_ESTAT, KG_LIQUIDO, VL_FOB, CAST(NULL AS VARCHAR) AS VL_FRETE, CAST(NULL AS VARCHAR) AS VL_SEGURO
    FROM '${dir}/EXP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
    UNION ALL
    SELECT 'import', CO_MES, CO_NCM, CO_PAIS, SG_UF_NCM, QT_ESTAT, KG_LIQUIDO, VL_FOB, VL_FRETE, VL_SEGURO
    FROM '${dir}/IMP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
  )
  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(CO_MES AS INT), 1) AS month, flow,
         CO_NCM AS ncm, CO_PAIS AS country_code, SG_UF_NCM AS uf,
         sum(CAST(KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(QT_ESTAT AS BIGINT)) AS quantity, sum(CAST(VL_FOB AS BIGINT)) AS usd,
         sum(CAST(VL_FRETE AS BIGINT)) AS freight_usd, sum(CAST(VL_SEGURO AS BIGINT)) AS insurance_usd,
         now() AS fetched_at
  FROM t
  GROUP BY CO_MES, flow, CO_NCM, CO_PAIS, SG_UF_NCM
  ORDER BY ncm, flow, month;
  LOAD INTO 's3://vent-data/serve/trade_cities/${y}.parquet' REPLACE AS
  WITH t AS (
    SELECT 'export' AS flow, CO_MES, SH4, CO_PAIS, SG_UF_MUN, CO_MUN, KG_LIQUIDO, VL_FOB
    FROM '${dir}/EXP_${y}_MUN.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
    UNION ALL
    SELECT 'import', CO_MES, SH4, CO_PAIS, SG_UF_MUN, CO_MUN, KG_LIQUIDO, VL_FOB
    FROM '${dir}/IMP_${y}_MUN.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
  ),
  cities AS (
    SELECT municipality_id, uf, municipality_id % 100000 AS tail FROM 's3://vent-data/lake/municipalities/'
  )
  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(t.CO_MES AS INT), 1) AS month, t.flow,
         c.municipality_id, t.SG_UF_MUN AS uf, t.SH4 AS sh4, t.CO_PAIS AS country_code,
         sum(CAST(t.KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(t.VL_FOB AS BIGINT)) AS usd,
         now() AS fetched_at
  FROM t LEFT JOIN cities c ON c.uf = t.SG_UF_MUN AND c.tail = CAST(t.CO_MUN AS INT) % 100000
  GROUP BY t.CO_MES, t.flow, c.municipality_id, t.SG_UF_MUN, t.SH4, t.CO_PAIS
  ORDER BY municipality_id, flow, month;
  LOAD INTO 's3://vent-data/serve/trade_ports/${y}.parquet' REPLACE AS
  WITH t AS (
    SELECT 'export' AS flow, CO_MES, CO_NCM, CO_PAIS, CO_VIA, CO_URF, KG_LIQUIDO, VL_FOB
    FROM '${dir}/EXP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
    UNION ALL
    SELECT 'import', CO_MES, CO_NCM, CO_PAIS, CO_VIA, CO_URF, KG_LIQUIDO, VL_FOB
    FROM '${dir}/IMP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)
  ),
  offices AS (
    SELECT CO_URF, trim(regexp_replace(NO_URF, '^[0-9]+ *- *', '')) AS office
    FROM (SELECT * FROM '${dir}/offices.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) o
  )
  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(t.CO_MES AS INT), 1) AS month, t.flow, t.CO_URF AS office_code, max(o.office) AS office,
         CASE t.CO_VIA WHEN '01' THEN 'sea'
         WHEN '02' THEN 'river'
         WHEN '03' THEN 'lake'
         WHEN '04' THEN 'air'
         WHEN '05' THEN 'post'
         WHEN '06' THEN 'rail'
         WHEN '07' THEN 'road'
         WHEN '08' THEN 'pipeline or power line'
         WHEN '14' THEN 'pipeline or power line'
         WHEN '09' THEN 'own power'
         WHEN '10' THEN 'on paper only'
         WHEN '11' THEN 'courier'
         WHEN '12' THEN 'carried by hand'
         WHEN '13' THEN 'towed'
         WHEN '15' THEN 'border neighbours'
         ELSE 'not declared' END AS transport,
         substr(t.CO_NCM, 1, 4) AS sh4, t.CO_PAIS AS country_code,
         sum(CAST(t.KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(t.VL_FOB AS BIGINT)) AS usd, now() AS fetched_at
  FROM t LEFT JOIN offices o ON o.CO_URF = t.CO_URF
  GROUP BY t.CO_MES, t.flow, t.CO_URF, t.CO_VIA, substr(t.CO_NCM, 1, 4), t.CO_PAIS
  ORDER BY office_code, flow, sh4, month;
END FOR;

LOAD INTO 's3://vent-data/serve/trade_products.parquet' REPLACE AS
SELECT ncm, flow, month, sum(kg) AS kg, sum(quantity) AS quantity, sum(usd) AS usd, sum(freight_usd) AS freight_usd, sum(insurance_usd) AS insurance_usd,
       max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/trade_monthly/'
GROUP BY ncm, flow, month
ORDER BY ncm, flow, month;

LOAD INTO 's3://vent-data/serve/trade_states.parquet' REPLACE AS
SELECT uf, flow, month, country_code, sum(kg) AS kg, sum(usd) AS usd, max(fetched_at) AS fetched_at
FROM 's3://vent-data/serve/trade_monthly/'
GROUP BY uf, flow, month, country_code
ORDER BY uf, flow, month, country_code;

LOAD INTO 's3://vent-data/serve/trade_ncm.parquet' REPLACE AS
SELECT n.CO_NCM AS ncm, n.NO_NCM_POR AS name_pt, n.NO_NCM_ING AS name_en, trim(u.NO_UNID) AS quantity_unit,
       n.CO_SH6 AS sh6, g.NO_SH6_ING AS sh6_en, g.CO_SH4 AS sh4, g.NO_SH4_POR AS sh4_pt, g.NO_SH4_ING AS sh4_en,
       g.CO_SH2 AS sh2, g.NO_SH2_POR AS sh2_pt, g.NO_SH2_ING AS sh2_en, now() AS fetched_at
FROM (SELECT * FROM '${dir}/products.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) n
LEFT JOIN (SELECT * FROM '${dir}/groups.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) g ON g.CO_SH6 = n.CO_SH6
LEFT JOIN (SELECT * FROM '${dir}/units.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) u ON u.CO_UNID = n.CO_UNID
ORDER BY ncm;

LOAD INTO 's3://vent-data/serve/trade_country_names.parquet' REPLACE AS
SELECT CO_PAIS AS country_code, CO_PAIS_ISOA3 AS iso3, NO_PAIS AS name_pt, NO_PAIS_ING AS name_en, now() AS fetched_at
FROM (SELECT * FROM '${dir}/countries.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c
ORDER BY country_code;
