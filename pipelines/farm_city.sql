-- What each Brazilian city grows and raises, year by year since 1974, IBGE's surveys
-- of crops (PAM), herds and animal products (PPM): farm_city, one serving file a
-- year. `kind` is crop, herd or animal product. A crop's area is in hectares, its
-- quantity in `unit` (mostly tonnes; thousands of fruits for some, and in fruits'
-- first decades for more) and its yield in kg per hectare, or fruits. Values are in
-- reais of the year, null before 1994, when the currency was another. Coffee has its total and
-- its two kinds, and pigs and chickens a total and a part: do not add those up. A
-- city without the product has no row. IBGE's SIDRA (tables 5457, 3939 and 74),
-- which answers 100,000 values at most, so crops come four at a time. A year comes
-- out each September. Brazilian federal open data.

-- The years to fetch; 0 for the last two IBGE may have.
PARAM from_year INT DEFAULT 0;
PARAM to_year INT DEFAULT 0;

LET y0 = CASE WHEN $from_year = 0 THEN CAST(strftime(current_date - INTERVAL 9 MONTH, '%Y') AS INT) - 1 ELSE $from_year END;
LET y1 = CASE WHEN $to_year = 0 THEN CAST(strftime(current_date - INTERVAL 9 MONTH, '%Y') AS INT) ELSE $to_year END;

FOR EACH ROW OF (
  SELECT CAST(y.range AS VARCHAR) AS year, CAST(g.n AS VARCHAR) AS n, g.crops
  FROM RANGE($y0, $y1 + 1) y CROSS JOIN (
    VALUES (1, '40129,40092,83388,45982'), (2, '83399,40329,83389,40130'), (3, '40099,40100,40101,40102'), (4, '40103,40131,40136,40104'),
         (5, '40105,40137,40468,40138'), (6, '40139,40140,40141,40330'), (7, '40106,40331,83390,40142'), (8, '40143,40107,83391,40108'),
         (9, '40109,40144,83392,40145'), (10, '83400,40146,40147,40110'), (11, '40111,40112,40148,40113'), (12, '83395,40114,40149,83401'),
         (13, '40150,83393,40115,40151'), (14, '40152,40116,40260,40117'), (15, '40261,40118,40119,40262'), (16, '40263,40264,40120,40121'),
         (17, '40122,83394,83396,40265'), (18, '40266,40267,40268,40269'), (19, '83397,40123,83398,40270'), (20, '40124,40125,40271,40126'),
         (21, '40127,40128,40272,40273'), (22, '40274')
  ) AS g(n, crops)
  ORDER BY y.range DESC, g.n
) AS (year, n, crops)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/farm_city/${year}/crops_${n}.parquet' REPLACE AS
  SELECT CAST("D3C" AS INT) AS year, CAST("D1C" AS INT) AS municipality_id, 'crop' AS kind, CAST("D4C" AS INT) AS product_id, "D4N" AS product,
         max(CASE WHEN "D2C" = '8331' THEN try_cast("V" AS DOUBLE) END) AS planted_ha, max(CASE WHEN "D2C" = '216' THEN try_cast("V" AS DOUBLE) END) AS harvested_ha,
         max(CASE WHEN "D2C" = '214' THEN try_cast("V" AS DOUBLE) END) AS quantity, max(CASE WHEN "D2C" = '214' THEN "MN" END) AS unit,
         max(CASE WHEN "D2C" = '215' AND "MN" = 'Mil Reais' THEN try_cast("V" AS DOUBLE) END) * 1000 AS value_brl, now() AS fetched_at
  FROM 'https://apisidra.ibge.gov.br/values/t/5457/n6/all/v/8331,216,214,215/p/${year}/c782/${crops}?formato=json' WITH (format = 'json')
  WHERE "NC" = '6' AND try_cast("V" AS DOUBLE) IS NOT NULL
  GROUP BY "D3C", "D1C", "D4C", "D4N";
END FOR;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS year FROM RANGE($y0, $y1 + 1) ORDER BY range DESC) AS (year)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/farm_city/${year}/herds.parquet' REPLACE AS
  SELECT CAST("D3C" AS INT) AS year, CAST("D1C" AS INT) AS municipality_id, 'herd' AS kind, CAST("D4C" AS INT) AS product_id, "D4N" AS product,
         CAST(NULL AS DOUBLE) AS planted_ha, CAST(NULL AS DOUBLE) AS harvested_ha, try_cast("V" AS DOUBLE) AS quantity, "MN" AS unit, CAST(NULL AS DOUBLE) AS value_brl, now() AS fetched_at
  FROM 'https://apisidra.ibge.gov.br/values/t/3939/n6/all/v/105/p/${year}/c79/all?formato=json' WITH (format = 'json')
  WHERE "NC" = '6' AND try_cast("V" AS DOUBLE) IS NOT NULL;
  LOAD INTO 's3://vent-data/lake/farm_city/${year}/animal_products.parquet' REPLACE AS
  SELECT CAST("D3C" AS INT) AS year, CAST("D1C" AS INT) AS municipality_id, 'animal product' AS kind, CAST("D4C" AS INT) AS product_id, "D4N" AS product,
         CAST(NULL AS DOUBLE) AS planted_ha, CAST(NULL AS DOUBLE) AS harvested_ha,
         max(CASE WHEN "D2C" = '106' THEN try_cast("V" AS DOUBLE) END) AS quantity, max(CASE WHEN "D2C" = '106' THEN "MN" END) AS unit,
         max(CASE WHEN "D2C" = '215' AND "MN" = 'Mil Reais' THEN try_cast("V" AS DOUBLE) END) * 1000 AS value_brl, now() AS fetched_at
  FROM 'https://apisidra.ibge.gov.br/values/t/74/n6/all/v/106,215/p/${year}/c80/2682,2685,2686,2687,2683,2684?formato=json' WITH (format = 'json')
  WHERE "NC" = '6' AND try_cast("V" AS DOUBLE) IS NOT NULL
  GROUP BY "D3C", "D1C", "D4C", "D4N";
  LOAD INTO 's3://vent-data/serve/farm_city/${year}.parquet' REPLACE AS
  SELECT f.year, f.municipality_id, m.municipality, m.uf, f.kind, f.product_id, f.product, f.planted_ha, f.harvested_ha, f.quantity, f.unit,
         CASE WHEN f.kind = 'crop' AND f.harvested_ha > 0 THEN round(1000.0 * f.quantity / f.harvested_ha, 0) END AS yield_kg_ha, f.value_brl, f.fetched_at
  FROM 's3://vent-data/lake/farm_city/${year}/' f JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = f.municipality_id
  WHERE f.quantity > 0 OR f.planted_ha > 0 OR f.value_brl > 0
  ORDER BY f.kind, f.product_id, f.municipality_id;
END FOR;
