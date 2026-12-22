-- Brazil's consumer inflation, IPCA, item by item since 2012: some 400 goods and
-- services, their groups and the whole, for the country and 16 of its largest
-- cities: ipca_items. `change_pct` is the month's change, `weight_pct` the item's
-- share of what families spend; level 0 is the whole, 1 a group (food, housing...),
-- 2 a subgroup, 3 an item and 4 a part of one. Three months at a time, for IBGE
-- answers 100,000 values at most. The items changed in 2020: some of before have no
-- match after. IBGE's SIDRA (tables 7060 and 1419). Brazilian federal open data.

-- The table: 7060 from 2020 on, 1419 from 2012 to 2019.
PARAM source STRING DEFAULT '7060';
-- The months: the last three, or such as 202501-202503.
PARAM periods STRING DEFAULT 'last%203';

LOAD INTO 's3://vent-data/lake/ipca_items/' WITH (format = 'delta') UPSERT ON (month, area_id, item_id) AS
SELECT make_date(CAST(substr("D3C", 1, 4) AS INT), CAST(substr("D3C", 5, 2) AS INT), 1) AS month, CAST("D1C" AS INT) AS area_id,
       CASE WHEN "NC" = '1' THEN 'Brasil' ELSE trim(regexp_replace("D1N", ' *(- *|\()[A-Z]{2}\)?$', '')) END AS area, CAST("D4C" AS INT) AS item_id,
       CASE WHEN strpos("D4N", '.') > 0 THEN substr("D4N", 1, strpos("D4N", '.') - 1) ELSE '0' END AS item_code,
       CASE WHEN strpos("D4N", '.') > 0 THEN substr("D4N", strpos("D4N", '.') + 1) ELSE "D4N" END AS item,
       CASE WHEN strpos("D4N", '.') = 0 THEN 0 WHEN strpos("D4N", '.') = 2 THEN 1 WHEN strpos("D4N", '.') = 3 THEN 2 WHEN strpos("D4N", '.') = 5 THEN 3 ELSE 4 END AS level,
       max(CASE WHEN "D2C" = '63' THEN try_cast("V" AS DOUBLE) END) AS change_pct, max(CASE WHEN "D2C" = '69' THEN try_cast("V" AS DOUBLE) END) AS change_year_pct,
       max(CASE WHEN "D2C" = '2265' THEN try_cast("V" AS DOUBLE) END) AS change_12m_pct, max(CASE WHEN "D2C" = '66' THEN try_cast("V" AS DOUBLE) END) AS weight_pct, now() AS fetched_at
FROM 'https://apisidra.ibge.gov.br/values/t/${source}/n1/all/n7/all/n6/all/v/63,69,2265,66/p/${periods}/c315/all?formato=json' WITH (format = 'json')
WHERE "NC" IN ('1', '6', '7') AND try_cast("V" AS DOUBLE) IS NOT NULL
GROUP BY "D3C", "D1C", "NC", "D1N", "D4C", "D4N";

LOAD INTO 's3://vent-data/serve/ipca_items.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/ipca_items/' ORDER BY month, area_id, item_code;
