-- The World Bank's commodity prices (the Pink Sheet): the monthly average price of
-- 70 goods since 1960, oil, gas, coal, metals, grains, coffee, sugar, meat, timber,
-- fertilizers, in dollars of the time, and its gas index. The spreadsheet has a
-- column a good, with its name and unit on top, read from there: the load stops
-- when a column is added, until it is listed here. The file is whole, so the table
-- is replaced; its link is found first by windmill/fetch/commodity_prices.ts. World
-- Bank, CC BY 4.0 (Data Catalog 0038238).

-- The downloaded spreadsheet.
PARAM file STRING;

LOAD INTO 's3://vent-data/lake/commodity_prices/' WITH (format = 'delta') REPLACE AS
WITH c AS (
  SELECT u.month, u.col, trim(u.cell) AS cell
  FROM (SELECT A AS month, * EXCLUDE (A) FROM IDENTIFIER($file) WITH (format = 'xlsx', sheet = 'Monthly Prices', header = false, range = 'A5:BT5000')) p
  UNPIVOT (cell FOR col IN (B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD, AE, AF, AG, AH, AI, AJ, AK, AL, AM, AN, AO, AP, AQ, AR, AS, AT, AU, AV, AW, AX, AY, AZ, BA, BB, BC, BD, BE, BF, BG, BH, BI, BJ, BK, BL, BM, BN, BO, BP, BQ, BR, BS, BT)) AS u
),
h AS (
  SELECT col, trim(replace(max(CASE WHEN NOT regexp_matches(cell, '^[(].*[)]$') THEN cell END), '**', '')) AS name,
         max(CASE WHEN regexp_matches(cell, '^[(].*[)]$') THEN translate(cell, '()', '') END) AS unit
  FROM c WHERE month IS NULL
  GROUP BY col
)
SELECT h.name AS commodity,
       CASE WHEN h.name IN ('Crude oil, average', 'Crude oil, Brent', 'Crude oil, Dubai', 'Crude oil, WTI', 'Coal, Australian', 'Coal, South African', 'Natural gas, US', 'Natural gas, Europe', 'Liquefied natural gas, Japan', 'Natural gas index') THEN 'Energy'
            WHEN h.name IN ('Cocoa', 'Coffee, Arabica', 'Coffee, Robusta', 'Tea, avg 3 auctions', 'Tea, Colombo', 'Tea, Kolkata', 'Tea, Mombasa') THEN 'Beverages'
            WHEN h.name IN ('Coconut oil', 'Groundnuts', 'Fish meal', 'Groundnut oil', 'Palm oil', 'Palm kernel oil', 'Soybeans', 'Soybean oil', 'Soybean meal', 'Rapeseed oil', 'Sunflower oil') THEN 'Oils and meals'
            WHEN h.name IN ('Barley', 'Maize', 'Sorghum', 'Rice, Thai 5%', 'Rice, Thai 25%', 'Rice, Thai A.1', 'Rice, Viet Namese 5%', 'Wheat, US SRW', 'Wheat, US HRW') THEN 'Grains'
            WHEN h.name IN ('Banana, Europe', 'Banana, US', 'Orange', 'Beef', 'Chicken', 'Lamb', 'Shrimps, Mexican', 'Sugar, EU', 'Sugar, US', 'Sugar, world') THEN 'Other food'
            WHEN h.name IN ('Tobacco, US import u.v.', 'Logs, Cameroon', 'Logs, Malaysian', 'Sawnwood, Cameroon', 'Sawnwood, Malaysian', 'Plywood', 'Cotton, A Index', 'Rubber, TSR20', 'Rubber, RSS3') THEN 'Raw materials'
            WHEN h.name IN ('Phosphate rock', 'DAP', 'TSP', 'Urea', 'Potassium chloride') THEN 'Fertilizers'
            WHEN h.name IN ('Aluminum', 'Iron ore, cfr spot', 'Copper', 'Lead', 'Tin', 'Nickel', 'Zinc') THEN 'Metals and ores'
            WHEN h.name IN ('Gold', 'Platinum', 'Silver') THEN 'Precious metals'
            ELSE CAST(CAST('new series ' || h.name || ', give it a group' AS INT) AS VARCHAR) END AS commodity_group,
       make_date(CAST(substr(c.month, 1, 4) AS INT), CAST(substr(c.month, 6, 2) AS INT), 1) AS month,
       CAST(c.cell AS DOUBLE) AS price,
       CASE h.unit WHEN '$/bbl' THEN 'USD per barrel' WHEN '$/mt' THEN 'USD per tonne' WHEN '$/kg' THEN 'USD per kg' WHEN '$/mmbtu' THEN 'USD per million Btu'
                   WHEN '$/troy oz' THEN 'USD per troy ounce' WHEN '$/cubic meter' THEN 'USD per m3' WHEN '$/dmtu' THEN 'USD per dry tonne'
                   WHEN 'cents/sheet' THEN 'US cents per sheet' ELSE h.unit END AS unit,
       now() AS fetched_at
FROM c JOIN h ON h.col = c.col
WHERE regexp_matches(c.month, '^[0-9]{4}M[0-9]{2}$') AND NOT regexp_matches(c.cell, '^[.… ]*$');
LOAD INTO 's3://vent-data/serve/commodity_prices.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/commodity_prices/' ORDER BY commodity, month;
