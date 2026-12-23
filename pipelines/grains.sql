-- Soy, corn, wheat and other grains on their way to the world, from the US
-- agriculture department's open transport data (agtransport.usda.gov):
--   us_grain_sales       what each country has bought of US soy, corn and wheat, week by
--                        week since 1999, shipped or not
--   us_grain_cargoes     every lot of US grain inspected for export since 1983
--   us_grain_vessels     ships loading and due at US and Vancouver grain ports by week
--   us_grain_prices      cash prices of soy, corn and wheat at US markets by week and how
--                        far they are from the futures (basis)
--   brazil_soy_costs     what it costs to take Brazilian soy from the farm to Shanghai
--                        and Hamburg, by quarter since 2006
--   brazil_grain_trade   Brazil's exports and imports of soy, its meal and oil, corn,
--                        wheat, rice and beans by month, country and state since 1997,
--                        from the trade ministry's figures in trade_monthly
-- Everything is in tonnes and dollars a tonne. Prices there that come from private
-- services or trade associations are left out. In us_grain_sales a week over which the
-- marketing year turns has two rows a country (`season_turn`), one of each season: add
-- the week's shipments, but not the balances. US government work, public domain;
-- Brazil's trade, Brazilian federal open data.

LOAD INTO 's3://vent-data/serve/us_grain_sales.parquet' REPLACE AS
SELECT s.commodity, NULLIF(s."type", '') AS class, s.country, CAST(substr(s."date", 1, 10) AS DATE) AS week_ending, s.myear AS season,
       CASE upper(s.my) WHEN 'ENDING MY' THEN 'ending' WHEN 'STARTING MY' THEN 'starting' END AS season_turn,
       TRY_CAST(s.wkexportscmy AS DOUBLE) AS shipped_week_t, TRY_CAST(s.accexportscmy AS DOUBLE) AS shipped_season_t,
       TRY_CAST(s.outsalescmy AS DOUBLE) AS sold_not_shipped_t, TRY_CAST(s.netsalescmy AS DOUBLE) AS net_sales_week_t, TRY_CAST(s.totcommcmy AS DOUBLE) AS committed_season_t,
       TRY_CAST(s.outsalesnmy AS DOUBLE) AS next_season_sold_t, TRY_CAST(s.netsalesnmy AS DOUBLE) AS next_season_net_sales_week_t, now() AS fetched_at
FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/wnn7-29tu.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) s
ORDER BY commodity, week_ending, country, class;

LOAD INTO 's3://vent-data/serve/us_grain_cargoes.parquet' REPLACE AS
SELECT lower(c.grain) AS grain, NULLIF(c.class, '') AS class, NULLIF(c.grade, '') AS grade, CAST(substr(c."date", 1, 10) AS DATE) AS week_ending, CAST(substr(c.cert_date, 1, 10) AS DATE) AS inspected_on,
       c.destination, c.port, NULLIF(c.state, '') AS state, lower(c.type_carrier_text) AS carrier, NULLIF(c.carrier_name, '') AS carrier_name, TRY_CAST(c.mt AS DOUBLE) AS tonnes, now() AS fetched_at
FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/sruw-w49i.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) c
ORDER BY grain, week_ending, destination;

LOAD INTO 's3://vent-data/serve/us_grain_vessels.parquet' REPLACE AS
SELECT CAST(substr(v."date", 1, 10) AS DATE) AS week_ending, CASE v.port WHEN 'PNW' THEN 'Pacific Northwest' WHEN 'Gulf' THEN 'US Gulf' ELSE v.port END AS port,
       TRY_CAST(v.in_port AS INT) AS in_port, TRY_CAST(v.loaded_7_days AS INT) AS loaded_last_7_days, TRY_CAST(v.due_10_days AS INT) AS due_next_10_days, now() AS fetched_at
FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/vh5k-mnyv.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) v
ORDER BY port, week_ending;

LOAD INTO 's3://vent-data/serve/us_grain_prices.parquet' REPLACE AS
WITH bushels (commodity, a_tonne) AS (VALUES ('Corn', 39.3679), ('Soybeans', 36.7437), ('Hard Red Winter Wheat', 36.7437), ('Hard Red Spring Wheat', 36.7437), ('Soft Red Winter Wheat', 36.7437), ('Soft White Winter Wheat', 36.7437), ('Durum Wheat', 36.7437)),
p AS (
  SELECT "date" AS day, market_name, market_type, commodity, CAST(bid AS DOUBLE) AS bid
  FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/g92w-8cn7.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) a
  WHERE source LIKE 'USDA AMS%' AND source NOT LIKE '%Associates%'
),
b AS (
  SELECT "date" AS day, market_name, market_type, commodity, contract_month, CAST(basis AS DOUBLE) AS basis
  FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/v85y-3hep.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) a
  WHERE source LIKE 'USDA AMS%' AND source NOT LIKE '%Associates%'
)
SELECT p.commodity, p.market_name AS market, CASE p.market_type WHEN 'Elevator Bid' THEN 'paid at the elevator' ELSE 'delivered in 30 days' END AS price_kind, CAST(substr(p.day, 1, 10) AS DATE) AS week_ending,
       p.bid AS usd_bushel, round(p.bid * u.a_tonne, 2) AS usd_tonne, b.basis AS basis_usd_bushel, round(b.basis * u.a_tonne, 2) AS basis_usd_tonne, b.contract_month AS basis_contract, now() AS fetched_at
FROM p JOIN bushels u ON u.commodity = p.commodity
LEFT JOIN b ON b.day = p.day AND b.market_name = p.market_name AND b.market_type = p.market_type AND b.commodity = p.commodity
ORDER BY commodity, market, week_ending;

LOAD INTO 's3://vent-data/serve/brazil_soy_costs.parquet' REPLACE AS
SELECT CAST(c.year AS INT) AS year, CAST(c.quarter AS INT) AS quarter, c.port AS route, c.destination, TRY_CAST(c.farm_value AS DOUBLE) AS farm_price_usd_t,
       TRY_CAST(c.truck AS DOUBLE) AS truck_usd_t, TRY_CAST(c.rail AS DOUBLE) AS rail_usd_t, TRY_CAST(c.barge AS DOUBLE) AS barge_usd_t, TRY_CAST(c.ocean AS DOUBLE) AS ocean_usd_t,
       TRY_CAST(c.total_transportation_costs AS DOUBLE) AS transport_usd_t, TRY_CAST(c.landed_cost AS DOUBLE) AS landed_usd_t, now() AS fetched_at
FROM (SELECT * FROM 'https://agtransport.usda.gov/resource/j7xv-dz9h.csv?$limit=5000000&$order=:id' WITH (format = 'csv', all_varchar = true)) c
ORDER BY destination, route, year, quarter;

LOAD INTO 's3://vent-data/serve/brazil_grain_trade.parquet' REPLACE AS
WITH t AS (
  SELECT CASE WHEN ncm LIKE '1201%' THEN 'soybeans' WHEN ncm LIKE '2304%' THEN 'soybean meal' WHEN ncm LIKE '1507%' THEN 'soybean oil' WHEN ncm LIKE '1005%' THEN 'corn' WHEN ncm LIKE '1001%' THEN 'wheat'
              WHEN ncm LIKE '1006%' THEN 'rice' ELSE 'beans' END AS product,
         flow, month, country_code, uf, sum(kg) AS kg, sum(usd) AS usd
  FROM 's3://vent-data/serve/trade_monthly/'
  WHERE ncm LIKE '1201%' OR ncm LIKE '2304%' OR ncm LIKE '1507%' OR ncm LIKE '1005%' OR ncm LIKE '1001%' OR ncm LIKE '1006%' OR ncm LIKE '07133%'
  GROUP BY product, flow, month, country_code, uf
)
SELECT t.product, t.flow, t.month, c.name_en AS country, t.uf, t.kg / 1000.0 AS tonnes, t.usd, now() AS fetched_at
FROM t LEFT JOIN 's3://vent-data/serve/trade_country_names.parquet' c ON c.country_code = t.country_code
ORDER BY product, flow, month, country, uf;
