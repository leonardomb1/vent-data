-- CFTC Commitments of Traders, disaggregated, futures only: each Tuesday since
-- June 2006, how many contracts of each US commodity future producers, swap
-- dealers, funds (managed money) and other large traders hold, long and short;
-- merged by contract and day. Positions are in contracts of `contract_size`. US
-- government work, public domain.

-- Days back to refetch; 8000 loads everything.
PARAM days INT DEFAULT 60;

LET since = strftime(current_date - INTERVAL ($days) DAY, '%Y-%m-%d');

LOAD INTO 's3://vent-data/lake/cftc_positions/' WITH (format = 'delta') UPSERT ON (contract_code, date) AS
SELECT trim(c.cftc_contract_market_code) AS contract_code,
       CAST(substr(c.report_date_as_yyyy_mm_dd, 1, 10) AS DATE) AS date,
       trim(c.market_and_exchange_names) AS market,
       trim(c.commodity_name) AS commodity,
       trim(c.commodity_subgroup_name) AS commodity_group,
       trim(c.contract_units) AS contract_size,
       CAST(c.open_interest_all AS BIGINT) AS open_interest,
       CAST(c.prod_merc_positions_long AS BIGINT) AS producers_long,
       CAST(c.prod_merc_positions_short AS BIGINT) AS producers_short,
       CAST(c.swap_positions_long_all AS BIGINT) AS swap_dealers_long,
       CAST(c.swap__positions_short_all AS BIGINT) AS swap_dealers_short,
       CAST(c.m_money_positions_long_all AS BIGINT) AS funds_long,
       CAST(c.m_money_positions_short_all AS BIGINT) AS funds_short,
       CAST(c.other_rept_positions_long AS BIGINT) AS others_long,
       CAST(c.other_rept_positions_short AS BIGINT) AS others_short,
       CAST(c.nonrept_positions_long_all AS BIGINT) AS small_long,
       CAST(c.nonrept_positions_short_all AS BIGINT) AS small_short,
       CAST(c.traders_tot_all AS INT) AS traders,
       now() AS fetched_at
FROM (SELECT * FROM 'https://publicreporting.cftc.gov/resource/72hh-3qpy.csv?$select=cftc_contract_market_code,report_date_as_yyyy_mm_dd,market_and_exchange_names,commodity_name,commodity_subgroup_name,contract_units,open_interest_all,prod_merc_positions_long,prod_merc_positions_short,swap_positions_long_all,swap__positions_short_all,m_money_positions_long_all,m_money_positions_short_all,other_rept_positions_long,other_rept_positions_short,nonrept_positions_long_all,nonrept_positions_short_all,traders_tot_all&$where=report_date_as_yyyy_mm_dd%3E%3D%27${since}%27&$limit=1000000' WITH (format = 'csv', all_varchar = true)) c;

LOAD INTO 's3://vent-data/serve/cftc_positions.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/cftc_positions/' ORDER BY commodity, contract_code, date;
