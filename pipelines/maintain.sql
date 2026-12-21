-- Upkeep of the vent-data lake, daily: each merge adds files to its Delta
-- table, so every table is compacted (delta_optimize), and files no version
-- within the table's retention (7 days) still names are deleted (delta_vacuum).
-- A merge that lands at the same moment makes one of the two commits fail; the
-- job's retry runs it again.

CALL delta_optimize('s3://vent-data/lake/capitals/');
CALL delta_optimize('s3://vent-data/lake/bcb_series/');
CALL delta_optimize('s3://vent-data/lake/bcb_sgs/');
CALL delta_optimize('s3://vent-data/lake/focus/');
CALL delta_optimize('s3://vent-data/lake/ptax/');
CALL delta_optimize('s3://vent-data/lake/cvm_fund_quotes/');
CALL delta_optimize('s3://vent-data/lake/cvm_funds/');
CALL delta_optimize('s3://vent-data/lake/cvm_fund_managers/');
CALL delta_optimize('s3://vent-data/lake/cvm_fund_classes/');
CALL delta_optimize('s3://vent-data/lake/cvm_fund_class_providers/');
CALL delta_optimize('s3://vent-data/lake/cvm_fund_subclasses/');
CALL delta_optimize('s3://vent-data/lake/cvm_statements/');
CALL delta_optimize('s3://vent-data/lake/anp_fuel_prices/');
CALL delta_optimize('s3://vent-data/lake/tesouro/');
CALL delta_optimize('s3://vent-data/lake/ons_load/');
CALL delta_optimize('s3://vent-data/lake/ons_reservoirs/');
CALL delta_optimize('s3://vent-data/lake/ons_balance/');
CALL delta_optimize('s3://vent-data/lake/fires/');
CALL delta_optimize('s3://vent-data/lake/quakes/');
CALL delta_optimize('s3://vent-data/lake/weather_now/');
CALL delta_optimize('s3://vent-data/lake/weather_hourly/');
CALL delta_optimize('s3://vent-data/lake/weather_daily/');
CALL delta_optimize('s3://vent-data/lake/air_hourly/');
CALL delta_optimize('s3://vent-data/lake/crypto/');
CALL delta_optimize('s3://vent-data/lake/holidays/');
CALL delta_optimize('s3://vent-data/lake/municipalities/');
CALL delta_optimize('s3://vent-data/lake/estban_real_estate/');
CALL delta_optimize('s3://vent-data/lake/mcmv_financing/');
CALL delta_optimize('s3://vent-data/lake/mcmv_projects/');
CALL delta_optimize('s3://vent-data/lake/bcb_real_estate/');
CALL delta_optimize('s3://vent-data/lake/sinapi/');
CALL delta_optimize('s3://vent-data/lake/census_housing/');
CALL delta_optimize('s3://vent-data/lake/sp_itbi/');
CALL delta_optimize('s3://vent-data/lake/rent_households/');

CALL delta_vacuum('s3://vent-data/lake/capitals/');
CALL delta_vacuum('s3://vent-data/lake/bcb_series/');
CALL delta_vacuum('s3://vent-data/lake/bcb_sgs/');
CALL delta_vacuum('s3://vent-data/lake/focus/');
CALL delta_vacuum('s3://vent-data/lake/ptax/');
CALL delta_vacuum('s3://vent-data/lake/cvm_fund_quotes/');
CALL delta_vacuum('s3://vent-data/lake/cvm_funds/');
CALL delta_vacuum('s3://vent-data/lake/cvm_fund_managers/');
CALL delta_vacuum('s3://vent-data/lake/cvm_fund_classes/');
CALL delta_vacuum('s3://vent-data/lake/cvm_fund_class_providers/');
CALL delta_vacuum('s3://vent-data/lake/cvm_fund_subclasses/');
CALL delta_vacuum('s3://vent-data/lake/cvm_statements/');
CALL delta_vacuum('s3://vent-data/lake/anp_fuel_prices/');
CALL delta_vacuum('s3://vent-data/lake/tesouro/');
CALL delta_vacuum('s3://vent-data/lake/ons_load/');
CALL delta_vacuum('s3://vent-data/lake/ons_reservoirs/');
CALL delta_vacuum('s3://vent-data/lake/ons_balance/');
CALL delta_vacuum('s3://vent-data/lake/fires/');
CALL delta_vacuum('s3://vent-data/lake/quakes/');
CALL delta_vacuum('s3://vent-data/lake/weather_now/');
CALL delta_vacuum('s3://vent-data/lake/weather_hourly/');
CALL delta_vacuum('s3://vent-data/lake/weather_daily/');
CALL delta_vacuum('s3://vent-data/lake/air_hourly/');
CALL delta_vacuum('s3://vent-data/lake/crypto/');
CALL delta_vacuum('s3://vent-data/lake/holidays/');
CALL delta_vacuum('s3://vent-data/lake/municipalities/');
CALL delta_vacuum('s3://vent-data/lake/estban_real_estate/');
CALL delta_vacuum('s3://vent-data/lake/mcmv_financing/');
CALL delta_vacuum('s3://vent-data/lake/mcmv_projects/');
CALL delta_vacuum('s3://vent-data/lake/bcb_real_estate/');
CALL delta_vacuum('s3://vent-data/lake/sinapi/');
CALL delta_vacuum('s3://vent-data/lake/census_housing/');
CALL delta_vacuum('s3://vent-data/lake/sp_itbi/');
CALL delta_vacuum('s3://vent-data/lake/rent_households/');
