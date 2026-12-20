-- One-off: a serving snapshot for every vent-data table, written before the
-- endpoints moved to them; each load rewrites its own after a merge since.

LOAD INTO 's3://vent-data/serve/capitals.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/capitals/';
LOAD INTO 's3://vent-data/serve/bcb_series.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/bcb_series/';
LOAD INTO 's3://vent-data/serve/bcb_sgs.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/bcb_sgs/';
LOAD INTO 's3://vent-data/serve/focus.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/focus/';
LOAD INTO 's3://vent-data/serve/ptax.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ptax/';
LOAD INTO 's3://vent-data/serve/cvm_fund_quotes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_quotes/';
LOAD INTO 's3://vent-data/serve/cvm_funds.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_funds/';
LOAD INTO 's3://vent-data/serve/cvm_fund_managers.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_managers/';
LOAD INTO 's3://vent-data/serve/cvm_fund_classes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_classes/';
LOAD INTO 's3://vent-data/serve/cvm_fund_class_providers.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_class_providers/';
LOAD INTO 's3://vent-data/serve/cvm_fund_subclasses.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/cvm_fund_subclasses/';
LOAD INTO 's3://vent-data/serve/cvm_statements.parquet' REPLACE AS SELECT *, CAST(cnpj AS BIGINT) AS cnpj_id FROM 's3://vent-data/lake/cvm_statements/' ORDER BY cnpj_id, filing, statement, ref_date;
LOAD INTO 's3://vent-data/serve/anp_fuel_prices.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/anp_fuel_prices/';
LOAD INTO 's3://vent-data/serve/tesouro.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/tesouro/';
LOAD INTO 's3://vent-data/serve/ons_load.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_load/';
LOAD INTO 's3://vent-data/serve/ons_reservoirs.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_reservoirs/';
LOAD INTO 's3://vent-data/serve/ons_balance.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ons_balance/';
LOAD INTO 's3://vent-data/serve/fires.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/fires/';
LOAD INTO 's3://vent-data/serve/quakes.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/quakes/';
LOAD INTO 's3://vent-data/serve/weather_now.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_now/';
LOAD INTO 's3://vent-data/serve/weather_hourly.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_hourly/';
LOAD INTO 's3://vent-data/serve/weather_daily.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/weather_daily/';
LOAD INTO 's3://vent-data/serve/air_hourly.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/air_hourly/';
LOAD INTO 's3://vent-data/serve/crypto.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/crypto/';
LOAD INTO 's3://vent-data/serve/holidays.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/holidays/';
