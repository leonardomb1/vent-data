-- The summary sources/ serves: each serving snapshot's rows, last refresh and
-- how far its data reaches, with who publishes it and under what terms,
-- rewritten whole every half hour, so the endpoint reads one small file
-- instead of every table. `summarized_at` says when this ran: a summary long
-- past it means this job is failing.

LOAD INTO 's3://vent-data/serve/sources.parquet' REPLACE AS
WITH t AS (
  SELECT 'bcb_sgs' AS tbl, count(*) AS n, max(fetched_at) AS fetched, CAST(max(date) AS VARCHAR) AS latest FROM 's3://vent-data/serve/bcb_sgs.parquet' WHERE date <= current_date
  UNION ALL SELECT 'focus', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/focus.parquet'
  UNION ALL SELECT 'ptax', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ptax.parquet'
  UNION ALL SELECT 'cvm_fund_quotes', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/cvm_fund_quotes.parquet'
  UNION ALL SELECT 'cvm_funds', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/cvm_funds.parquet'
  UNION ALL SELECT 'cvm_fund_managers', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/cvm_fund_managers.parquet'
  UNION ALL SELECT 'cvm_fund_classes', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/cvm_fund_classes.parquet'
  UNION ALL SELECT 'cvm_fund_class_providers', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/cvm_fund_class_providers.parquet'
  UNION ALL SELECT 'cvm_fund_subclasses', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/cvm_fund_subclasses.parquet'
  UNION ALL SELECT 'cvm_statements', count(*), max(fetched_at), CAST(max(ref_date) AS VARCHAR) FROM 's3://vent-data/serve/cvm_statements.parquet'
  UNION ALL SELECT 'cvm_companies', count(*), max(fetched_at), CAST(max(latest_quarterly) AS VARCHAR) FROM 's3://vent-data/serve/cvm_companies.parquet'
  UNION ALL SELECT 'anp_fuel_prices', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/anp_fuel_prices.parquet'
  UNION ALL SELECT 'tesouro', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/tesouro.parquet'
  UNION ALL SELECT 'ons_load', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ons_load.parquet'
  UNION ALL SELECT 'ons_reservoirs', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ons_reservoirs.parquet'
  UNION ALL SELECT 'ons_balance', count(*), max(fetched_at), CAST(max(time) AS VARCHAR) FROM 's3://vent-data/serve/ons_balance.parquet'
  UNION ALL SELECT 'fires', count(*), max(fetched_at), CAST(max(time) AS VARCHAR) FROM 's3://vent-data/serve/fires.parquet'
  UNION ALL SELECT 'quakes', count(*), max(fetched_at), CAST(max(time) AS VARCHAR) FROM 's3://vent-data/serve/quakes.parquet'
  UNION ALL SELECT 'holidays', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/holidays.parquet'
  UNION ALL SELECT 'municipalities', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/municipalities.parquet'
  UNION ALL SELECT 'estban_real_estate', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/estban_real_estate.parquet'
  UNION ALL SELECT 'mcmv_financing', count(*), max(fetched_at), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/mcmv_financing.parquet'
  UNION ALL SELECT 'mcmv_projects', count(*), max(fetched_at), CAST(max(signed_on) AS VARCHAR) FROM 's3://vent-data/serve/mcmv_projects.parquet'
  UNION ALL SELECT 'bcb_real_estate', count(*), max(fetched_at), CAST(max(month_end) AS VARCHAR) FROM 's3://vent-data/serve/bcb_real_estate.parquet'
  UNION ALL SELECT 'sinapi', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/sinapi.parquet'
  UNION ALL SELECT 'census_housing', count(*), max(fetched_at), CAST('2022' AS VARCHAR) FROM 's3://vent-data/serve/census_housing.parquet'
  UNION ALL SELECT 'sp_itbi', count(*), max(fetched_at), CAST(max(paid_month) AS VARCHAR) FROM 's3://vent-data/serve/sp_itbi.parquet'
  UNION ALL SELECT 'rent_households', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/rent_households.parquet'
  UNION ALL SELECT 'rents', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/rents.parquet'
  UNION ALL SELECT 'sanctions', count(*), max(fetched_at), CAST(max(list_day) AS VARCHAR) FROM 's3://vent-data/serve/sanctions.parquet'
  UNION ALL SELECT 'public_contracts', count(*), max(fetched_at), CAST(max(published_on) AS VARCHAR) FROM 's3://vent-data/serve/public_contracts.parquet'
  UNION ALL SELECT 'road_accidents', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/road_accidents.parquet'
  UNION ALL SELECT 'medicine_prices', count(*), max(fetched_at), CAST(max(fetched_at) AS VARCHAR) FROM 's3://vent-data/serve/medicine_prices.parquet'
  UNION ALL SELECT 'municipal_economy', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/municipal_economy.parquet'
  UNION ALL SELECT tbl, n, CAST(as_of AS TIMESTAMP), CAST(as_of AS VARCHAR) FROM 's3://vent-data/serve/cnpj_counts.parquet' WHERE tbl = 'cnpj_companies'
  UNION ALL SELECT tbl, n, CAST(as_of AS TIMESTAMP), CAST(as_of AS VARCHAR) FROM 's3://vent-data/serve/cnpj_counts.parquet' WHERE tbl = 'cnpj_establishments'
  UNION ALL SELECT tbl, n, CAST(as_of AS TIMESTAMP), CAST(as_of AS VARCHAR) FROM 's3://vent-data/serve/cnpj_counts.parquet' WHERE tbl = 'cnpj_partners'
  UNION ALL SELECT 'cnpj_activity', count(*), CAST(max(as_of) AS TIMESTAMP), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/cnpj_activity.parquet'
  UNION ALL SELECT 'ons_plant_hours', sum(hours), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ons_plant_days.parquet'
  UNION ALL SELECT 'ons_plant_days', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ons_plant_days.parquet'
  UNION ALL SELECT 'ons_generators', count(*), max(fetched_at), CAST(max(started_on) AS VARCHAR) FROM 's3://vent-data/serve/ons_generators.parquet'
  UNION ALL SELECT 'ons_power_cost', count(*), max(fetched_at), CAST(max(CAST(time AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/ons_power_cost.parquet'
  UNION ALL SELECT 'ons_foreign_exchange', count(*), max(fetched_at), CAST(max(CAST(time AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/ons_foreign_exchange.parquet'
  UNION ALL SELECT 'aneel_plants', count(*), max(fetched_at), CAST(max(started_on) AS VARCHAR) FROM 's3://vent-data/serve/aneel_plants.parquet'
  UNION ALL SELECT 'aneel_tariffs', count(*), max(fetched_at), CAST(max(valid_from) AS VARCHAR) FROM 's3://vent-data/serve/aneel_tariffs.parquet'
  UNION ALL SELECT 'aneel_flags', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/aneel_flags.parquet'
  UNION ALL SELECT 'aneel_rooftop', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/aneel_rooftop.parquet'
  UNION ALL SELECT 'anp_production', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_production.parquet'
  UNION ALL SELECT 'anp_wells', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_wells.parquet'
  UNION ALL SELECT 'anp_royalties', count(*), max(fetched_at), CAST(max(accrued_month) AS VARCHAR) FROM 's3://vent-data/serve/anp_royalties.parquet'
  UNION ALL SELECT 'anp_trade', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_trade.parquet'
  UNION ALL SELECT 'anp_refining', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_refining.parquet'
  UNION ALL SELECT 'anp_fuel_sales', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_fuel_sales.parquet'
  UNION ALL SELECT 'anp_biofuels', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/anp_biofuels.parquet'
  UNION ALL SELECT 'ember_electricity', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/ember_electricity.parquet'
  UNION ALL SELECT 'usgs_minerals', count(*), max(fetched_at), CAST(max(edition) AS VARCHAR) FROM 's3://vent-data/serve/usgs_minerals.parquet'
  UNION ALL SELECT 'usda_psd', count(*), max(fetched_at), CAST(max(updated) AS VARCHAR) FROM 's3://vent-data/serve/usda_psd.parquet'
  UNION ALL SELECT 'cftc_positions', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/cftc_positions.parquet'
  UNION ALL SELECT 'trade_monthly', (SELECT count(*) FROM 's3://vent-data/serve/trade_monthly/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/trade_products.parquet'
  UNION ALL SELECT 'trade_products', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/trade_products.parquet'
  UNION ALL SELECT 'trade_states', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/trade_states.parquet'
  UNION ALL SELECT 'trade_cities', (SELECT count(*) FROM 's3://vent-data/serve/trade_cities/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/trade_states.parquet'
  UNION ALL SELECT 'eia_data', count(*), max(fetched_at), CAST(max(CASE WHEN date <= current_date THEN date END) AS VARCHAR) FROM 's3://vent-data/serve/eia_data.parquet'
  UNION ALL SELECT 'us_bea_data', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_bea_data.parquet'
  UNION ALL SELECT 'us_fed_data', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_fed_data.parquet'
  UNION ALL SELECT 'us_treasury_yields', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_treasury_yields.parquet'
  UNION ALL SELECT 'us_federal_debt', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_federal_debt.parquet'
  UNION ALL SELECT 'us_federal_budget', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/us_federal_budget.parquet'
  UNION ALL SELECT 'us_home_prices', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_home_prices.parquet'
  UNION ALL SELECT 'us_population', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/us_population.parquet'
  UNION ALL SELECT 'us_banks', count(*), max(fetched_at), CAST(max(report_date) AS VARCHAR) FROM 's3://vent-data/serve/us_banks.parquet'
  UNION ALL SELECT 'us_disasters', count(*), max(fetched_at), CAST(max(declared_on) AS VARCHAR) FROM 's3://vent-data/serve/us_disasters.parquet'
  UNION ALL SELECT 'us_recalls', count(*), max(fetched_at), CAST(max(reported_on) AS VARCHAR) FROM 's3://vent-data/serve/us_recalls.parquet'
  UNION ALL SELECT 'wdi_data', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/wdi_data.parquet'
  UNION ALL SELECT 'ecb_fx', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ecb_fx.parquet'
  UNION ALL SELECT 'weather_station_days', (SELECT count(*) FROM 's3://vent-data/serve/weather_station_days/'), max(fetched_at), (SELECT CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/weather_station_days/' WHERE year >= year(current_date - INTERVAL 30 DAY)) FROM 's3://vent-data/serve/weather_stations.parquet'
  UNION ALL SELECT 'climate_days', (SELECT count(*) FROM 's3://vent-data/serve/climate_days/'), max(fetched_at), (SELECT CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/climate_days/' WHERE year >= year(current_date - INTERVAL 30 DAY)) FROM 's3://vent-data/serve/climate_stations.parquet'
  UNION ALL SELECT 'us_labor_data', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/us_labor_data.parquet'
  UNION ALL SELECT 'us_trade_monthly', (SELECT count(*) FROM 's3://vent-data/serve/us_trade_monthly/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/us_trade_countries.parquet'
  UNION ALL SELECT 'us_trade_products', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/us_trade_products.parquet'
  UNION ALL SELECT 'us_trade_countries', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/us_trade_countries.parquet'
  UNION ALL SELECT 'us_company_accounts', count(*), max(fetched_at), CAST(max(filed_on) AS VARCHAR) FROM 's3://vent-data/serve/us_company_accounts.parquet'
  UNION ALL SELECT 'us_company_facts', (SELECT count(*) FROM 's3://vent-data/serve/us_company_facts.parquet'), max(fetched_at), CAST(max(filed_on) AS VARCHAR) FROM 's3://vent-data/serve/us_company_accounts.parquet'
  UNION ALL SELECT 'commodity_prices', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/commodity_prices.parquet'
  UNION ALL SELECT 'deaths_state', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/deaths_state/'
  UNION ALL SELECT 'births_city', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/births_city/'
  UNION ALL SELECT 'births_state', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/births_state/'
  UNION ALL SELECT 'arbovirus_city', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/arbovirus_city/'
  UNION ALL SELECT 'population_ages', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/population_ages.parquet'
  UNION ALL SELECT 'jobs_city', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/jobs_city.parquet'
  UNION ALL SELECT 'jobs_activity', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/jobs_activity.parquet'
  UNION ALL SELECT 'jobs_occupation', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/jobs_occupation.parquet'
  UNION ALL SELECT 'jobs_stock', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/jobs_stock/'
  UNION ALL SELECT 'jobs_stock_city', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/jobs_stock_city.parquet'
  UNION ALL SELECT 'city_accounts', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/city_accounts/'
  UNION ALL SELECT 'city_finances', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/city_finances.parquet'
  UNION ALL SELECT 'farm_city', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/farm_city/'
  UNION ALL SELECT 'ibge_indicators', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/ibge_indicators.parquet'
  UNION ALL SELECT 'ipca_items', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/ipca_items.parquet'
  UNION ALL SELECT 'federal_debts', (SELECT count(*) FROM 's3://vent-data/serve/federal_debts.parquet'), max(fetched_at), max(quarter) FROM 's3://vent-data/serve/federal_debtors.parquet'
  UNION ALL SELECT 'federal_debtors', count(*), max(fetched_at), max(quarter) FROM 's3://vent-data/serve/federal_debtors.parquet'
  UNION ALL SELECT 'brazil_grain_trade', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/brazil_grain_trade.parquet'
  UNION ALL SELECT 'brazil_soy_costs', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/brazil_soy_costs.parquet'
  UNION ALL SELECT 'us_grain_sales', count(*), max(fetched_at), CAST(max(week_ending) AS VARCHAR) FROM 's3://vent-data/serve/us_grain_sales.parquet'
  UNION ALL SELECT 'us_grain_cargoes', count(*), max(fetched_at), CAST(max(week_ending) AS VARCHAR) FROM 's3://vent-data/serve/us_grain_cargoes.parquet'
  UNION ALL SELECT 'us_grain_vessels', count(*), max(fetched_at), CAST(max(week_ending) AS VARCHAR) FROM 's3://vent-data/serve/us_grain_vessels.parquet'
  UNION ALL SELECT 'us_grain_prices', count(*), max(fetched_at), CAST(max(week_ending) AS VARCHAR) FROM 's3://vent-data/serve/us_grain_prices.parquet'
  UNION ALL SELECT 'world_trade', (SELECT count(*) FROM 's3://vent-data/serve/world_trade/'), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/world_trade_pairs.parquet'
  UNION ALL SELECT 'world_trade_products', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/world_trade_products.parquet'
  UNION ALL SELECT 'br_import_tariffs', count(*), max(fetched_at), CAST(max(CAST(fetched_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/br_import_tariffs.parquet'
  UNION ALL SELECT 'us_import_tariffs', count(*), max(fetched_at), CAST(max(CAST(fetched_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/us_import_tariffs.parquet'
  UNION ALL SELECT 'trade_ports', (SELECT count(*) FROM 's3://vent-data/serve/trade_ports/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/trade_states.parquet'
  UNION ALL SELECT 'us_trade_ports', (SELECT count(*) FROM 's3://vent-data/serve/us_trade_ports/'), max(fetched_at), (SELECT CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/us_trade_ports/' WHERE year >= year(current_date - INTERVAL 120 DAY)) FROM 's3://vent-data/serve/us_trade_port_names.parquet'
  UNION ALL SELECT 'eu_trade', (SELECT count(*) FROM 's3://vent-data/serve/eu_trade/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/eu_trade_countries.parquet'
  UNION ALL SELECT 'uk_trade', (SELECT count(*) FROM 's3://vent-data/serve/uk_trade/'), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/uk_trade_countries.parquet'
  UNION ALL SELECT 'open_tenders', count(*), max(fetched_at), CAST(max(CAST(published_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/open_tenders.parquet'
  UNION ALL SELECT 'sp_city_spending', (SELECT count(*) FROM 's3://vent-data/serve/sp_city_spending/'), max(fetched_at), CAST(max(last_paid_on) AS VARCHAR) FROM 's3://vent-data/serve/sp_city_suppliers.parquet' WHERE last_paid_on <= current_date
  UNION ALL SELECT 'sp_city_suppliers', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/sp_city_suppliers.parquet'
  UNION ALL SELECT 'sp_city_income', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/sp_city_income/'
  UNION ALL SELECT 'sp_tender_offers', (SELECT count(*) FROM 's3://vent-data/serve/sp_tender_offers/'), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/sp_bidders.parquet'
  UNION ALL SELECT 'sp_contracts', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/sp_contracts/'
  UNION ALL SELECT 'sp_bidders', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/sp_bidders.parquet'
  UNION ALL SELECT 'city_activity_use', count(*), max(fetched_at), '2024-05-17' FROM 's3://vent-data/serve/city_activity_use.parquet'
  UNION ALL SELECT 'city_zone_rules', count(*), max(fetched_at), '2022-12-05' FROM 's3://vent-data/serve/city_zone_rules.parquet'
  UNION ALL SELECT 'city_service_tax', count(*), max(fetched_at), '2025-09-10' FROM 's3://vent-data/serve/city_service_tax.parquet'
  UNION ALL SELECT 'city_fees', count(*), max(fetched_at), CAST(max(year) AS VARCHAR) FROM 's3://vent-data/serve/city_fees.parquet'
  UNION ALL SELECT 'city_tax_breaks', count(*), max(fetched_at), '2024-03-21' FROM 's3://vent-data/serve/city_tax_breaks.parquet'
  UNION ALL SELECT 'space_launches', count(*), max(fetched_at), CAST(max(launched_on) AS VARCHAR) FROM 's3://vent-data/serve/space_launches.parquet'
  UNION ALL SELECT 'space_objects', count(*), max(fetched_at), CAST(max(launched_on) AS VARCHAR) FROM 's3://vent-data/serve/space_objects.parquet'
  UNION ALL SELECT 'space_weather_kp', count(*), max(fetched_at), CAST(max(CASE WHEN status = 'observed' THEN starts_at END) AS VARCHAR) FROM 's3://vent-data/serve/space_weather_kp.parquet'
  UNION ALL SELECT 'solar_flares', count(*), max(fetched_at), CAST(max(peaked_at) AS VARCHAR) FROM 's3://vent-data/serve/solar_flares.parquet'
  UNION ALL SELECT 'kp_index', count(*), max(fetched_at), CAST(max(starts_at) AS VARCHAR) FROM 's3://vent-data/serve/kp_index.parquet'
  UNION ALL SELECT 'eclipses', count(*), max(fetched_at), CAST(max(greatest_at) AS VARCHAR) FROM 's3://vent-data/serve/eclipses.parquet'
  UNION ALL SELECT 'gravitational_waves', count(*), max(fetched_at), CAST(max(heard_at) AS VARCHAR) FROM 's3://vent-data/serve/gravitational_waves.parquet'
  UNION ALL SELECT 'deep_sky', count(*), max(fetched_at), CAST(max(CAST(fetched_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/deep_sky.parquet'
  UNION ALL SELECT 'stars', count(*), max(fetched_at), CAST(max(CAST(fetched_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/stars.parquet'
  UNION ALL SELECT 'eurostat_data', (SELECT count(*) FROM 's3://vent-data/serve/eurostat_data/'), max(fetched_at), CAST(max(updated) AS VARCHAR) FROM 's3://vent-data/serve/eurostat_series.parquet'
  UNION ALL SELECT 'eu_tenders', count(*), max(fetched_at), CAST(max(published) AS VARCHAR) FROM 's3://vent-data/serve/eu_tenders/'
  UNION ALL SELECT 'eu_awards', count(*), max(fetched_at), CAST(max(published) AS VARCHAR) FROM 's3://vent-data/serve/eu_awards/'
  UNION ALL SELECT 'norway_companies', count(*), max(fetched_at), CAST(max(registered) AS VARCHAR) FROM 's3://vent-data/serve/norway_companies.parquet'
  UNION ALL SELECT 'norway_workplaces', count(*), max(fetched_at), CAST(max(CAST(fetched_at AS DATE)) AS VARCHAR) FROM 's3://vent-data/serve/norway_workplaces.parquet'
  UNION ALL SELECT 'norway_data', (SELECT count(*) FROM 's3://vent-data/serve/norway_data.parquet'), max(fetched_at), CAST(max(updated) AS VARCHAR) FROM 's3://vent-data/serve/norway_series.parquet'
  UNION ALL SELECT 'norway_oil_production', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/norway_oil_production.parquet'
  UNION ALL SELECT 'norway_oil_wells', count(*), max(fetched_at), CAST(max(started) AS VARCHAR) FROM 's3://vent-data/serve/norway_oil_wells.parquet'
  UNION ALL SELECT 'norway_reservoirs', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/norway_reservoirs.parquet'
  UNION ALL SELECT 'france_companies', count(*), max(fetched_at), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/france_companies.parquet'
  UNION ALL SELECT 'france_establishments', count(*), max(fetched_at), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/france_establishments.parquet'
  UNION ALL SELECT 'nace_activities', count(*), max(fetched_at), CAST(max(version) AS VARCHAR) FROM 's3://vent-data/serve/nace_activities.parquet'
  UNION ALL SELECT 'france_property_sales', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/france_property_sales/'
  UNION ALL SELECT 'france_public_contracts', count(*), max(fetched_at), CAST(max(signed) AS VARCHAR) FROM 's3://vent-data/serve/france_public_contracts.parquet'
  UNION ALL SELECT 'france_fuel_prices', count(*), max(fetched_at), CAST(max(updated) AS VARCHAR) FROM 's3://vent-data/serve/france_fuel_prices.parquet'
  UNION ALL SELECT 'france_fuel_history', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/france_fuel_history.parquet'
  UNION ALL SELECT 'france_power', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/france_power.parquet'
  UNION ALL SELECT 'germany_power_units', count(*), max(fetched_at), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/germany_power_units.parquet'
  UNION ALL SELECT 'germany_power_by_municipality', count(*), max(fetched_at), CAST(max(as_of) AS VARCHAR) FROM 's3://vent-data/serve/germany_power_by_municipality.parquet'
  UNION ALL SELECT 'germany_power', count(*), max(fetched_at), CAST(max(time_utc) AS VARCHAR) FROM 's3://vent-data/serve/germany_power.parquet'
  UNION ALL SELECT 'germany_road_accidents', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/germany_road_accidents.parquet'
  UNION ALL SELECT 'germany_weather', count(*), max(fetched_at), CAST(max(month) AS VARCHAR) FROM 's3://vent-data/serve/germany_weather.parquet'
  UNION ALL SELECT 'spain_data', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/spain_data.parquet'
  UNION ALL SELECT 'spain_fuel_prices', count(*), max(fetched_at), CAST(max(listed_at) AS VARCHAR) FROM 's3://vent-data/serve/spain_fuel_prices.parquet'
  UNION ALL SELECT 'spain_fuel_history', count(*), max(fetched_at), CAST(max(date) AS VARCHAR) FROM 's3://vent-data/serve/spain_fuel_history.parquet'
),
meta AS (
  SELECT * FROM (VALUES
    ('bcb_sgs', 'brazil/*', 'Banco Central do Brasil, SGS', 'open data', '3 times a day'),
    ('focus', 'brazil/expectations', 'Banco Central do Brasil, Focus (Olinda)', 'open data', 'daily'),
    ('ptax', 'brazil/ptax', 'Banco Central do Brasil, PTAX (Olinda)', 'open data', 'business days'),
    ('cvm_fund_quotes', 'funds/top, funds/flows, funds/*/quotes', 'CVM, Informe Diário de fundos', 'ODbL', 'twice daily'),
    ('cvm_funds', 'funds/search, funds/*', 'CVM, registro de fundos (CVM 175)', 'ODbL', 'daily'),
    ('cvm_fund_managers', 'funds/*', 'CVM, registro de fundos (CVM 175)', 'ODbL', 'daily'),
    ('cvm_fund_classes', 'funds/*', 'CVM, registro de fundos (CVM 175)', 'ODbL', 'daily'),
    ('cvm_fund_class_providers', 'funds/*', 'CVM, registro de fundos (CVM 175)', 'ODbL', 'daily'),
    ('cvm_fund_subclasses', '', 'CVM, registro de fundos (CVM 175)', 'ODbL', 'daily'),
    ('cvm_statements', 'companies/*/statements', 'CVM, DFP e ITR de companhias abertas', 'ODbL', 'daily'),
    ('cvm_companies', 'companies/search', 'CVM, DFP e ITR de companhias abertas', 'ODbL', 'daily'),
    ('anp_fuel_prices', 'fuel/*', 'ANP, Levantamento de Preços de Combustíveis', 'open data', 'weekly'),
    ('tesouro', 'brazil/bonds', 'Tesouro Nacional, Tesouro Transparente', 'open data', 'daily'),
    ('ons_load', 'energy/*', 'ONS, Operador Nacional do Sistema Elétrico', 'CC BY 4.0', 'twice a day'),
    ('ons_reservoirs', 'energy/reservoirs', 'ONS, Operador Nacional do Sistema Elétrico', 'CC BY 4.0', 'twice a day'),
    ('ons_balance', 'energy/mix', 'ONS, Operador Nacional do Sistema Elétrico', 'CC BY 4.0', 'twice a day'),
    ('fires', 'fires/*', 'INPE, Programa Queimadas', 'open data', 'twice a day'),
    ('quakes', 'quakes/*', 'U.S. Geological Survey', 'public domain', 'every 5 minutes'),
    ('holidays', 'calendar/holidays', 'Federal law, worked out by vent', 'public law', 'by hand'),
    ('municipalities', 'property/cities', 'IBGE, localidades', 'open data', 'monthly'),
    ('estban_real_estate', 'property/cities, property/credit', 'Banco Central do Brasil, ESTBAN', 'open data', 'monthly'),
    ('mcmv_financing', 'property/cities', 'Ministério das Cidades, Minha Casa Minha Vida', 'open data', 'monthly'),
    ('mcmv_projects', 'property/projects', 'Ministério das Cidades, Minha Casa Minha Vida', 'open data', 'monthly'),
    ('bcb_real_estate', 'property/market', 'Banco Central do Brasil, mercado imobiliário (Olinda)', 'open data', 'monthly'),
    ('sinapi', 'property/building_cost', 'IBGE, SINAPI', 'open data', 'monthly'),
    ('census_housing', 'property/cities', 'IBGE, Censo 2022', 'open data', 'once a decade'),
    ('sp_itbi', 'property/sales, property/prices', 'Prefeitura de São Paulo, ITBI', 'open data', 'monthly'),
    ('rent_households', 'property/rent_budget', 'IBGE, PNAD Contínua', 'open data', 'yearly'),
    ('rents', 'property/rents', 'IBGE, PNAD Contínua', 'open data', 'yearly'),
    ('sanctions', 'sanctions/search', 'CGU, Portal da Transparência (CEIS, CNEP)', 'open data', 'daily'),
    ('public_contracts', 'contracts/*', 'PNCP, Portal Nacional de Contratações Públicas', 'open data', 'daily'),
    ('road_accidents', 'roads/*', 'Polícia Rodoviária Federal', 'open data', 'monthly'),
    ('medicine_prices', 'medicines/prices', 'Anvisa, CMED', 'open data', 'weekly'),
    ('municipal_economy', 'cities/*, registry/where', 'IBGE, SIDRA', 'open data', 'monthly'),
    ('cnpj_companies', 'registry/*', 'Receita Federal, CNPJ', 'open data', 'monthly'),
    ('cnpj_establishments', 'registry/*, registry/*/branches', 'Receita Federal, CNPJ', 'open data', 'monthly'),
    ('cnpj_partners', 'registry/*/partners, registry/partner', 'Receita Federal, CNPJ', 'open data', 'monthly'),
    ('cnpj_activity', 'registry/activity, registry/where', 'Receita Federal, CNPJ', 'open data', 'monthly'),
    ('ons_plant_hours', 'energy/plant_output', 'ONS', 'open data', 'daily'),
    ('ons_plant_days', 'energy/top_plants, energy/plant_output', 'ONS', 'open data', 'daily'),
    ('ons_generators', '(SQL only)', 'ONS', 'open data', 'daily'),
    ('ons_power_cost', 'energy/power_cost', 'ONS', 'open data', 'daily'),
    ('ons_foreign_exchange', 'energy/foreign_exchange', 'ONS', 'open data', 'daily'),
    ('aneel_plants', 'energy/plants', 'ANEEL', 'ODbL', 'weekly'),
    ('aneel_tariffs', 'energy/tariffs', 'ANEEL', 'ODbL', 'weekly'),
    ('aneel_flags', 'energy/flags', 'ANEEL', 'ODbL', 'weekly'),
    ('aneel_rooftop', 'energy/rooftop', 'ANEEL', 'ODbL', 'weekly'),
    ('anp_production', 'oil/production', 'ANP', 'open data', 'weekly'),
    ('anp_wells', 'oil/wells', 'ANP', 'open data', 'none'),
    ('anp_royalties', 'oil/royalties', 'ANP', 'open data', 'monthly'),
    ('anp_trade', 'oil/trade', 'ANP', 'open data', 'weekly'),
    ('anp_refining', 'oil/refineries', 'ANP', 'open data', 'weekly'),
    ('anp_fuel_sales', 'fuel/sales', 'ANP', 'open data', 'weekly'),
    ('anp_biofuels', 'fuel/biofuels', 'ANP', 'open data', 'weekly'),
    ('ember_electricity', 'energy/world', 'Ember', 'CC BY 4.0', 'weekly'),
    ('usgs_minerals', 'minerals/world, minerals/country', 'USGS Mineral Commodity Summaries', 'public domain', 'monthly'),
    ('usda_psd', 'farm/world', 'USDA PSD', 'public domain', 'weekly'),
    ('cftc_positions', 'futures/positions', 'CFTC Commitments of Traders', 'public domain', 'weekly'),
    ('trade_monthly', 'trade/partners, trade/top, trade/states', 'MDIC, Comex Stat', 'open data', 'monthly'),
    ('trade_products', 'trade/price, trade/find_product', 'MDIC, Comex Stat', 'open data', 'monthly'),
    ('trade_states', 'trade/balance', 'MDIC, Comex Stat', 'open data', 'monthly'),
    ('trade_cities', 'trade/city', 'MDIC, Comex Stat', 'open data', 'monthly'),
    ('eia_data', 'us/series, us/find_series, energy/oil_outlook', 'EIA bulk files', 'public domain', 'weekly'),
    ('us_bea_data', 'us/gdp, us/series', 'BEA (NIPA)', 'public domain', 'weekly'),
    ('us_fed_data', 'us/rates, us/series', 'Federal Reserve Board', 'public domain', 'business days'),
    ('us_treasury_yields', 'us/yields', 'US Treasury', 'public domain', 'business days'),
    ('us_federal_debt', 'us/debt', 'US Treasury Fiscal Data', 'public domain', 'business days'),
    ('us_federal_budget', 'us/budget', 'US Treasury Fiscal Data', 'public domain', 'business days'),
    ('us_home_prices', 'us/home_prices', 'FHFA', 'public domain', 'weekly'),
    ('us_population', 'us/population', 'US Census Bureau', 'public domain', 'none'),
    ('us_banks', 'us/banks', 'FDIC BankFind', 'public domain', 'weekly'),
    ('us_disasters', 'us/disasters', 'OpenFEMA', 'public domain', 'daily'),
    ('us_recalls', 'us/recalls', 'openFDA', 'CC0', 'weekly'),
    ('wdi_data', 'world/indicator, world/country, world/find_indicator', 'World Bank WDI', 'CC BY 4.0', 'weekly'),
    ('ecb_fx', 'world/exchange', 'European Central Bank', 'free with the ECB credited', 'business days'),
    ('weather_station_days', 'weather/station_days, weather/stations', 'NOAA NCEI (GHCNh)', 'public domain', 'twice a week'),
    ('climate_days', '(SQL only)', 'NOAA NCEI (GHCN-Daily)', 'public domain', 'twice a week'),
    ('us_labor_data', 'us/inflation, us/jobs, us/state_jobs', 'US Bureau of Labor Statistics', 'public domain', 'business days'),
    ('us_trade_monthly', 'us/trade_products', 'US Census Bureau', 'public domain', 'monthly'),
    ('us_trade_products', '(SQL only)', 'US Census Bureau', 'public domain', 'monthly'),
    ('us_trade_countries', 'us/trade_partners, us/trade_country', 'US Census Bureau', 'public domain', 'monthly'),
    ('us_company_accounts', 'us/companies, us/company, us/top_companies', 'US SEC, EDGAR', 'public domain', 'weekly'),
    ('us_company_facts', '(SQL only)', 'US SEC, EDGAR', 'public domain', 'weekly'),
    ('commodity_prices', 'commodities/prices, commodities/history', 'World Bank, Pink Sheet', 'CC BY 4.0', 'monthly'),
    ('deaths_state', 'health/deaths, health/death_trend', 'DATASUS, SIM', 'open data', 'monthly'),
    ('births_city', 'health/births', 'DATASUS, SINASC', 'open data', 'monthly'),
    ('births_state', '(SQL only)', 'DATASUS, SINASC', 'open data', 'monthly'),
    ('arbovirus_city', 'health/dengue', 'DATASUS, SINAN', 'open data', 'weekly'),
    ('population_ages', '(SQL only)', 'DATASUS', 'open data', 'yearly'),
    ('jobs_city', 'jobs/city, jobs/sectors', 'MTE, Novo CAGED', 'open data', 'monthly'),
    ('jobs_activity', 'jobs/activities', 'MTE, Novo CAGED', 'open data', 'monthly'),
    ('jobs_occupation', 'jobs/occupations', 'MTE, Novo CAGED', 'open data', 'monthly'),
    ('jobs_stock', 'jobs/employers', 'MTE, RAIS', 'open data', 'yearly'),
    ('jobs_stock_city', 'jobs/stock', 'MTE, RAIS', 'open data', 'yearly'),
    ('city_accounts', '(SQL only)', 'Tesouro Nacional, Siconfi', 'open data', 'yearly'),
    ('city_finances', 'finances/city, finances/ranking', 'Tesouro Nacional, Siconfi', 'open data', 'yearly'),
    ('farm_city', 'farm/city, farm/top_cities', 'IBGE, PAM and PPM', 'open data', 'yearly'),
    ('ibge_indicators', 'brazil/indicators', 'IBGE, SIDRA', 'open data', 'monthly'),
    ('ipca_items', 'brazil/ipca_items', 'IBGE, SIDRA', 'open data', 'monthly'),
    ('federal_debts', 'companies/federal_debts', 'PGFN, dívida ativa', 'open data', 'quarterly'),
    ('federal_debtors', 'companies/federal_debts_check, companies/top_federal_debtors', 'PGFN, dívida ativa', 'open data', 'quarterly'),
    ('brazil_grain_trade', 'grains/trade, grains/overview', 'MDIC, Comex Stat', 'open data', 'twice a week'),
    ('brazil_soy_costs', 'grains/soy_costs', 'USDA, AMS', 'public domain', 'quarterly'),
    ('us_grain_sales', 'grains/us_sales, grains/overview', 'USDA, FAS', 'public domain', 'weekly'),
    ('us_grain_cargoes', 'grains/us_buyers', 'USDA, FGIS', 'public domain', 'weekly'),
    ('us_grain_vessels', '(SQL only)', 'USDA, AMS', 'public domain', 'weekly'),
    ('us_grain_prices', 'grains/us_prices', 'USDA, AMS', 'public domain', 'weekly'),
    ('world_trade', 'trade/world_exporters, trade/opportunities', 'CEPII, BACI', 'Etalab open licence', 'yearly'),
    ('world_trade_products', 'trade/world_share', 'CEPII, BACI', 'Etalab open licence', 'yearly'),
    ('br_import_tariffs', 'trade/tariffs', 'MDIC, Gecex', 'open data', 'weekly'),
    ('us_import_tariffs', 'trade/tariffs', 'US International Trade Commission', 'public domain', 'weekly'),
    ('trade_ports', 'trade/ports, trade/port_products', 'MDIC, Comex Stat', 'open data', 'monthly'),
    ('us_trade_ports', 'us/trade_ports', 'US Census Bureau', 'public domain', 'monthly'),
    ('eu_trade', 'trade/europe', 'Eurostat, Comext', 'reuse with credit', 'monthly'),
    ('uk_trade', 'trade/europe', 'HM Revenue & Customs', 'OGL v3.0', 'monthly'),
    ('open_tenders', 'contracts/open_tenders', 'PNCP', 'open data', '8 hours'),
    ('sp_city_spending', 'cities/[municipality_id]/purchases', 'TCE-SP', 'open data', 'weekly'),
    ('sp_city_suppliers', 'cities/[municipality_id]/suppliers, contracts/sp_city_sales', 'TCE-SP', 'open data', 'weekly'),
    ('sp_city_income', 'cities/[municipality_id]/income', 'TCE-SP', 'open data', 'weekly'),
    ('sp_tender_offers', 'contracts/sp_prices', 'TCE-SP', 'open data', 'yearly'),
    ('sp_contracts', 'cities/[municipality_id]/contracts', 'TCE-SP', 'open data', 'yearly'),
    ('sp_bidders', 'contracts/sp_bidder', 'TCE-SP', 'open data', 'yearly'),
    ('city_activity_use', 'cities/[municipality_id]/business_costs', 'City of Indaiatuba', 'public law', 'by hand'),
    ('city_zone_rules', 'cities/[municipality_id]/zone', 'City of Indaiatuba', 'public law', 'by hand'),
    ('city_service_tax', 'cities/[municipality_id]/business_costs', 'City of Indaiatuba', 'public law', 'by hand'),
    ('city_fees', 'cities/[municipality_id]/business_costs', 'City of Indaiatuba', 'public law', 'by hand'),
    ('city_tax_breaks', 'cities/[municipality_id]/tax_breaks', 'City of Indaiatuba', 'public law', 'by hand'),
    ('space_launches', 'space/launches, space/launch_race', 'GCAT, J. McDowell', 'CC BY 4.0', 'weekly'),
    ('space_objects', 'space/satellites, space/in_orbit', 'GCAT, J. McDowell', 'CC BY 4.0', 'weekly'),
    ('space_weather_kp', 'space/weather', 'NOAA SWPC', 'public domain', 'hourly'),
    ('solar_flares', 'space/flares', 'NOAA SWPC', 'public domain', 'hourly'),
    ('kp_index', 'space/magnetic_storms', 'GFZ', 'CC BY 4.0', 'daily'),
    ('eclipses', 'sky/eclipses', 'NASA GSFC, F. Espenak', 'free with credit', 'monthly'),
    ('gravitational_waves', 'sky/gravitational_waves', 'GWOSC', 'CC BY 4.0', 'monthly'),
    ('deep_sky', 'sky/deep_sky, sky/above', 'OpenNGC', 'CC BY-SA 4.0', 'monthly'),
    ('stars', 'sky/stars, sky/above', 'HYG database', 'CC BY-SA 4.0', 'by hand'),
    ('eurostat_data', 'europe/countries, europe/inflation, europe/energy_prices, europe/regions, europe/compare, europe/series', 'Eurostat', 'reuse with credit', 'business days'),
    ('eu_tenders', 'europe/open_tenders', 'TED', 'reuse with credit', 'business days'),
    ('eu_awards', 'europe/contract_winners, europe/company_contracts, europe/tender_competition, norway/company', 'TED', 'reuse with credit', 'business days'),
    ('norway_companies', 'norway/companies, norway/company', 'Brønnøysundregistrene', 'NLOD 2.0', 'daily'),
    ('norway_workplaces', 'norway/activity, norway/company', 'Brønnøysundregistrene', 'NLOD 2.0', 'daily'),
    ('norway_data', 'norway/find_series, norway/series', 'Statistics Norway', 'CC BY 4.0', 'business days'),
    ('norway_oil_production', 'norway/oil_production, norway/oil_fields', 'Norwegian Offshore Directorate', 'NLOD', 'weekly'),
    ('norway_oil_wells', '', 'Norwegian Offshore Directorate', 'NLOD', 'weekly'),
    ('norway_reservoirs', 'norway/reservoirs', 'NVE', 'NLOD', 'weekly'),
    ('france_companies', 'france/companies, france/company', 'INSEE', 'Licence Ouverte 2.0', 'monthly'),
    ('france_establishments', 'france/activity, france/company', 'INSEE', 'Licence Ouverte 2.0', 'monthly'),
    ('nace_activities', 'france/activity, france/companies', 'Eurostat', 'reuse with credit', 'monthly'),
    ('france_property_sales', 'france/property_prices, france/property_by_commune', 'DGFiP, Etalab', 'Licence Ouverte 2.0', 'twice a year'),
    ('france_public_contracts', 'france/contracts, france/contract_winners, france/company', 'decp.info', 'Licence Ouverte 2.0', 'daily'),
    ('france_fuel_prices', 'france/fuel', 'Ministry of the Economy of France', 'Licence Ouverte', 'three times a day'),
    ('france_fuel_history', 'france/fuel_history', 'Ministry of the Economy of France', 'Licence Ouverte', 'three times a day'),
    ('france_power', 'france/power_now, france/power_mix', 'RTE', 'Licence Ouverte 2.0', 'every three hours'),
    ('germany_power_units', 'germany/power_plants', 'Bundesnetzagentur', 'Data licence Germany 2.0', 'weekly'),
    ('germany_power_by_municipality', 'germany/power_municipality, germany/power_growth', 'Bundesnetzagentur', 'Data licence Germany 2.0', 'weekly'),
    ('germany_power', 'germany/power_now, germany/power_mix', 'Bundesnetzagentur, SMARD', 'CC BY 4.0', 'every three hours'),
    ('germany_road_accidents', 'germany/accidents, germany/accidents_near', 'Statistische Ämter des Bundes und der Länder', 'Data licence Germany 2.0', 'yearly'),
    ('germany_weather', 'germany/weather', 'Deutscher Wetterdienst', 'CC BY 4.0', 'monthly'),
    ('spain_data', 'spain/find_series, spain/series, spain/compare, spain/municipality', 'INE', 'CC BY 4.0', 'business days'),
    ('spain_fuel_prices', 'spain/fuel', 'Ministerio para la Transición Ecológica', 'reuse with credit', 'four times a day'),
    ('spain_fuel_history', 'spain/fuel_history', 'Ministerio para la Transición Ecológica', 'reuse with credit', 'monthly')
  ) AS m(tbl, endpoints, publisher, terms, refresh)
)
SELECT t.tbl AS table_name, m.endpoints, t.n AS rows, t.latest AS data_reaches,
       t.fetched AS last_refresh_utc, m.refresh AS expected_refresh, m.publisher, m.terms,
       now() AS summarized_at
FROM t JOIN meta m ON m.tbl = t.tbl;
