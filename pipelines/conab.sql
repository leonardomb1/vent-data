-- Conab, the national supply company:
--   conab_prices_weekly   what a farm product or input costs in each city, week by
--                         week, per kg: wholesale, retail, received or paid by the
--                         farmer
--   conab_prices_monthly  the same by state and month
--   conab_crops           area, output and yield of each grain by state and
--                         harvest since 1976/77, and of coffee since 2001
--   conab_crop_surveys    the same as each monthly survey forecast it, since
--                         2017/18
--   conab_sugarcane       cane, sugar and ethanol by state since 2005/06
--   conab_freight         what a truck costs from one city to another, by month since
--                         2014, in R$ a tonne
--   conab_stocks          the grain the government itself holds, by city and month
--   conab_supply          Brazil's opening stock, output, trade, use and closing
--                         stock of the main crops
-- Conab's price files only hold about the last year, so weeks and months are
-- merged and older ones stay; the others are whole and replaced. The files pad
-- their text and write decimals with a comma or a point, never a thousands mark.
-- Where Conab gives several prices of one product, place and time and nothing
-- tells them apart, all are kept and numbered from the lowest (`quote`).
-- Coffee comes in hectares and thousand 60 kg bags and is turned into the grains'
-- units. Conab allows reproduction without profit, with the source credited and
-- the figures unchanged.

LOAD INTO 's3://vent-data/lake/conab_prices_weekly/' WITH (format = 'delta') UPSERT ON (product_id, municipality_id, level, week_start, quote) AS
SELECT product_id, municipality_id, level, week_start, CAST(row_number() OVER (PARTITION BY product_id, municipality_id, level, week_start ORDER BY brl_per_kg) AS INT) AS quote,
       product, variety, uf, brl_per_kg, now() AS fetched_at
FROM (
SELECT DISTINCT CAST(trim(p.id_produto) AS INT) AS product_id,
       CAST(trim(p.cod_ibge) AS INT) AS municipality_id,
       CASE substr(trim(p.dsc_nivel_comercializacao), 1, 10)
         WHEN 'ATACADO' THEN 'wholesale' WHEN 'VAREJO' THEN 'retail'
         WHEN 'PREÇO RECE' THEN 'received by farmer' WHEN 'PREÇO PAGO' THEN 'paid by farmer'
         ELSE trim(p.dsc_nivel_comercializacao) END AS level,
       CAST(strptime(substr(trim(p.data_inicial_final_semana), 1, 10), '%d-%m-%Y') AS DATE) AS week_start,
       trim(p.produto) AS product,
       NULLIF(trim(p.classificao_produto), 'NÃO INFORMADO') AS variety,
       trim(p.uf) AS uf,
       CAST(replace(trim(p.valor_produto_kg), ',', '.') AS DOUBLE) AS brl_per_kg
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/PrecosSemanalMunicipio.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) p
WHERE trim(p.valor_produto_kg) <> ''
) q;
LOAD INTO 's3://vent-data/serve/conab_prices_weekly.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_prices_weekly/' ORDER BY product, municipality_id, level, week_start;

LOAD INTO 's3://vent-data/lake/conab_prices_monthly/' WITH (format = 'delta') UPSERT ON (product_id, uf, level, month, quote) AS
SELECT product_id, uf, level, month, CAST(row_number() OVER (PARTITION BY product_id, uf, level, month ORDER BY brl_per_kg) AS INT) AS quote,
       product, variety, brl_per_kg, now() AS fetched_at
FROM (
SELECT DISTINCT CAST(trim(p.id_produto) AS INT) AS product_id,
       trim(p.uf) AS uf,
       CASE substr(trim(p.dsc_nivel_comercializacao), 1, 10)
         WHEN 'ATACADO' THEN 'wholesale' WHEN 'VAREJO' THEN 'retail'
         WHEN 'PREÇO RECE' THEN 'received by farmer' WHEN 'PREÇO PAGO' THEN 'paid by farmer'
         ELSE trim(p.dsc_nivel_comercializacao) END AS level,
       make_date(CAST(p.ano AS INT), CAST(p.mes AS INT), 1) AS month,
       trim(p.produto) AS product,
       NULLIF(trim(p.classificao_produto), 'NÃO INFORMADO') AS variety,
       CAST(replace(trim(p.valor_produto_kg), ',', '.') AS DOUBLE) AS brl_per_kg
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/PrecosMensalUF.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) p
WHERE trim(p.valor_produto_kg) <> ''
) q;
LOAD INTO 's3://vent-data/serve/conab_prices_monthly.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_prices_monthly/' ORDER BY product, uf, level, month;

LOAD INTO 's3://vent-data/lake/conab_crops/' WITH (format = 'delta') REPLACE AS
SELECT trim(c.ano_agricola) AS crop_year, trim(c.dsc_safra_previsao) AS harvest, trim(c.uf) AS uf, trim(c.produto) AS product,
       CAST(replace(c.area_plantada_mil_ha, ',', '.') AS DOUBLE) AS area_thousand_ha,
       CAST(replace(c.producao_mil_t, ',', '.') AS DOUBLE) AS output_thousand_t,
       now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/SerieHistoricaGraos.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c
UNION ALL
SELECT trim(c.ano_agricola), trim(c.dsc_safra_previsao), trim(c.uf), trim(c.produto),
       CAST(replace(c.area_plantada_mil_ha, ',', '.') AS DOUBLE) / 1000,
       CAST(replace(c.producao_mil_t, ',', '.') AS DOUBLE) * 0.06,
       now()
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/SerieHistoricaCafe.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c;
LOAD INTO 's3://vent-data/serve/conab_crops.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_crops/' ORDER BY product, uf, crop_year, harvest;

LOAD INTO 's3://vent-data/lake/conab_crop_surveys/' WITH (format = 'delta') REPLACE AS
SELECT trim(c.ano_agricola) AS crop_year, trim(c.safra) AS harvest, CAST(trim(c.id_levantamento) AS INT) AS survey, trim(c.uf) AS uf, trim(c.produto) AS product,
       CAST(replace(c.area_plantada_mil_ha, ',', '.') AS DOUBLE) AS area_thousand_ha,
       CAST(replace(c.producao_mil_t, ',', '.') AS DOUBLE) AS output_thousand_t,
       now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/LevantamentoGraos.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c
UNION ALL
SELECT trim(c.ano_agricola), trim(c.safra), CAST(trim(c.id_levantamento) AS INT), trim(c.uf), trim(c.produto),
       CAST(replace(c.area_plantada_mil_ha, ',', '.') AS DOUBLE) / 1000,
       CAST(replace(c.producao_mil_t, ',', '.') AS DOUBLE) * 0.06,
       now()
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/LevantamentoCafe.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c;
LOAD INTO 's3://vent-data/serve/conab_crop_surveys.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_crop_surveys/' ORDER BY product, uf, crop_year, harvest, survey;

LOAD INTO 's3://vent-data/lake/conab_sugarcane/' WITH (format = 'delta') REPLACE AS
SELECT trim(c.ano_agricola) AS crop_year, trim(c.uf) AS uf,
       CAST(replace(c.area_plantada_mil_ha, ',', '.') AS DOUBLE) AS area_thousand_ha,
       CAST(replace(c.producao_mil_t, ',', '.') AS DOUBLE) AS cane_thousand_t,
       CAST(replace(c.producao_acucar_mil_t, ',', '.') AS DOUBLE) AS sugar_thousand_t,
       CAST(replace(c.producao_etanol_anidro_mil_l, ',', '.') AS DOUBLE) AS anhydrous_ethanol_thousand_l,
       CAST(replace(c.producao_etanol_hidratado_mil_l, ',', '.') AS DOUBLE) AS hydrous_ethanol_thousand_l,
       CAST(replace(c.produtcao_atr_kg_t, ',', '.') AS DOUBLE) AS sugar_content_kg_t,
       now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/SerieHistoricaCana.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c;
LOAD INTO 's3://vent-data/serve/conab_sugarcane.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_sugarcane/' ORDER BY uf, crop_year;

LOAD INTO 's3://vent-data/lake/conab_supply/' WITH (format = 'delta') REPLACE AS
SELECT trim(c.produto) AS product, trim(c.dsc_safra) AS crop_year,
       CAST(replace(c.estoque_inicial_1000t, ',', '.') AS DOUBLE) AS opening_stock_thousand_t,
       CAST(replace(c.producao_1000t, ',', '.') AS DOUBLE) AS output_thousand_t,
       CAST(replace(c.importacao_1000t, ',', '.') AS DOUBLE) AS imports_thousand_t,
       CAST(replace(c.consumo_1000t, ',', '.') AS DOUBLE) AS use_thousand_t,
       CAST(replace(c.exportacao_1000t, ',', '.') AS DOUBLE) AS exports_thousand_t,
       CAST(replace(c.estoque_final_1000t, ',', '.') AS DOUBLE) AS closing_stock_thousand_t,
       now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/OfertaDemanda.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c;
LOAD INTO 's3://vent-data/serve/conab_supply.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/conab_supply/' ORDER BY product, crop_year;

LOAD INTO 's3://vent-data/serve/conab_freight.parquet' REPLACE AS
SELECT make_date(CAST(trim(f.ano) AS INT), CAST(trim(f.mes) AS INT), 1) AS month, CAST(trim(f.cod_ibge_origem) AS INT) AS from_id, o.municipality AS from_city, trim(f.uf_origem) AS from_uf,
       CAST(trim(f.cod_ibge_destino) AS INT) AS to_id, d.municipality AS to_city, trim(f.uf_destino) AS to_uf, CAST(replace(trim(f.distancia_km), ',', '.') AS DOUBLE) AS km,
       CAST(replace(trim(f.valor_frete_tonelada), ',', '.') AS DOUBLE) AS brl_tonne, CAST(replace(trim(f.valor_tonelada_km), ',', '.') AS DOUBLE) AS brl_tonne_km, CASE trim(f.dsc_fonte) WHEN 'CONTRATO' THEN 'contract' WHEN 'PESQUISA' THEN 'survey' ELSE trim(f.dsc_fonte) END AS basis, now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/Frete.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) f
LEFT JOIN 's3://vent-data/serve/municipalities.parquet' o ON o.municipality_id = CAST(trim(f.cod_ibge_origem) AS INT)
LEFT JOIN 's3://vent-data/serve/municipalities.parquet' d ON d.municipality_id = CAST(trim(f.cod_ibge_destino) AS INT)
ORDER BY from_id, to_id, month;

LOAD INTO 's3://vent-data/serve/conab_stocks.parquet' REPLACE AS
SELECT make_date(CAST(trim(e.num_ano) AS INT), CAST(trim(e.num_mes) AS INT), 1) AS month, trim(e.produto) AS product, CAST(trim(e.cod_ibge) AS INT) AS municipality_id, m.municipality, trim(e.uf) AS uf,
       CASE WHEN trim(e.conta_operacional) LIKE 'ESTRAT%' THEN 'strategic' WHEN trim(e.conta_operacional) LIKE 'PGPM%' THEN 'bought at the minimum price' WHEN trim(e.conta_operacional) LIKE 'OP%' THEN 'bought by option contracts'
            WHEN trim(e.conta_operacional) LIKE 'PAA%' THEN 'bought from family farms' ELSE trim(e.conta_operacional) END AS account, CAST(replace(trim(e.qtd_estoque_kg), ',', '.') AS DOUBLE) / 1000 AS tonnes, now() AS fetched_at
FROM (SELECT * FROM 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/Estoques.txt' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) e
LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = CAST(trim(e.cod_ibge) AS INT)
ORDER BY product, month, municipality_id;
