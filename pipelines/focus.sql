-- Banco Central's Focus survey: the market's expectations of inflation (IPCA),
-- the Selic rate, GDP growth and the dollar for each coming year, as published
-- each day since `days` ago, merged by indicator, day, year and calculation
-- base. Data from the Banco Central's Olinda open-data API.

-- Days back to refetch.
PARAM days INT DEFAULT 30;

LET since = strftime(current_date - INTERVAL ($days) DAY, '%Y-%m-%d');

LOAD INTO 's3://vent-data/lake/focus/' WITH (format = 'delta') UPSERT ON (indicator, date, reference_year, base) AS
SELECT Indicador AS indicator,
       CAST(Data AS DATE) AS date,
       CAST(DataReferencia AS INT) AS reference_year,
       CAST(baseCalculo AS INT) AS base,
       CAST(Mediana AS DOUBLE) AS median,
       CAST(Media AS DOUBLE) AS mean,
       CAST(DesvioPadrao AS DOUBLE) AS stddev,
       CAST(Minimo AS DOUBLE) AS min,
       CAST(Maximo AS DOUBLE) AS max,
       CAST(numeroRespondentes AS INT) AS respondents,
       now() AS fetched_at
FROM 'https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata/ExpectativasMercadoAnuais?%24format=json&%24top=100000&%24filter=Data%20ge%20''${since}''%20and%20(Indicador%20eq%20''IPCA''%20or%20Indicador%20eq%20''Selic''%20or%20Indicador%20eq%20''PIB%20Total''%20or%20Indicador%20eq%20''C%C3%A2mbio'')' WITH (format = 'json', items = 'value')
WHERE IndicadorDetalhe IS NULL;

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/focus.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/focus/';
