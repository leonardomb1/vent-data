-- Banco Central PTAX: every bulletin (opening, intermediate and the closing
-- PTAX) of each currency the bank quotes, since `days` ago, merged by currency
-- and quote time, so a bulletin is stored once. Rates are reais per unit of the
-- currency and its parity against the dollar. Data from the Banco Central's
-- Olinda open-data API.

-- Days back to refetch; larger values backfill.
PARAM days INT DEFAULT 10;

LET since = strftime(current_date - INTERVAL ($days) DAY, '%m-%d-%Y');
LET until = strftime(current_date, '%m-%d-%Y');

FOR EACH ROW OF (
  SELECT simbolo AS currency
  FROM 'https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/Moedas?%24format=json' WITH (format = 'json', items = 'value')
) AS (currency)
  SEQUENTIAL ON ERROR CONTINUE
  LOAD INTO 's3://vent-data/lake/ptax/' WITH (format = 'delta') UPSERT ON (currency, quoted_at) AS
  SELECT $currency AS currency,
         CAST(dataHoraCotacao AS TIMESTAMP) AS quoted_at,
         CAST(CAST(dataHoraCotacao AS TIMESTAMP) AS DATE) AS date,
         tipoBoletim AS bulletin,
         CAST(cotacaoCompra AS DECIMAL(18, 8)) AS buy_brl,
         CAST(cotacaoVenda AS DECIMAL(18, 8)) AS sell_brl,
         CAST(paridadeCompra AS DECIMAL(18, 8)) AS buy_usd_parity,
         CAST(paridadeVenda AS DECIMAL(18, 8)) AS sell_usd_parity,
         now() AS fetched_at
  FROM 'https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/CotacaoMoedaPeriodo(moeda=@moeda,dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)?@moeda=%27${currency}%27&@dataInicial=%27${since}%27&@dataFinalCotacao=%27${until}%27&%24format=json' WITH (format = 'json', items = 'value');
END FOR;

-- The serving snapshot vent reads: one Parquet file, rewritten whole after the
-- merge (an R2 object is replaced at once, so a reader sees the old file or the
-- new one).
LOAD INTO 's3://vent-data/serve/ptax.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/ptax/';
