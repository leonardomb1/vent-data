-- The Banco Central SGS series the API carries: code, name, unit and frequency.
-- bcb_sgs.sql fetches every series listed here.

LOAD INTO 's3://vent-data/lake/bcb_series/' WITH (format = 'delta') REPLACE AS
SELECT code, name, unit, frequency, topic
FROM (VALUES
  (432, 'Selic target (Copom)', '% a year', 'daily', 'rates'),
  (1178, 'Selic, annualized (252 days)', '% a year', 'daily', 'rates'),
  (11, 'Selic, daily', '% a day', 'daily', 'rates'),
  (4389, 'CDI, annualized (252 days)', '% a year', 'daily', 'rates'),
  (12, 'CDI, daily', '% a day', 'daily', 'rates'),
  (433, 'IPCA inflation, month', '%', 'monthly', 'inflation'),
  (13522, 'IPCA inflation, 12 months', '%', 'monthly', 'inflation'),
  (189, 'IGP-M inflation, month', '%', 'monthly', 'inflation'),
  (1, 'US dollar (PTAX, sell)', 'BRL', 'daily', 'fx'),
  (21619, 'Euro (PTAX, sell)', 'BRL', 'daily', 'fx'),
  (21623, 'Pound sterling (PTAX, sell)', 'BRL', 'daily', 'fx'),
  (24364, 'IBC-Br economic activity, seasonally adjusted', 'index', 'monthly', 'activity'),
  (24369, 'Unemployment rate (PNAD Contínua)', '%', 'monthly', 'activity')
) AS s(code, name, unit, frequency, topic);

-- The serving snapshot vent reads: one Parquet file a table, rewritten whole
-- after the merge (an R2 object is replaced at once, so a reader sees the old
-- file or the new one).
LOAD INTO 's3://vent-data/serve/bcb_series.parquet' REPLACE AS SELECT * FROM 's3://vent-data/lake/bcb_series/';
