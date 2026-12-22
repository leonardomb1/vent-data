-- ANP: oil and gas royalties due to each city, month by month since November
-- 2008, in reais: the part due at the minimum 5% rate and the part above it. One
-- file a year, without accents and with some old spellings, matched here to
-- IBGE's cities; they are joined first by windmill/fetch/anp_royalties.ts, which
-- takes the months these files don't have yet from ANP's monthly workbook. The
-- files count days from 1899-12-30, as Excel does. In 2018 Embu-Guaçu is also
-- written Embu: it is the smaller of the two, as in every other year. Brazilian
-- federal open data.

-- The folder of the prepared file.
PARAM dir STRING;

LOAD INTO 's3://vent-data/lake/anp_royalties/' WITH (format = 'delta') REPLACE AS
WITH old_names (uf, old, now_named) AS (
  VALUES ('SP', 'embu', 'embudasartes'), ('RJ', 'parati', 'paraty'), ('RJ', 'trajanodemorais', 'trajanodemoraes'),
         ('RN', 'acu', 'assu'), ('RN', 'augustosevero', 'campogrande'), ('SE', 'amparodesaofrancisco', 'amparodosaofrancisco'),
         ('SE', 'grachocardoso', 'gracchocardoso'), ('SP', 'mojidascruzes', 'mogidascruzes'), ('BA', 'santateresinha', 'santaterezinha'),
         ('SP', 'saoluisdoparaitinga', 'saoluizdoparaitinga'), ('CE', 'itapage', 'itapaje'), ('MG', 'queluzita', 'queluzito'),
         ('RN', 'ares', 'arez'), ('RN', 'presidentejuscelino', 'serracaiada')
),
cities AS (
  SELECT municipality_id, uf, regexp_replace(lower(strip_accents(municipality)), '[^a-z]', '', 'g') AS name
  FROM 's3://vent-data/lake/municipalities/'
),
r AS (
  SELECT CAST(DATE '1899-12-30' + INTERVAL (CAST(accrued AS INT)) DAY AS DATE) AS accrued_month,
         CAST(DATE '1899-12-30' + INTERVAL (CAST(paid AS INT)) DAY AS DATE) AS paid_month,
         upper(uf) AS uf,
         regexp_replace(CASE WHEN city LIKE '%-' || uf THEN substr(city, 1, length(city) - 3) ELSE city END, '[^a-z]', '', 'g') AS name,
         CAST(replace(COALESCE(NULLIF(NULLIF(minimum, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS minimum_brl,
         CAST(replace(COALESCE(NULLIF(NULLIF(excess, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS excess_brl
  FROM (SELECT * FROM '${dir}/royalties.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f
),
named AS (
  SELECT r.accrued_month, r.paid_month, r.uf, r.minimum_brl, r.excess_brl,
         CASE WHEN r.name = 'embu' AND row_number() OVER (PARTITION BY r.accrued_month, r.uf, r.name ORDER BY r.minimum_brl DESC) = 2 THEN 'embuguacu'
              ELSE COALESCE(o.now_named, r.name) END AS name
  FROM r LEFT JOIN old_names o ON o.uf = r.uf AND o.old = r.name
)
SELECT c.municipality_id, n.uf, n.accrued_month, n.paid_month, n.minimum_brl, n.excess_brl,
       n.minimum_brl + n.excess_brl AS royalties_brl, now() AS fetched_at
FROM named n LEFT JOIN cities c ON c.uf = n.uf AND c.name = n.name;
LOAD INTO 's3://vent-data/serve/anp_royalties.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/anp_royalties/' ORDER BY municipality_id, accrued_month;
