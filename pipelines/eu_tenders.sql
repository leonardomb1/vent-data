-- Public tenders of the EU and its neighbours above the size that must be
-- published in the EU's journal (TED), since 2024:
--   eu_tenders  what is asked for: the buyer, what, how much, until when
--   eu_awards   what came of it, lot by lot: who won, for how much, against how
--               many bids; a lot nobody won has a row without a winner
-- Norway, Switzerland, Iceland and the candidate countries publish there too.
-- Notices are kept by day of publication; one corrected later is left out, its
-- correction stays. Amounts are as published, slips included, and turned to euros
-- at the ECB's average of the month. When companies win together (winners > 1)
-- each has a row and value_eur is the whole contract's: share_eur divides it. A
-- framework's amount is its ceiling, which some buyers (Romania's above all) give
-- again for each winner, contract and later notice, so add up only the rows that
-- are summable: no framework, and under a billion euros, above which most are
-- slips. The same winner, lot and amount again in a notice is one row, times says
-- how often. A third of January 2024 is missing, in an older format. Contract
-- changes and contracts given without a call are not here. Downloaded first
-- (windmill/fetch/eu_tenders.ts). Reuse with the source credited.

-- The folder of the files, their days (20261224) and those days' years.
PARAM dir STRING;
PARAM days STRING;
PARAM years STRING;

FOR EACH ROW OF (SELECT d FROM (SELECT $days AS all_days FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_days, ',')) AS d) AS (d)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/eu_tenders/${d}.parquet' REPLACE AS
  SELECT CAST($d AS INT) AS day, * EXCEPT (published, version, buyers, lots, deadline, estimated_value, eu_funded),
         TRY_CAST(published AS DATE) AS published, TRY_CAST(version AS INT) AS version, TRY_CAST(buyers AS INT) AS buyers, TRY_CAST(lots AS INT) AS lots, TRY_CAST(deadline AS DATE) AS deadline,
         TRY_CAST(estimated_value AS DOUBLE) AS estimated_value, CASE eu_funded WHEN 'true' THEN true WHEN 'false' THEN false END AS eu_funded, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/t_${d}.csv' WITH (format = 'csv', all_varchar = true)) t;

  LOAD INTO 's3://vent-data/lake/eu_awards/${d}.parquet' REPLACE AS
  SELECT CAST($d AS INT) AS day, * EXCEPT (published, version, bids, winners, contract_value, notice_value, award_date, contract_date, framework),
         TRY_CAST(published AS DATE) AS published, TRY_CAST(version AS INT) AS version, TRY_CAST(bids AS INT) AS bids, TRY_CAST(winners AS INT) AS winners, TRY_CAST(contract_value AS DOUBLE) AS contract_value,
         TRY_CAST(notice_value AS DOUBLE) AS notice_value, TRY_CAST(award_date AS DATE) AS award_date, TRY_CAST(contract_date AS DATE) AS contract_date, CASE framework WHEN 'true' THEN true WHEN 'false' THEN false END AS framework, now() AS fetched_at
  FROM (SELECT * FROM '${dir}/a_${d}.csv' WITH (format = 'csv', all_varchar = true)) a;
END FOR;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/eu_tenders/${y}.parquet' REPLACE AS
  WITH fx AS (SELECT currency, year(date) * 100 + month(date) AS ym, avg(per_euro) AS per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' WHERE date >= DATE '2023-01-01' GROUP BY currency, year(date) * 100 + month(date)),
  last_fx AS (SELECT currency, per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' QUALIFY row_number() OVER (PARTITION BY currency ORDER BY date DESC) = 1),
  c AS (SELECT iso3, iso2 FROM 's3://vent-data/serve/wdi_countries.parquet'),
  gone AS (SELECT DISTINCT lower(ltrim(replaces, '0')) AS k FROM 's3://vent-data/lake/eu_tenders/' WHERE replaces <> '' AND day >= CAST($y AS INT) * 10000)
  SELECT t.notice_id, t.published, COALESCE(bc.iso2, t.buyer_country) AS buyer_country, t.buyer, NULLIF(t.buyer_id, '') AS buyer_id, NULLIF(t.buyer_city, '') AS buyer_city, NULLIF(t.buyer_region, '') AS buyer_region, t.buyers,
         t.title, t.language, t.procedure_type, t.nature, t.cpv, COALESCE(pc.iso2, NULLIF(t.place_country, '')) AS place_country, NULLIF(t.place_region, '') AS place_region,
         t.estimated_value, NULLIF(t.currency, '') AS currency, CASE WHEN t.currency = 'EUR' THEN t.estimated_value ELSE t.estimated_value / COALESCE(fx.per_euro, lf.per_euro) END AS estimated_eur,
         t.lots, t.deadline, t.eu_funded, t.procedure_id, t.fetched_at
  FROM 's3://vent-data/lake/eu_tenders/' t
  LEFT JOIN c bc ON bc.iso3 = t.buyer_country LEFT JOIN c pc ON pc.iso3 = t.place_country
  LEFT JOIN fx ON fx.currency = t.currency AND fx.ym = t.day / 100 LEFT JOIN last_fx lf ON lf.currency = t.currency
  LEFT JOIN gone g1 ON g1.k = t.notice_id LEFT JOIN gone g2 ON g2.k = lower(ltrim(t.uuid || '-' || lpad(CAST(t.version AS VARCHAR), 2, '0'), '0'))
  WHERE t.day / 10000 = CAST($y AS INT) AND g1.k IS NULL AND g2.k IS NULL
  ORDER BY buyer_country, cpv, published, notice_id;

  LOAD INTO 's3://vent-data/serve/eu_awards/${y}.parquet' REPLACE AS
  SELECT v.*, NOT COALESCE(v.framework, false) AND v.share_eur < 1000000000 AS summable
  FROM (
  WITH fx AS (SELECT currency, year(date) * 100 + month(date) AS ym, avg(per_euro) AS per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' WHERE date >= DATE '2023-01-01' GROUP BY currency, year(date) * 100 + month(date)),
  last_fx AS (SELECT currency, per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' QUALIFY row_number() OVER (PARTITION BY currency ORDER BY date DESC) = 1),
  c AS (SELECT iso3, iso2 FROM 's3://vent-data/serve/wdi_countries.parquet'),
  gone AS (SELECT DISTINCT lower(ltrim(replaces, '0')) AS k FROM 's3://vent-data/lake/eu_awards/' WHERE replaces <> '' AND day >= CAST($y AS INT) * 10000),
  d AS (
    SELECT *, count(*) OVER (PARTITION BY notice_id, lot, winner, winner_id, contract_value) AS times FROM 's3://vent-data/lake/eu_awards/' WHERE day / 10000 = CAST($y AS INT)
    QUALIFY row_number() OVER (PARTITION BY notice_id, lot, winner, winner_id, contract_value ORDER BY contract_date) = 1
  )
  SELECT a.notice_id, a.published, COALESCE(bc.iso2, a.buyer_country) AS buyer_country, a.buyer, NULLIF(a.buyer_id, '') AS buyer_id, NULLIF(a.buyer_city, '') AS buyer_city, NULLIF(a.buyer_region, '') AS buyer_region,
         a.title, a.language, a.procedure_type, a.lot, NULLIF(a.lot_title, '') AS lot_title, a.nature, a.cpv, COALESCE(pc.iso2, NULLIF(a.place_country, '')) AS place_country, NULLIF(a.place_region, '') AS place_region,
         a.result, a.bids, NULLIF(a.winner, '') AS winner, NULLIF(a.winner_id, '') AS winner_id, COALESCE(wc.iso2, NULLIF(a.winner_country, '')) AS winner_country, NULLIF(a.winner_city, '') AS winner_city, NULLIF(a.winner_region, '') AS winner_region,
         NULLIF(a.winner_size, '') AS winner_size, a.winners, a.contract_value, NULLIF(a.currency, '') AS currency,
         CASE WHEN a.currency = 'EUR' THEN a.contract_value ELSE a.contract_value / COALESCE(fx.per_euro, lf.per_euro) END AS value_eur,
         CASE WHEN a.currency = 'EUR' THEN a.contract_value ELSE a.contract_value / COALESCE(fx.per_euro, lf.per_euro) END / a.winners AS share_eur,
         CASE WHEN year(a.award_date) >= 2010 THEN a.award_date END AS award_date, CASE WHEN year(a.contract_date) >= 2010 THEN a.contract_date END AS contract_date, a.framework, a.times, a.procedure_id, a.fetched_at
  FROM d a
  LEFT JOIN c bc ON bc.iso3 = a.buyer_country LEFT JOIN c pc ON pc.iso3 = a.place_country LEFT JOIN c wc ON wc.iso3 = a.winner_country
  LEFT JOIN fx ON fx.currency = a.currency AND fx.ym = a.day / 100 LEFT JOIN last_fx lf ON lf.currency = a.currency
  LEFT JOIN gone g1 ON g1.k = a.notice_id LEFT JOIN gone g2 ON g2.k = lower(ltrim(a.uuid || '-' || lpad(CAST(a.version AS VARCHAR), 2, '0'), '0'))
  WHERE g1.k IS NULL AND g2.k IS NULL
  ) v
  ORDER BY buyer_country, cpv, published, notice_id, lot;
END FOR;
