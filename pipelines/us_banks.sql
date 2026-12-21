-- FDIC: every US bank it insures or insured, some 28,000, 4,300 of them open, with
-- its size at its latest report: assets, deposits and income in dollars (the FDIC
-- prints thousands). Asked in three pages of 10,000. US government work, public
-- domain.

LOAD INTO 's3://vent-data/lake/us_banks/' WITH (format = 'delta') REPLACE AS
SELECT CAST(b."CERT" AS INT) AS cert, b."NAME" AS bank, b."CITY" AS city, b."STALP" AS state, NULLIF(b."ZIP", '') AS zip,
       b."ACTIVE" = '1' AS open,
       CAST(NULLIF(b."ASSET", '') AS BIGINT) * 1000 AS assets_usd, CAST(NULLIF(b."DEP", '') AS BIGINT) * 1000 AS deposits_usd,
       CAST(NULLIF(b."NETINC", '') AS BIGINT) * 1000 AS net_income_usd,
       CAST(NULLIF(b."ROA", '') AS DOUBLE) AS return_on_assets_pct, CAST(NULLIF(b."ROE", '') AS DOUBLE) AS return_on_equity_pct,
       CAST(NULLIF(b."OFFDOM", '') AS INT) AS us_offices, NULLIF(b."SPECGRPN", '') AS specialty, NULLIF(b."BKCLASS", '') AS class,
       NULLIF(b."NAMEHCR", '') AS holding_company, NULLIF(b."WEBADDR", '') AS website,
       CAST(try_strptime(b."REPDTE", '%m/%d/%Y') AS DATE) AS report_date,
       CAST(try_strptime(b."ESTYMD", '%m/%d/%Y') AS DATE) AS established_on,
       CASE WHEN b."ACTIVE" <> '1' THEN CAST(try_strptime(b."ENDEFYMD", '%m/%d/%Y') AS DATE) END AS ended_on,
       now() AS fetched_at
FROM (
  SELECT * FROM 'https://api.fdic.gov/banks/institutions?format=csv&limit=10000&offset=0&sort_by=CERT&sort_order=ASC&fields=CERT,NAME,CITY,STNAME,STALP,ZIP,ACTIVE,ASSET,DEP,NETINC,ROA,ROE,ESTYMD,ENDEFYMD,BKCLASS,SPECGRPN,NAMEHCR,OFFDOM,REPDTE,WEBADDR' WITH (format = 'csv', all_varchar = true)
  UNION ALL SELECT * FROM 'https://api.fdic.gov/banks/institutions?format=csv&limit=10000&offset=10000&sort_by=CERT&sort_order=ASC&fields=CERT,NAME,CITY,STNAME,STALP,ZIP,ACTIVE,ASSET,DEP,NETINC,ROA,ROE,ESTYMD,ENDEFYMD,BKCLASS,SPECGRPN,NAMEHCR,OFFDOM,REPDTE,WEBADDR' WITH (format = 'csv', all_varchar = true)
  UNION ALL SELECT * FROM 'https://api.fdic.gov/banks/institutions?format=csv&limit=10000&offset=20000&sort_by=CERT&sort_order=ASC&fields=CERT,NAME,CITY,STNAME,STALP,ZIP,ACTIVE,ASSET,DEP,NETINC,ROA,ROE,ESTYMD,ENDEFYMD,BKCLASS,SPECGRPN,NAMEHCR,OFFDOM,REPDTE,WEBADDR' WITH (format = 'csv', all_varchar = true)
) b;
LOAD INTO 's3://vent-data/serve/us_banks.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/us_banks/' ORDER BY cert;
