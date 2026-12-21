-- Brazil's company registry (CNPJ) as the Receita Federal publishes it whole
-- each month, in three tables:
--   cnpj_companies       one row a company (`cnpj_root`, the first 8 characters
--                        of its CNPJs): name, legal nature, capital, size, and
--                        whether it is in the Simples or MEI tax regime
--   cnpj_establishments  one row a place of business (`cnpj`, 14 characters),
--                        the head office and each branch: status, opening day,
--                        activity (CNAE), city and address
--   cnpj_activity        how many are active, opened and closed over the last 12
--                        months, by city, activity and kind of company
-- CNPJs are text, never a number: since July 2026 new ones may hold letters, and
-- older ones start with zeros. A city is IBGE's `municipality_id`.
--
-- Personal data stays out. The partners' file is not read; no telephone or
-- e-mail is kept. A sole trader (`is_person`: legal nature 213-5 and those that
-- start with 4) is a person, whose company name is their own, often with their
-- CPF, at their home: name, trade name and address are null, and the city,
-- activity, status and dates stay. Any other name loses a CPF written in it.
--
-- The month's files replace the tables; the Receita keeps the months before.
-- They are read from local copies (windmill/fetch/cnpj.ts), staged beside them,
-- as each is read more than once and the site gives half a megabyte a second.
-- The joins go tenth by tenth, by the last character of `cnpj_root`, as a join
-- holds its whole right side in memory whatever --op-memory says.

-- The folder with the month's zips, and the month they are of.
PARAM dir STRING;
PARAM as_of DATE;

LET cities = TABLE (
  SELECT lpad(column1, 4, '0') AS rfb_code, CAST(column2 AS INT) AS municipality_id, m.municipality, m.uf
  FROM 'https://www.gov.br/receitafederal/dados/municipios.csv' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true)
  JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = try_cast(column2 AS INT)
);

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/companies_${i}.parquet' REPLACE AS
  SELECT column1 AS cnpj_root,
         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,
         column3 = '2135' OR starts_with(column3, '4') AS is_person,
         CASE WHEN column3 = '2135' OR starts_with(column3, '4') THEN NULL
              ELSE trim(regexp_replace(column2, '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}-[0-9]{2})', '', 'g')) END AS company,
         column3 AS nature_code,
         try_cast(replace(column5, ',', '.') AS DECIMAL(20, 2)) AS capital_brl,
         CASE column6 WHEN '01' THEN 'micro' WHEN '03' THEN 'small' WHEN '05' THEN 'other' END AS size
  FROM '${dir}/Empresas${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);
END FOR;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/establishments_${i}.parquet' REPLACE AS
  SELECT column1 || column2 || column3 AS cnpj,
         column1 AS cnpj_root,
         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,
         column4 = '1' AS head_office,
         NULLIF(trim(regexp_replace(column5, '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\.[0-9]{3}\.[0-9]{3}-[0-9]{2})', '', 'g')), '') AS trade_name,
         CASE column6 WHEN '01' THEN 'void' WHEN '02' THEN 'active' WHEN '03' THEN 'suspended' WHEN '04' THEN 'unfit' WHEN '08' THEN 'closed' END AS status,
         CAST(try_strptime(column7, '%Y%m%d') AS DATE) AS status_on,
         column8 AS reason_code,
         CASE WHEN column20 = 'EX' THEN NULLIF(column10, '') END AS country_code,
         CAST(try_strptime(column11, '%Y%m%d') AS DATE) AS opened_on,
         column12 AS activity_code,
         NULLIF(column13, '') AS other_activity_codes,
         NULLIF(trim(column14 || ' ' || column15), '') AS street,
         NULLIF(trim(column16), '') AS number,
         NULLIF(trim(regexp_replace(column17, ' +', ' ', 'g')), '') AS complement,
         NULLIF(trim(column18), '') AS district,
         NULLIF(column19, '') AS cep,
         column20 AS rfb_uf,
         lpad(column21, 4, '0') AS rfb_city
  FROM '${dir}/Estabelecimentos${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);
END FOR;

-- The tax regimes, staged as the rest.
LOAD INTO '${dir}/stage/simples.parquet' REPLACE AS
SELECT column1 AS cnpj_root,
       CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,
       column2 = 'S' AS simples,
       CAST(try_strptime(column3, '%Y%m%d') AS DATE) AS simples_since,
       CAST(try_strptime(column4, '%Y%m%d') AS DATE) AS simples_until,
       column5 = 'S' AS mei,
       CAST(try_strptime(column6, '%Y%m%d') AS DATE) AS mei_since,
       CAST(try_strptime(column7, '%Y%m%d') AS DATE) AS mei_until
FROM '${dir}/Simples.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);

-- A company or an establishment listed twice counts once.
FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS tenth FROM RANGE(10)) AS (tenth)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/whole_companies_${tenth}.parquet' REPLACE AS
  SELECT c.cnpj_root, c.company, c.is_person, c.nature_code, n.column2 AS nature, c.capital_brl, c.size,
         COALESCE(s.simples, false) AS simples, s.simples_since, s.simples_until,
         COALESCE(s.mei, false) AS mei, s.mei_since, s.mei_until,
         $as_of AS as_of
  FROM '${dir}/stage/companies_*.parquet' c
  LEFT JOIN (SELECT * FROM '${dir}/stage/simples.parquet' WHERE tenth = $tenth) s ON s.cnpj_root = c.cnpj_root
  LEFT JOIN '${dir}/Naturezas.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) n ON n.column1 = c.nature_code
  WHERE c.tenth = $tenth
  QUALIFY row_number() OVER (PARTITION BY c.cnpj_root ORDER BY c.nature_code = '0000', c.capital_brl DESC, s.simples_since DESC) = 1;

  LOAD INTO '${dir}/stage/whole_establishments_${tenth}.parquet' REPLACE AS
  SELECT e.cnpj, e.cnpj_root, e.head_office, c.company, c.is_person,
         CASE WHEN NOT c.is_person THEN e.trade_name END AS trade_name,
         e.status, e.status_on, r.column2 AS status_reason, e.opened_on,
         e.activity_code, a.column2 AS activity, e.other_activity_codes,
         t.municipality_id, t.municipality, COALESCE(t.uf, NULLIF(e.rfb_uf, 'EX')) AS uf,
         CASE WHEN NOT c.is_person THEN e.cep END AS cep,
         CASE WHEN NOT c.is_person THEN e.district END AS district,
         CASE WHEN NOT c.is_person THEN e.street END AS street,
         CASE WHEN NOT c.is_person THEN e.number END AS number,
         CASE WHEN NOT c.is_person THEN e.complement END AS complement,
         p.column2 AS country,
         c.size, $as_of AS as_of
  FROM '${dir}/stage/establishments_*.parquet' e
  JOIN '${dir}/stage/whole_companies_${tenth}.parquet' c ON c.cnpj_root = e.cnpj_root
  LEFT JOIN cities t ON t.rfb_code = e.rfb_city
  LEFT JOIN '${dir}/Cnaes.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) a ON a.column1 = e.activity_code
  LEFT JOIN '${dir}/Motivos.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) r ON r.column1 = e.reason_code
  LEFT JOIN '${dir}/Paises.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) p ON p.column1 = e.country_code
  WHERE e.tenth = $tenth
  QUALIFY row_number() OVER (PARTITION BY e.cnpj ORDER BY e.status_on DESC) = 1;
END FOR;

LOAD INTO 's3://vent-data/serve/cnpj_companies.parquet' REPLACE AS
SELECT * FROM '${dir}/stage/whole_companies_*.parquet' ORDER BY cnpj_root;

LOAD INTO 's3://vent-data/serve/cnpj_establishments.parquet' REPLACE AS
SELECT * FROM '${dir}/stage/whole_establishments_*.parquet' ORDER BY cnpj;

LOAD INTO 's3://vent-data/serve/cnpj_activity.parquet' REPLACE AS
SELECT municipality_id, municipality, uf, activity_code, activity,
       CASE WHEN is_person THEN 'sole trader' ELSE 'company' END AS kind,
       count(*) FILTER (WHERE status = 'active') AS active,
       count(*) FILTER (WHERE opened_on > $as_of - INTERVAL 12 MONTH) AS opened_12m,
       count(*) FILTER (WHERE status = 'closed' AND status_on > $as_of - INTERVAL 12 MONTH) AS closed_12m,
       max(as_of) AS as_of
FROM '${dir}/stage/whole_establishments_*.parquet'
WHERE municipality_id IS NOT NULL
GROUP BY ALL
HAVING active > 0 OR opened_12m > 0 OR closed_12m > 0
ORDER BY municipality_id, activity_code, kind;

-- How many rows the big tables hold, for the summary of sources (sources.sql),
-- which would read gigabytes to count them.
LOAD INTO 's3://vent-data/serve/cnpj_counts.parquet' REPLACE AS
SELECT 'cnpj_companies' AS tbl, count(*) AS n, $as_of AS as_of FROM '${dir}/stage/whole_companies_*.parquet'
UNION ALL
SELECT 'cnpj_establishments', count(*), $as_of FROM '${dir}/stage/whole_establishments_*.parquet';
