-- Brazil's company registry (CNPJ) as the Receita Federal publishes it whole
-- each month, in four tables:
--   cnpj_companies       one row a company (`cnpj_root`, the first 8 characters
--                        of its CNPJs): name, legal nature, capital, size, and
--                        whether it is in the Simples or MEI tax regime
--   cnpj_partners        one row a partner, director or administrator of a
--                        company: a person, a company (`partner_root` is then
--                        its key here) or a foreigner, the role and since when
--   cnpj_establishments  one row a place of business (`cnpj`, 14 characters),
--                        the head office and each branch: status, opening day,
--                        activity (CNAE), city, address, telephones and
--                        e-mail
--   cnpj_activity        how many are active, opened and closed over the last 12
--                        months, by city, activity and kind of company
-- CNPJs are text, never a number: since July 2026 new ones may hold letters, and
-- older ones start with zeros. A city is IBGE's `municipality_id`.
--
-- Everything is as the Receita publishes it, people included. A sole trader
-- (`is_person`: legal nature 213-5 and those that start with 4) is a person,
-- whose company name is their own, often with their CPF, and whose address may be
-- their home. A partner's CPF comes masked by the Receita (***264892**).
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
         NULLIF(trim(column2), '') AS company,
         column3 AS nature_code,
         try_cast(replace(column5, ',', '.') AS DECIMAL(20, 2)) AS capital_brl,
         CASE column6 WHEN '01' THEN 'micro' WHEN '03' THEN 'small' WHEN '05' THEN 'other' END AS size,
         column4 AS role_code,
         NULLIF(trim(column7), '') AS government_body
  FROM '${dir}/Empresas${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);
END FOR;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/establishments_${i}.parquet' REPLACE AS
  SELECT column1 || column2 || column3 AS cnpj,
         column1 AS cnpj_root,
         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,
         column4 = '1' AS head_office,
         NULLIF(trim(column5), '') AS trade_name,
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
         lpad(column21, 4, '0') AS rfb_city,
         NULLIF(trim(column9), '') AS foreign_city,
         NULLIF(trim(column22 || ' ' || column23), '') AS phone,
         NULLIF(trim(column24 || ' ' || column25), '') AS phone_2,
         NULLIF(trim(column26 || ' ' || column27), '') AS fax,
         NULLIF(lower(trim(column28)), '') AS email,
         NULLIF(trim(column29), '') AS special_situation,
         CAST(try_strptime(column30, '%Y%m%d') AS DATE) AS special_situation_on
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
         q.column2 AS responsible_role, c.government_body,
         COALESCE(s.simples, false) AS simples, s.simples_since, s.simples_until,
         COALESCE(s.mei, false) AS mei, s.mei_since, s.mei_until,
         $as_of AS as_of
  FROM '${dir}/stage/companies_*.parquet' c
  LEFT JOIN (SELECT * FROM '${dir}/stage/simples.parquet' WHERE tenth = $tenth) s ON s.cnpj_root = c.cnpj_root
  LEFT JOIN '${dir}/Naturezas.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) n ON n.column1 = c.nature_code
  LEFT JOIN '${dir}/Qualificacoes.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) q ON q.column1 = c.role_code
  WHERE c.tenth = $tenth
  QUALIFY row_number() OVER (PARTITION BY c.cnpj_root ORDER BY c.nature_code = '0000', c.capital_brl DESC, s.simples_since DESC) = 1;

  LOAD INTO '${dir}/stage/whole_establishments_${tenth}.parquet' REPLACE AS
  SELECT e.cnpj, e.cnpj_root, e.head_office, c.company, c.is_person,
         e.trade_name,
         e.status, e.status_on, r.column2 AS status_reason, e.opened_on,
         e.activity_code, a.column2 AS activity, e.other_activity_codes,
         t.municipality_id, t.municipality, COALESCE(t.uf, NULLIF(e.rfb_uf, 'EX')) AS uf,
         e.cep,
         e.district,
         e.street,
         e.number,
         e.complement,
         e.foreign_city, p.column2 AS country,
         e.phone, e.phone_2, e.fax, e.email,
         e.special_situation, e.special_situation_on,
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

-- The same by name, to find a company by it: `name` is the company's without the
-- number a newer sole trader's starts with (12.345.678 MARIA DA SILVA). Companies
-- (`person` 0) come first, sole traders (1) after, so either is read alone.
LOAD INTO 's3://vent-data/serve/cnpj_companies_by_name.parquet' REPLACE AS
SELECT regexp_replace(company, '^[0-9]{2}\.[0-9]{3}\.[0-9]{3} ', '') AS name,
       cnpj_root, CAST(is_person AS INT) AS person, nature, capital_brl, size, simples, mei, as_of
FROM '${dir}/stage/whole_companies_*.parquet' WHERE company IS NOT NULL
ORDER BY person, name, cnpj_root;

LOAD INTO 's3://vent-data/serve/cnpj_establishments.parquet' REPLACE AS
SELECT * FROM '${dir}/stage/whole_establishments_*.parquet' ORDER BY cnpj;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/partners_${i}.parquet' REPLACE AS
  SELECT column1 AS cnpj_root,
         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,
         CASE column2 WHEN '1' THEN 'company' WHEN '2' THEN 'person' WHEN '3' THEN 'foreign' END AS partner_kind,
         NULLIF(trim(column3), '') AS partner,
         NULLIF(column4, '') AS partner_id,
         column5 AS role_code,
         CAST(try_strptime(column6, '%Y%m%d') AS DATE) AS since,
         NULLIF(column7, '') AS country_code,
         CASE WHEN column9 <> '' THEN NULLIF(column8, '***000000**') END AS representative_id,
         NULLIF(trim(column9), '') AS representative,
         column10 AS representative_role_code,
         CASE column11 WHEN '1' THEN '0-12' WHEN '2' THEN '13-20' WHEN '3' THEN '21-30' WHEN '4' THEN '31-40' WHEN '5' THEN '41-50'
                       WHEN '6' THEN '51-60' WHEN '7' THEN '61-70' WHEN '8' THEN '71-80' WHEN '9' THEN '81+' END AS age
  FROM '${dir}/Socios${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);
END FOR;

FOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS tenth FROM RANGE(10)) AS (tenth)
  SEQUENTIAL
  LOAD INTO '${dir}/stage/whole_partners_${tenth}.parquet' REPLACE AS
  SELECT s.cnpj_root, c.company, s.partner_kind, s.partner, s.partner_id,
         CASE WHEN s.partner_kind = 'company' THEN substr(s.partner_id, 1, 8) END AS partner_root,
         q.column2 AS role, s.since, s.age, p.column2 AS country,
         s.representative, s.representative_id, CASE WHEN s.representative IS NOT NULL THEN r.column2 END AS representative_role,
         $as_of AS as_of
  FROM '${dir}/stage/partners_*.parquet' s
  LEFT JOIN '${dir}/stage/whole_companies_${tenth}.parquet' c ON c.cnpj_root = s.cnpj_root
  LEFT JOIN '${dir}/Qualificacoes.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) q ON q.column1 = s.role_code
  LEFT JOIN '${dir}/Qualificacoes.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) r ON r.column1 = s.representative_role_code
  LEFT JOIN '${dir}/Paises.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) p ON p.column1 = lpad(s.country_code, 3, '0')
  WHERE s.tenth = $tenth;
END FOR;

LOAD INTO 's3://vent-data/serve/cnpj_partners.parquet' REPLACE AS
SELECT * FROM '${dir}/stage/whole_partners_*.parquet' ORDER BY cnpj_root, partner;

-- The same by partner, to find what a person or a company has a part in.
LOAD INTO 's3://vent-data/serve/cnpj_partners_by_name.parquet' REPLACE AS
SELECT * FROM '${dir}/stage/whole_partners_*.parquet' ORDER BY partner, cnpj_root;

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
SELECT 'cnpj_establishments', count(*), $as_of FROM '${dir}/stage/whole_establishments_*.parquet'
UNION ALL
SELECT 'cnpj_partners', count(*), $as_of FROM '${dir}/stage/whole_partners_*.parquet';
