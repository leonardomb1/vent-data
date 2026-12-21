-- Companies and people barred from or fined in dealings with the Brazilian
-- government, one row a sanction: CEIS (barred or suspended from bidding and contracting) and
-- CNEP (punished under the anti-corruption law, with the fine). `sanctioned_id`
-- is a company's CNPJ or a person's CPF, as published; `cnpj_root`, a CNPJ's
-- first 8 characters, is the key of cnpj_companies.
-- `ends_on` is null when none is given. Each run replaces the table by the day's lists, so a sanction lifted
-- goes; Delta keeps the days before. Data from the CGU's Portal da
-- Transparência.

-- The day's files as `<zip> :: <member>`, and the day they are of.
PARAM ceis STRING;
PARAM cnep STRING;
PARAM day DATE;

LOAD INTO 's3://vent-data/lake/sanctions/' WITH (format = 'delta') REPLACE AS
WITH both_lists AS (
  SELECT "CADASTRO", "CÓDIGO DA SANÇÃO", "TIPO DE PESSOA", "CPF OU CNPJ DO SANCIONADO", "NOME DO SANCIONADO", "RAZÃO SOCIAL - CADASTRO RECEITA",
         "NOME FANTASIA - CADASTRO RECEITA", "NÚMERO DO PROCESSO", "CATEGORIA DA SANÇÃO", CAST(NULL AS VARCHAR) AS fine, "DATA INÍCIO SANÇÃO", "DATA FINAL SANÇÃO", "DATA PUBLICAÇÃO", "PUBLICAÇÃO", "DATA DO TRÂNSITO EM JULGADO", "OBSERVAÇÕES",
         "ABRAGÊNCIA DA SANÇÃO", "ÓRGÃO SANCIONADOR", "UF ÓRGÃO SANCIONADOR", "ESFERA ÓRGÃO SANCIONADOR", "FUNDAMENTAÇÃO LEGAL"
  FROM IDENTIFIER($ceis) WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
  UNION ALL
  SELECT "CADASTRO", "CÓDIGO DA SANÇÃO", "TIPO DE PESSOA", "CPF OU CNPJ DO SANCIONADO", "NOME DO SANCIONADO", "RAZÃO SOCIAL - CADASTRO RECEITA",
         "NOME FANTASIA - CADASTRO RECEITA", "NÚMERO DO PROCESSO", "CATEGORIA DA SANÇÃO", "VALOR DA MULTA", "DATA INÍCIO SANÇÃO", "DATA FINAL SANÇÃO", "DATA PUBLICAÇÃO", "PUBLICAÇÃO", "DATA DO TRÂNSITO EM JULGADO", "OBSERVAÇÕES",
         "ABRAGÊNCIA DA SANÇÃO", "ÓRGÃO SANCIONADOR", "UF ÓRGÃO SANCIONADOR", "ESFERA ÓRGÃO SANCIONADOR", "FUNDAMENTAÇÃO LEGAL"
  FROM IDENTIFIER($cnep) WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)
)
SELECT DISTINCT "CADASTRO" AS list,
       CAST("CÓDIGO DA SANÇÃO" AS BIGINT) AS sanction_id,
       CASE "TIPO DE PESSOA" WHEN 'J' THEN 'company' WHEN 'F' THEN 'person' ELSE 'foreign' END AS kind,
       NULLIF("CPF OU CNPJ DO SANCIONADO", '') AS sanctioned_id,
       CASE WHEN "TIPO DE PESSOA" = 'J' AND length("CPF OU CNPJ DO SANCIONADO") = 14 THEN substr("CPF OU CNPJ DO SANCIONADO", 1, 8) END AS cnpj_root,
       COALESCE(NULLIF("RAZÃO SOCIAL - CADASTRO RECEITA", ''), "NOME DO SANCIONADO") AS name,
       NULLIF("NOME FANTASIA - CADASTRO RECEITA", '') AS trade_name,
       "CATEGORIA DA SANÇÃO" AS sanction,
       CAST(replace(replace(NULLIF(fine, ''), '.', ''), ',', '.') AS DECIMAL(18, 2)) AS fine_brl,
       CAST(try_strptime("DATA INÍCIO SANÇÃO", '%d/%m/%Y') AS DATE) AS starts_on,
       CAST(try_strptime("DATA FINAL SANÇÃO", '%d/%m/%Y') AS DATE) AS ends_on,
       CAST(try_strptime("DATA PUBLICAÇÃO", '%d/%m/%Y') AS DATE) AS published_on,
       NULLIF("PUBLICAÇÃO", '') AS published_in,
       CAST(try_strptime("DATA DO TRÂNSITO EM JULGADO", '%d/%m/%Y') AS DATE) AS final_on,
       "ABRAGÊNCIA DA SANÇÃO" AS scope,
       "ÓRGÃO SANCIONADOR" AS agency,
       "UF ÓRGÃO SANCIONADOR" AS agency_uf,
       "ESFERA ÓRGÃO SANCIONADOR" AS agency_level,
       "NÚMERO DO PROCESSO" AS process,
       "FUNDAMENTAÇÃO LEGAL" AS legal_basis,
       NULLIF("OBSERVAÇÕES", '') AS notes,
       $day AS list_day,
       now() AS fetched_at
FROM both_lists;

-- The serving snapshot vent reads: one Parquet file, replaced at once.
LOAD INTO 's3://vent-data/serve/sanctions.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/sanctions/' ORDER BY sanctioned_id, sanction_id;
