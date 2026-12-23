-- Tenders and contracts of the cities of São Paulo state (all but the capital)
-- since 2018, as each sends them to the state audit court (TCE-SP, Audesp phase IV):
--   sp_tender_offers  every offer: tender, lot, who bid, how much, and who won
--   sp_contracts      contracts and purchase orders, with their supplier, value and
--                     term, direct purchases included; `tender_id` leads to the offers
--   sp_bidders        by year, city and bidder: tenders and lots bid for and won
-- One serving file a year each. The court's own file repeats an offer for each price
-- quote and item of its lot, and lists every bidder on every lot, bid or not; here it
-- is one row an offer made, with the median quote as `estimated_unit_brl` and how many
-- items the lot has (`item` is named when it is one). Two lots written alike and bid
-- alike are one row. Some bodies type the price of one unit, others the whole lot's:
-- `price_of` is `unit` or `lot` by which the offer is near (a fifth to three times the
-- estimate), null where neither. `result` is won, classified, disqualified, not
-- qualified, absent, withdrew, not analysed or qualified; bodies fill it in unevenly.
-- A win may fix a price alone and buy nothing. Ids are unique within a body. Values are as typed, a few with zeros or a comma too
-- many: read medians, not sums. The court puts the files out about once a year, the
-- last year by August. They are downloaded first (windmill/fetch/sp_tenders.ts).
-- Data: TCE-SP.
-- Run with -j 1: up to basalt 0.19.5 a median of many groups goes wrong on several lanes.

-- The folder of the downloaded files, listed in its parts.csv, and the years to put
-- together again, comma-separated.
PARAM dir STRING;
PARAM years STRING;

-- Three cities bear an older spelling in some files.
CREATE VIEW places AS
WITH m AS (SELECT municipality_id, municipality, lower(strip_accents(translate(municipality, '''-', '  '))) AS name FROM 's3://vent-data/serve/municipalities.parquet' WHERE uf = 'SP')
SELECT municipality_id, municipality, name FROM m
UNION ALL SELECT municipality_id, municipality, CASE municipality_id WHEN 3516101 THEN 'florinia' ELSE 'sao luis do paraitinga' END FROM m WHERE municipality_id IN (3516101, 3550001);

FOR EACH ROW OF (SELECT year, part, file FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'offers') AS (year, part, file)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/sp_tender_offers/${year}/${part}.parquet' REPLACE AS
  WITH l AS (
    SELECT "Município" AS city, "Entidade" AS body, trim("Código da Licitação") AS tender_id, "Modalidade de licitação" AS method, "Objeto" AS category, trim("Descrição do objeto contratado") AS lot,
           nullif(trim("Produto (item)"), '') AS item,
           try_cast(replace(coalesce("Valor unitário orçamento estimativo lote", "Valor unitário orçamento estimativo item"), ',', '.') AS DOUBLE) AS quote,
           try_cast(replace(coalesce("Quantidade orçamento estimativo lote", "Quantidade orçamento estimativo item", "Quantidade do objeto contratado (item)"), ',', '.') AS DOUBLE) AS quantity,
           coalesce("Unidade de medida orçamento estimativo lote", "Unidade de medida orçamento estimativo item", "Unidade do objeto contratado") AS unit,
           "Número do edital" AS notice, "Data do edital" AS notice_date, translate("CNPJ do participante candidato", './- ', '') AS bidder_id, trim("Nome do participante candidato") AS bidder,
           "Resultado da Habilitação" AS result, nullif(try_cast(replace("Valor da Proposta", ',', '.') AS DOUBLE), 0) AS offer
    FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', all_varchar = true)
    WHERE "CNPJ do participante candidato" IS NOT NULL OR "Nome do participante candidato" IS NOT NULL
  )
  SELECT CAST($year AS INT) AS year, city, body, tender_id, max(method) AS method, max(category) AS category, lot, CASE WHEN count(DISTINCT item) = 1 THEN max(item) END AS item, count(DISTINCT item) AS items,
         max(quantity) AS quantity, max(unit) AS unit, median(quote) AS estimated_unit_brl, max(notice) AS notice, CAST(try_strptime(max(notice_date), '%d/%m/%Y') AS DATE) AS notice_on,
         bidder_id, max(bidder) AS bidder,
         CASE result WHEN 'Classificado - Vencedor' THEN 'won' WHEN 'Classificado' THEN 'classified' WHEN 'Desclassificado' THEN 'disqualified' WHEN 'Inabilitado' THEN 'not qualified'
              WHEN 'Nao Compareceu' THEN 'absent' WHEN 'Desistiu' THEN 'withdrew' WHEN 'Proposta não analisada' THEN 'not analysed' WHEN 'Habilitado' THEN 'qualified' ELSE lower(result) END AS result,
         offer AS offer_brl
  FROM l GROUP BY city, body, tender_id, lot, bidder_id, result, offer;
END FOR;

FOR EACH ROW OF (SELECT year, part, file FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'contracts') AS (year, part, file)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/lake/sp_contracts/${year}/${part}.parquet' REPLACE AS
  SELECT CAST($year AS INT) AS year, "Município" AS city, "Entidade" AS body, trim("Código da Licitação") AS tender_id, trim("Código do Ajuste") AS contract_id,
         CASE "Instrumento" WHEN 'Contrato' THEN 'contract' WHEN 'Nota de Empenho' THEN 'purchase order' ELSE lower("Instrumento") END AS kind,
         "Modalidade de licitação" AS method, "Fundamento Legal - dispensa de licitação" AS legal_basis, "Objeto da licitação" AS category, trim("Descrição do objeto da licitação") AS tender_subject, trim("Descrição do objeto contratado") AS subject,
         try_cast(replace("Quantidade do objeto contratado", ',', '.') AS DOUBLE) AS quantity, "Unidade do objeto contratado" AS unit,
         coalesce("Nº do contrato", "Nota de Empenho/Documento Similar") AS number, try_cast("Ano do contrato" AS INT) AS number_year,
         try_cast(replace(coalesce("Valor total do contrato", "Valor da Nota de Empenho/Documento Similar"), ',', '.') AS DOUBLE) AS brl,
         translate("CNPJ da empresa contratada", './- ', '') AS supplier_id, trim("Nome da empresa contratada") AS supplier,
         CAST(try_strptime(coalesce("Vigência do contrato - Data Assinatura", "Data da Nota de Empenho/Documento Similar"), '%d/%m/%Y') AS DATE) AS signed_on,
         CAST(try_strptime("Vigência do contrato - Data início", '%d/%m/%Y') AS DATE) AS starts_on, CAST(try_strptime("Vigência do contrato - Data Término", '%d/%m/%Y') AS DATE) AS ends_on
  FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', all_varchar = true);
END FOR;

FOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y WHERE y <> '') AS (y)
  SEQUENTIAL
  LOAD INTO 's3://vent-data/serve/sp_tender_offers/${y}.parquet' REPLACE AS
  SELECT DISTINCT o.year, p.municipality_id, coalesce(p.municipality, o.city) AS municipality, o.body, o.tender_id, o.method, o.category, o.lot, o.item, o.items, o.quantity, o.unit, o.estimated_unit_brl, o.notice, o.notice_on,
         o.bidder_id, o.bidder, o.result, o.offer_brl,
         CASE WHEN o.offer_brl BETWEEN 0.2 * o.estimated_unit_brl AND 3 * o.estimated_unit_brl THEN 'unit'
              WHEN o.offer_brl BETWEEN 0.2 * o.estimated_unit_brl * o.quantity AND 3 * o.estimated_unit_brl * o.quantity THEN 'lot' END AS price_of, now() AS fetched_at
  FROM 's3://vent-data/lake/sp_tender_offers/${y}/' o LEFT JOIN places p ON p.name = lower(strip_accents(translate(o.city, '''-', '  ')))
  WHERE (o.offer_brl IS NOT NULL OR o.result = 'won') AND o.city NOT LIKE 'AUDeSP%'
  ORDER BY municipality_id, body, tender_id, lot, offer_brl, bidder_id;
  LOAD INTO 's3://vent-data/serve/sp_contracts/${y}.parquet' REPLACE AS
  SELECT DISTINCT c.year, p.municipality_id, coalesce(p.municipality, c.city) AS municipality, c.body, c.tender_id, c.contract_id, c.kind, c.method, c.legal_basis, c.category, c.tender_subject, c.subject, c.quantity, c.unit, c.number, c.number_year, c.brl, c.supplier_id, c.supplier, c.signed_on, c.starts_on, c.ends_on, now() AS fetched_at
  FROM 's3://vent-data/lake/sp_contracts/${y}/' c LEFT JOIN places p ON p.name = lower(strip_accents(translate(c.city, '''-', '  ')))
  WHERE c.city NOT LIKE 'AUDeSP%'
  ORDER BY municipality_id, signed_on, body, contract_id;
  LOAD INTO 's3://vent-data/lake/sp_bidders/${y}.parquet' REPLACE AS
  WITH t AS (
    SELECT year, municipality_id, municipality, bidder_id, max(bidder) AS bidder, body, tender_id, count(DISTINCT lot) AS lots, count(DISTINCT CASE WHEN result = 'won' THEN lot END) AS lots_won
    FROM 's3://vent-data/serve/sp_tender_offers/${y}.parquet'
    WHERE bidder_id IS NOT NULL
    GROUP BY year, municipality_id, municipality, bidder_id, body, tender_id
  )
  SELECT year, municipality_id, municipality, bidder_id, max(bidder) AS bidder, count(*) AS tenders, sum(CASE WHEN lots_won > 0 THEN 1 ELSE 0 END) AS tenders_won, sum(lots) AS lots, sum(lots_won) AS lots_won, now() AS fetched_at
  FROM t GROUP BY year, municipality_id, municipality, bidder_id;
END FOR;

LOAD INTO 's3://vent-data/serve/sp_bidders.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/lake/sp_bidders/' ORDER BY bidder_id, year, municipality_id;

-- Contracts alone, each in its latest form, for cities/[municipality_id]/contracts.
LOAD INTO 's3://vent-data/lake/sp_contract_terms.parquet' REPLACE AS
SELECT * FROM 's3://vent-data/serve/sp_contracts/' WHERE kind = 'contract'
QUALIFY row_number() OVER (PARTITION BY municipality_id, body, contract_id ORDER BY year DESC) = 1
ORDER BY municipality_id, ends_on, body, contract_id;
