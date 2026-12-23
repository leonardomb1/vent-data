// f/data/load_sp_tenders: TCE-SP: tenders and contracts of São Paulo's cities, the years whose files changed, through the relay in Brazil (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/sp_tenders.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The tenders and contracts of São Paulo's cities, from the state audit court: the
 * files it put out or replaced in the last 40 days, or those of TCE_YEARS
 * (`2024,2025`). A year whose files did not change is left as it is; with nothing
 * new, no file is read. Reached through 172.23.0.1:58444, which the host's
 * tcesp-tunnel.service forwards to the court by the relay in Brazil, as in
 * sp_city_spending.ts: one file every four seconds. Each is unpacked
 * by `unzip`, as basalt does not read the few compressed with Deflate64, and UTF8
 * turns the lines some months of 2023 end in, unquoted and of another encoding; the
 * few of them with a separator inside their text are left out. */
const UTF8 = String.raw`import sys
out=sys.stdout.buffer; turned=lost=0
for l in sys.stdin.buffer:
    try: l.decode('utf-8')
    except UnicodeDecodeError:
        if l.count(b';')!=int(sys.argv[1]): lost+=1; continue
        l=l.replace(b'"',b"'").decode('latin-1').encode('utf-8'); turned+=1
    out.write(l)
if turned or lost: print(turned,'lines turned into UTF-8,',lost,'left out',file=sys.stderr)
`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const site = "transparencia.tce.sp.gov.br";
  const ask = async (path: string, method = "GET") => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(4000);
      let why = "", wait = tries * 10_000;
      try {
        const r = await fetch(`https://172.23.0.1:58444${path}`, { method, headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(1_800_000) } as RequestInit);
        if (r.ok) return r;
        why = `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(60 * tries, Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = (e as Error).message;
      }
      if (tries === 6) throw new Error(`${site}${path} by the relay (tcesp-tunnel.service on the host): ${why}`);
      await Bun.sleep(wait);
    }
  };
  const page = await (await ask("/conjunto-de-dados")).text();
  const all = [...new Set([...page.matchAll(/\/sites\/default\/files\/[^"]*\/((licitacao|ajustes)-(\d{4})([^"/]*)\.zip)/g)].map((m) => m[0]))]
    .map((path) => {
      const [, file, kind, year, rest] = path.match(/\/((licitacao|ajustes)-(\d{4})([^"/]*)\.zip)$/)!;
      return { path, file, year, what: kind === "licitacao" ? "offers" : "contracts", part: rest.replace(/_0$/, "").toLowerCase().replace(/[^a-z0-9]/g, "") || "all" };
    });
  if (all.length < 90) throw new Error(`${all.length} files of tenders and contracts on the court's page, 98 expected`);
  const twice = all.map((f) => `${f.what} ${f.year} ${f.part}`).filter((k, i, a) => a.indexOf(k) !== i);
  if (twice.length) throw new Error(`the court lists two files for ${twice.join(", ")}`);
  const wanted = process.env.TCE_YEARS?.split(","), files: typeof all = [];
  for (const f of all) {
    if (wanted ? wanted.includes(f.year) : Date.now() - Date.parse((await ask(f.path, "HEAD")).headers.get("last-modified") ?? "") < 40 * 86400e3) files.push(f);
  }
  const dir = `${process.env.TMPDIR ?? "/tmp"}/vent_data_sp_tenders_${process.pid}`;
  for (const f of files) {
    for (let tries = 1; ; tries++) {
      const r = await ask(f.path), size = Number(r.headers.get("content-length"));
      try {
        await Bun.write(`${dir}/${f.file}`, r);
      } catch (e) {
        console.error(`${f.path}: ${(e as Error).message}`);
      }
      if (size > 0 && Bun.file(`${dir}/${f.file}`).size === size) break;
      if (tries === 4) throw new Error(`${site}${f.path}: cut short`);
    }
    const zip = f.file;
    f.file = zip.replace(".zip", ".csv.gz");
    const p = Bun.spawnSync(["bash", "-o", "pipefail", "-c", 'unzip -p "$1" | python3 -I -c "$3" "$4" | gzip -1 > "$2"', "sh", `${dir}/${zip}`, `${dir}/${f.file}`, UTF8, f.what === "offers" ? "20" : "26"]);
    if (p.exitCode !== 0) throw new Error(`could not unpack ${zip}: ${p.stderr.toString().slice(0, 300)}`);
    if (p.stderr.length) console.error(`${zip}: ${p.stderr.toString().trim()}`);
    await Bun.file(`${dir}/${zip}`).delete();
  }
  await Bun.write(`${dir}/parts.csv`, ["what|year|part|file", ...files.map((f) => `${f.what}|${f.year}|${f.part}|${f.file}`)].join("\n") + "\n");
  return { params: { dir, years: [...new Set(files.map((f) => f.year))].join(",") }, clean: [dir] };
}

const SQL = "-- Tenders and contracts of the cities of São Paulo state (all but the capital)\n-- since 2018, as each sends them to the state audit court (TCE-SP, Audesp phase IV):\n--   sp_tender_offers  every offer: tender, lot, who bid, how much, and who won\n--   sp_contracts      contracts and purchase orders, with their supplier, value and\n--                     term, direct purchases included; `tender_id` leads to the offers\n--   sp_bidders        by year, city and bidder: tenders and lots bid for and won\n-- One serving file a year each. The court's own file repeats an offer for each price\n-- quote and item of its lot, and lists every bidder on every lot, bid or not; here it\n-- is one row an offer made, with the median quote as `estimated_unit_brl` and how many\n-- items the lot has (`item` is named when it is one). Two lots written alike and bid\n-- alike are one row. Some bodies type the price of one unit, others the whole lot's:\n-- `price_of` is `unit` or `lot` by which the offer is near (a fifth to three times the\n-- estimate), null where neither. `result` is won, classified, disqualified, not\n-- qualified, absent, withdrew, not analysed or qualified; bodies fill it in unevenly.\n-- A win may fix a price alone and buy nothing. Ids are unique within a body. Values are as typed, a few with zeros or a comma too\n-- many: read medians, not sums. The court puts the files out about once a year, the\n-- last year by August. They are downloaded first (windmill/fetch/sp_tenders.ts).\n-- Data: TCE-SP.\n-- Run with -j 1: up to basalt 0.19.5 a median of many groups goes wrong on several lanes.\n\n-- The folder of the downloaded files, listed in its parts.csv, and the years to put\n-- together again, comma-separated.\nPARAM dir STRING;\nPARAM years STRING;\n\n-- Three cities bear an older spelling in some files.\nCREATE VIEW places AS\nWITH m AS (SELECT municipality_id, municipality, lower(strip_accents(translate(municipality, '''-', '  '))) AS name FROM 's3://vent-data/serve/municipalities.parquet' WHERE uf = 'SP')\nSELECT municipality_id, municipality, name FROM m\nUNION ALL SELECT municipality_id, municipality, CASE municipality_id WHEN 3516101 THEN 'florinia' ELSE 'sao luis do paraitinga' END FROM m WHERE municipality_id IN (3516101, 3550001);\n\nFOR EACH ROW OF (SELECT year, part, file FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'offers') AS (year, part, file)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/sp_tender_offers/${year}/${part}.parquet' REPLACE AS\n  WITH l AS (\n    SELECT \"Município\" AS city, \"Entidade\" AS body, trim(\"Código da Licitação\") AS tender_id, \"Modalidade de licitação\" AS method, \"Objeto\" AS category, trim(\"Descrição do objeto contratado\") AS lot,\n           nullif(trim(\"Produto (item)\"), '') AS item,\n           try_cast(replace(coalesce(\"Valor unitário orçamento estimativo lote\", \"Valor unitário orçamento estimativo item\"), ',', '.') AS DOUBLE) AS quote,\n           try_cast(replace(coalesce(\"Quantidade orçamento estimativo lote\", \"Quantidade orçamento estimativo item\", \"Quantidade do objeto contratado (item)\"), ',', '.') AS DOUBLE) AS quantity,\n           coalesce(\"Unidade de medida orçamento estimativo lote\", \"Unidade de medida orçamento estimativo item\", \"Unidade do objeto contratado\") AS unit,\n           \"Número do edital\" AS notice, \"Data do edital\" AS notice_date, translate(\"CNPJ do participante candidato\", './- ', '') AS bidder_id, trim(\"Nome do participante candidato\") AS bidder,\n           \"Resultado da Habilitação\" AS result, nullif(try_cast(replace(\"Valor da Proposta\", ',', '.') AS DOUBLE), 0) AS offer\n    FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n    WHERE \"CNPJ do participante candidato\" IS NOT NULL OR \"Nome do participante candidato\" IS NOT NULL\n  )\n  SELECT CAST($year AS INT) AS year, city, body, tender_id, max(method) AS method, max(category) AS category, lot, CASE WHEN count(DISTINCT item) = 1 THEN max(item) END AS item, count(DISTINCT item) AS items,\n         max(quantity) AS quantity, max(unit) AS unit, median(quote) AS estimated_unit_brl, max(notice) AS notice, CAST(try_strptime(max(notice_date), '%d/%m/%Y') AS DATE) AS notice_on,\n         bidder_id, max(bidder) AS bidder,\n         CASE result WHEN 'Classificado - Vencedor' THEN 'won' WHEN 'Classificado' THEN 'classified' WHEN 'Desclassificado' THEN 'disqualified' WHEN 'Inabilitado' THEN 'not qualified'\n              WHEN 'Nao Compareceu' THEN 'absent' WHEN 'Desistiu' THEN 'withdrew' WHEN 'Proposta não analisada' THEN 'not analysed' WHEN 'Habilitado' THEN 'qualified' ELSE lower(result) END AS result,\n         offer AS offer_brl\n  FROM l GROUP BY city, body, tender_id, lot, bidder_id, result, offer;\nEND FOR;\n\nFOR EACH ROW OF (SELECT year, part, file FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'contracts') AS (year, part, file)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/sp_contracts/${year}/${part}.parquet' REPLACE AS\n  SELECT CAST($year AS INT) AS year, \"Município\" AS city, \"Entidade\" AS body, trim(\"Código da Licitação\") AS tender_id, trim(\"Código do Ajuste\") AS contract_id,\n         CASE \"Instrumento\" WHEN 'Contrato' THEN 'contract' WHEN 'Nota de Empenho' THEN 'purchase order' ELSE lower(\"Instrumento\") END AS kind,\n         \"Modalidade de licitação\" AS method, \"Fundamento Legal - dispensa de licitação\" AS legal_basis, \"Objeto da licitação\" AS category, trim(\"Descrição do objeto da licitação\") AS tender_subject, trim(\"Descrição do objeto contratado\") AS subject,\n         try_cast(replace(\"Quantidade do objeto contratado\", ',', '.') AS DOUBLE) AS quantity, \"Unidade do objeto contratado\" AS unit,\n         coalesce(\"Nº do contrato\", \"Nota de Empenho/Documento Similar\") AS number, try_cast(\"Ano do contrato\" AS INT) AS number_year,\n         try_cast(replace(coalesce(\"Valor total do contrato\", \"Valor da Nota de Empenho/Documento Similar\"), ',', '.') AS DOUBLE) AS brl,\n         translate(\"CNPJ da empresa contratada\", './- ', '') AS supplier_id, trim(\"Nome da empresa contratada\") AS supplier,\n         CAST(try_strptime(coalesce(\"Vigência do contrato - Data Assinatura\", \"Data da Nota de Empenho/Documento Similar\"), '%d/%m/%Y') AS DATE) AS signed_on,\n         CAST(try_strptime(\"Vigência do contrato - Data início\", '%d/%m/%Y') AS DATE) AS starts_on, CAST(try_strptime(\"Vigência do contrato - Data Término\", '%d/%m/%Y') AS DATE) AS ends_on\n  FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', all_varchar = true);\nEND FOR;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y WHERE y <> '') AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/sp_tender_offers/${y}.parquet' REPLACE AS\n  SELECT DISTINCT o.year, p.municipality_id, coalesce(p.municipality, o.city) AS municipality, o.body, o.tender_id, o.method, o.category, o.lot, o.item, o.items, o.quantity, o.unit, o.estimated_unit_brl, o.notice, o.notice_on,\n         o.bidder_id, o.bidder, o.result, o.offer_brl,\n         CASE WHEN o.offer_brl BETWEEN 0.2 * o.estimated_unit_brl AND 3 * o.estimated_unit_brl THEN 'unit'\n              WHEN o.offer_brl BETWEEN 0.2 * o.estimated_unit_brl * o.quantity AND 3 * o.estimated_unit_brl * o.quantity THEN 'lot' END AS price_of, now() AS fetched_at\n  FROM 's3://vent-data/lake/sp_tender_offers/${y}/' o LEFT JOIN places p ON p.name = lower(strip_accents(translate(o.city, '''-', '  ')))\n  WHERE (o.offer_brl IS NOT NULL OR o.result = 'won') AND o.city NOT LIKE 'AUDeSP%'\n  ORDER BY municipality_id, body, tender_id, lot, offer_brl, bidder_id;\n  LOAD INTO 's3://vent-data/serve/sp_contracts/${y}.parquet' REPLACE AS\n  SELECT DISTINCT c.year, p.municipality_id, coalesce(p.municipality, c.city) AS municipality, c.body, c.tender_id, c.contract_id, c.kind, c.method, c.legal_basis, c.category, c.tender_subject, c.subject, c.quantity, c.unit, c.number, c.number_year, c.brl, c.supplier_id, c.supplier, c.signed_on, c.starts_on, c.ends_on, now() AS fetched_at\n  FROM 's3://vent-data/lake/sp_contracts/${y}/' c LEFT JOIN places p ON p.name = lower(strip_accents(translate(c.city, '''-', '  ')))\n  WHERE c.city NOT LIKE 'AUDeSP%'\n  ORDER BY municipality_id, signed_on, body, contract_id;\n  LOAD INTO 's3://vent-data/lake/sp_bidders/${y}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT year, municipality_id, municipality, bidder_id, max(bidder) AS bidder, body, tender_id, count(DISTINCT lot) AS lots, count(DISTINCT CASE WHEN result = 'won' THEN lot END) AS lots_won\n    FROM 's3://vent-data/serve/sp_tender_offers/${y}.parquet'\n    WHERE bidder_id IS NOT NULL\n    GROUP BY year, municipality_id, municipality, bidder_id, body, tender_id\n  )\n  SELECT year, municipality_id, municipality, bidder_id, max(bidder) AS bidder, count(*) AS tenders, sum(CASE WHEN lots_won > 0 THEN 1 ELSE 0 END) AS tenders_won, sum(lots) AS lots, sum(lots_won) AS lots_won, now() AS fetched_at\n  FROM t GROUP BY year, municipality_id, municipality, bidder_id;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/sp_bidders.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/sp_bidders/' ORDER BY bidder_id, year, municipality_id;\n\n-- Contracts alone, each in its latest form, for cities/[municipality_id]/contracts.\nLOAD INTO 's3://vent-data/lake/sp_contract_terms.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/serve/sp_contracts/' WHERE kind = 'contract'\nQUALIFY row_number() OVER (PARTITION BY municipality_id, body, contract_id ORDER BY year DESC) = 1\nORDER BY municipality_id, ends_on, body, contract_id;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("sp_tenders", SQL, got.params, ["-j", "1", "--op-memory", "6GiB", "--spill-cap", "40GiB"]);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
