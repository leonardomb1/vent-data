// f/data/load_sp_city_spending: TCE-SP: what São Paulo's cities spend and take in this year, through the relay in Brazil (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/sp_city_spending.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** What São Paulo's cities spend and take in, from the state audit court. A closed
 * year is one file of every city; the current year is one file a city. By itself it
 * takes the current year whole, and a yearly file the court replaced in the last
 * eight days. TCE_YEARS (`2023,2024`) takes those closed years instead, and
 * TCE_CITIES (`indaiatuba,itu`) those cities of the current year. The court's site
 * answers only Brazilian addresses, so it is reached through 172.23.0.1:58444, which
 * the host's tcesp-tunnel.service forwards to it by the relay in Brazil; the
 * certificate checked is still the court's. It answers 429 to a hurried reader: one
 * file every four seconds. The yearly spending of 2014 to 2017 is compressed with
 * Deflate64, which basalt does not read: `unzip` unpacks it. */
const LAYOUTS = { nr_identificador_despesa: "two", identificador_despesa: "one", ds_tipo: "two", ds_rubrica: "one" };

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { constants, inflateRawSync } = await import("node:zlib");
  const site = "transparencia.tce.sp.gov.br", files = "/sites/default/files";
  const ask = async (path: string, method = "GET") => {
    for (let tries = 1; ; tries++) {
      await Bun.sleep(4000);
      let why = "", wait = tries * 10_000;
      try {
        const r = await fetch(`https://172.23.0.1:58444${path}`, { method, headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(3_600_000) } as RequestInit);
        if (r.ok || r.status === 404) return r;
        why = `HTTP ${r.status}`;
        if (r.status === 429) wait = 1000 * Math.max(60 * tries, Number(r.headers.get("retry-after")) || 0);
      } catch (e) {
        why = (e as Error).message;
      }
      if (tries === 6) throw new Error(`${site}${path} by the relay (tcesp-tunnel.service on the host): ${why}`);
      await Bun.sleep(wait);
    }
  };
  const dir = `${process.env.TMPDIR ?? "/tmp"}/vent_data_sp_city_spending_${process.pid}`;
  const keep = async (path: string, to: string) => {
    for (let tries = 1; ; tries++) {
      const r = await ask(path);
      if (r.status === 404) return false;
      const size = Number(r.headers.get("content-length"));
      try {
        await Bun.write(`${dir}/${to}`, r);
      } catch (e) {
        console.error(`${path}: ${(e as Error).message}`);
      }
      if (size > 0 && Bun.file(`${dir}/${to}`).size === size) return true;
      if (tries === 4) throw new Error(`${site}${path}: cut short, ${Bun.file(`${dir}/${to}`).size} of ${size} bytes`);
    }
  };
  // A file's name, unpacked if need be, and its layout, told by its first line.
  const look = async (zip: string) => {
    const head = Buffer.from(await Bun.file(`${dir}/${zip}`).slice(0, 65536).arrayBuffer());
    let file = zip, first = "";
    if (head.readUInt16LE(8) === 9) {
      file = zip.replace(".zip", ".csv");
      const p = Bun.spawnSync(["sh", "-c", 'unzip -p "$1" > "$2"', "sh", `${dir}/${zip}`, `${dir}/${file}`]);
      if (p.exitCode !== 0) throw new Error(`could not unpack ${zip}: ${p.stderr.toString().slice(0, 300)}`);
      await Bun.file(`${dir}/${zip}`).delete();
      first = await Bun.file(`${dir}/${file}`).slice(0, 4096).text();
    } else first = inflateRawSync(head.subarray(30 + head.readUInt16LE(26) + head.readUInt16LE(28)), { finishFlush: constants.Z_SYNC_FLUSH }).toString("latin1");
    const names = first.split("\n")[0].trim().split(";");
    const layout = Object.entries(LAYOUTS).find(([c]) => names.includes(c))?.[1];
    if (!layout) throw new Error(`${zip}: the court changed its columns: ${names.join(";").slice(0, 600)}`);
    return `${file}|${layout}`;
  };
  const spending: string[] = [], income: string[] = [];
  const now = new Date().getUTCFullYear();
  let years = process.env.TCE_YEARS?.split(",") ?? [];
  if (!years.length && !process.env.TCE_CITIES) for (const y of [now - 2, now - 1]) {
    const r = await ask(`${files}/conjunto-dados/despesas-${y}.zip`, "HEAD");
    if (r.ok && Date.now() - Date.parse(r.headers.get("last-modified") ?? "") < 8 * 86400e3) years.push(String(y));
  }
  for (const y of years) for (const [name, list] of [["despesas", spending], ["receitas", income]] as const) {
    if (!(await keep(`${files}/conjunto-dados/${name}-${y}.zip`, `${name}-${y}.zip`))) throw new Error(`the court has no ${name}-${y}.zip`);
    list.push(`${y}|${await look(`${name}-${y}.zip`)}|serve/${name === "despesas" ? "sp_city_spending" : "sp_city_income"}/${y}`);
  }
  let current = "";
  if (!process.env.TCE_YEARS) {
    const all = ((await (await ask("/api/json/municipios")).json()) as { municipio: string }[]).map((c) => c.municipio);
    if (all.length < 640) throw new Error(`${all.length} cities in the court's list, 644 expected`);
    const cities = process.env.TCE_CITIES?.split(",") ?? all;
    for (const c of cities) for (const [name, list] of [["despesas", spending], ["receitas", income]] as const) {
      if (await keep(`${files}/csv/${name}-${c}-${now}.zip`, `${name}-${c}.zip`)) list.push(`${now}|${await look(`${name}-${c}.zip`)}|lake/${name === "despesas" ? "sp_city_spending" : "sp_city_income"}/${now}/${c}`);
      else console.error(`no ${name} of ${c} in ${now}`);
    }
    if (spending.length) current = String(now);
    if (!process.env.TCE_CITIES && spending.length < 0.9 * all.length && new Date().getUTCMonth() > 3) throw new Error(`${spending.length} of ${all.length} cities have spending in ${now}`);
  }
  await Bun.write(`${dir}/parts.csv`, ["what|year|file|layout|target", ...spending.map((x) => `spending|${x}`), ...income.map((x) => `income|${x}`)].join("\n") + "\n");
  return { params: { dir, years: [...years, current].filter(Boolean).join(","), current: current || "none" }, clean: [dir] };
}

const SQL = "-- What the cities of São Paulo state spend and take in, line by line since 2008, as\n-- each reports it to the state audit court (TCE-SP); the capital reports to its own\n-- court and is not here:\n--   sp_city_spending   every line of spending: who got it, what for, how it was\n--                      bought; one serving file a year\n--   sp_city_suppliers  the same by year, city body and supplier: what the bodies\n--                      committed to each and paid, payroll and moves between two\n--                      bodies of a city left out\n--   sp_city_income     what comes in, by month, body, fund and source; one file a year\n-- One purchase has a line at each `stage`: `committed` (empenhado), `increased` and\n-- `cancelled` (added to and taken back from what was committed), `settled`\n-- (liquidado, the goods or work received) and `paid`. What was committed in the end\n-- is committed + increased - cancelled; never add up the other stages. `prior_year` marks what is settled or paid\n-- of an earlier year's commitment. `between_bodies` marks what one body of the city\n-- pays another, which counts twice in the city's total. `description` is kept on the\n-- `committed` and `increased` lines alone; join on city, body and `commitment` for the rest.\n-- `supplier_id` is a company's CNPJ; a person's is masked by the court to six digits,\n-- so two people may share one. Payroll often bears the body's own CNPJ. Against the Treasury's yearly accounts\n-- (Siconfi), committed and paid are the same in 12 of 12 cities in 2022 and 2025; in\n-- older years a few sent the court less (Santos is 11% short in 2016 and 2019).\n-- The court publishes what each city sent, before auditing it. Reais of the day. The\n-- files are downloaded first (windmill/fetch/sp_city_spending.ts). Data: TCE-SP.\n\n-- The folder of the downloaded files, listed in its parts.csv; the years they hold,\n-- comma-separated; and the year that comes city by city, or `none`.\nPARAM dir STRING;\nPARAM years STRING;\nPARAM current STRING;\n\n-- Three cities bear an older spelling in the files up to 2019.\nCREATE VIEW places AS\nWITH m AS (SELECT municipality_id, municipality, lower(strip_accents(replace(municipality, '''', ' '))) AS name FROM 's3://vent-data/serve/municipalities.parquet' WHERE uf = 'SP')\nSELECT municipality_id, municipality, name FROM m\nUNION ALL SELECT municipality_id, municipality, CASE municipality_id WHEN 3506607 THEN 'biritiba-mirim' WHEN 3516101 THEN 'florinia' ELSE 'sao luis do paraitinga' END FROM m WHERE municipality_id IN (3506607, 3516101, 3550001);\n\n-- The supplier's kind and number come in one column or, in the yearly files since\n-- 2018, in two: one loop reads each layout.\nFOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'spending' AND layout = 'one') AS (file, target)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS\n  SELECT CAST(d.id_despesa_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,\n         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body,\n         CASE d.tp_despesa WHEN 'Empenhado' THEN 'committed' WHEN 'Valor Liquidado' THEN 'settled' WHEN 'Valor Pago' THEN 'paid' WHEN 'Anulação' THEN 'cancelled' WHEN 'Reforço' THEN 'increased' ELSE lower(d.tp_despesa) END AS stage,\n         trim(d.nr_empenho) AS commitment, NOT trim(d.nr_empenho) LIKE '%-' || d.ano_exercicio AS prior_year,\n         CASE WHEN d.identificador_despesa LIKE 'CNPJ%' THEN 'company' WHEN d.identificador_despesa LIKE 'PESSOA F%' THEN 'person' WHEN d.identificador_despesa LIKE 'INTERNACIONAL%' THEN 'foreign' ELSE 'other' END AS supplier_kind,\n         regexp_extract(d.identificador_despesa, '([0-9]+)$', 1) AS supplier_id, trim(d.ds_despesa) AS supplier,\n         CAST(try_strptime(d.dt_emissao_despesa, '%d/%m/%Y') AS DATE) AS spent_on,\n         CAST(replace(d.vl_despesa, ',', '.') AS DOUBLE) AS brl,\n         d.ds_funcao_governo AS purpose, d.ds_subfuncao_governo AS subpurpose, d.ds_programa AS program, d.ds_acao AS action, d.ds_fonte_recurso AS fund, d.ds_modalidade_lic AS method,\n         d.ds_elemento AS item, substr(d.ds_elemento, 1, 2) = '31' AS payroll, substr(d.ds_elemento, 3, 2) = '91' AS between_bodies,\n         CASE WHEN d.tp_despesa IN ('Empenhado', 'Reforço') THEN nullif(trim(d.historico_despesa), '') END AS description,\n         now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d\n  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))\n  ORDER BY municipality_id, supplier_id, spent_on, line_id;\nEND FOR;\n\nFOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'spending' AND layout = 'two') AS (file, target)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS\n  SELECT CAST(d.id_despesa_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,\n         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body,\n         CASE d.tp_despesa WHEN 'Empenhado' THEN 'committed' WHEN 'Valor Liquidado' THEN 'settled' WHEN 'Valor Pago' THEN 'paid' WHEN 'Anulação' THEN 'cancelled' WHEN 'Reforço' THEN 'increased' ELSE lower(d.tp_despesa) END AS stage,\n         trim(d.nr_empenho) AS commitment, NOT trim(d.nr_empenho) LIKE '%-' || d.ano_exercicio AS prior_year,\n         CASE WHEN d.tp_identificador_despesa LIKE 'CNPJ%' THEN 'company' WHEN d.tp_identificador_despesa LIKE 'PESSOA F%' THEN 'person' WHEN d.tp_identificador_despesa LIKE 'INTERNACIONAL%' THEN 'foreign' ELSE 'other' END AS supplier_kind,\n         nullif(trim(d.nr_identificador_despesa), '') AS supplier_id, trim(d.ds_despesa) AS supplier,\n         CAST(try_strptime(d.dt_emissao_despesa, '%d/%m/%Y') AS DATE) AS spent_on,\n         CAST(replace(d.vl_despesa, ',', '.') AS DOUBLE) AS brl,\n         d.ds_funcao_governo AS purpose, d.ds_subfuncao_governo AS subpurpose, d.ds_programa AS program, d.ds_acao AS action, d.ds_fonte_recurso AS fund, d.ds_modalidade_lic AS method,\n         d.ds_elemento AS item, substr(d.ds_elemento, 1, 2) = '31' AS payroll, substr(d.ds_elemento, 3, 2) = '91' AS between_bodies,\n         CASE WHEN d.tp_despesa IN ('Empenhado', 'Reforço') THEN nullif(trim(d.historico_despesa), '') END AS description,\n         now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d\n  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))\n  ORDER BY municipality_id, supplier_id, spent_on, line_id;\nEND FOR;\n\n-- The court renamed the income's columns in 2022: one loop reads each layout.\nFOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'income' AND layout = 'one') AS (file, target)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS\n  SELECT CAST(d.id_rec_arrec_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,\n         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body, d.ds_fonte_recurso AS fund, d.ds_categoria AS category, d.ds_subcategoria AS subcategory, d.ds_fonte AS source,\n         coalesce(nullif(d.ds_subalinea, ''), nullif(d.ds_alinea, ''), nullif(d.ds_rubrica, ''), d.ds_fonte) AS item,\n         substr(d.ds_categoria, 1, 1) IN ('7', '8') AS between_bodies, CAST(replace(d.vl_arrecadacao, ',', '.') AS DOUBLE) AS brl, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d\n  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))\n  ORDER BY municipality_id, item, month, line_id;\nEND FOR;\nFOR EACH ROW OF (SELECT file, target FROM '${dir}/parts.csv' WITH (delimiter = '|', all_varchar = true) WHERE what = 'income' AND layout = 'two') AS (file, target)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/${target}.parquet' REPLACE AS\n  SELECT CAST(d.id_rec_arrec_detalhe AS BIGINT) AS line_id, CAST(d.ano_exercicio AS INT) AS year, CAST(d.ano_exercicio || '-' || lpad(d.mes_referencia, 2, '0') || '-01' AS DATE) AS month,\n         p.municipality_id, coalesce(p.municipality, d.ds_municipio) AS municipality, d.ds_orgao AS body, d.ds_fonte_recurso AS fund, d.ds_categoria AS category, d.ds_subcategoria AS subcategory, d.ds_fonte AS source,\n         coalesce(nullif(d.ds_tipo, ''), nullif(d.ds_d3, ''), nullif(d.ds_dd2, ''), nullif(d.ds_d1, ''), d.ds_fonte) AS item,\n         substr(d.ds_categoria, 1, 1) IN ('7', '8') AS between_bodies, CAST(replace(d.vl_arrecadacao, ',', '.') AS DOUBLE) AS brl, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${file}' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) d\n  LEFT JOIN places p ON p.name = lower(strip_accents(replace(d.ds_municipio, '''', ' ')))\n  ORDER BY municipality_id, item, month, line_id;\nEND FOR;\n\n-- The current year's cities, put together in one file.\nFOR EACH ROW OF (SELECT y FROM (SELECT $current AS y FROM RANGE(1)) x WHERE y <> 'none') AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/sp_city_spending/${y}.parquet' REPLACE AS\n  SELECT * FROM 's3://vent-data/lake/sp_city_spending/${y}/' ORDER BY municipality_id, supplier_id, spent_on, line_id;\n  LOAD INTO 's3://vent-data/serve/sp_city_income/${y}.parquet' REPLACE AS\n  SELECT * FROM 's3://vent-data/lake/sp_city_income/${y}/' ORDER BY municipality_id, item, month, line_id;\nEND FOR;\n\n-- One file a year sorted by city, which cities/[municipality_id]/suppliers reads.\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y WHERE y <> '') AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/sp_city_suppliers/${y}.parquet' REPLACE AS\n  SELECT year, municipality_id, municipality, body, supplier_kind, supplier_id, max(supplier) AS supplier,\n         sum(CASE stage WHEN 'committed' THEN brl WHEN 'increased' THEN brl WHEN 'cancelled' THEN -abs(brl) ELSE 0 END) AS committed_brl,\n         sum(CASE WHEN stage = 'paid' THEN brl ELSE 0 END) AS paid_brl,\n         sum(CASE WHEN stage = 'paid' THEN 1 ELSE 0 END) AS payments, max(CASE WHEN stage = 'paid' THEN spent_on END) AS last_paid_on, now() AS fetched_at\n  FROM 's3://vent-data/serve/sp_city_spending/${y}.parquet'\n  WHERE NOT payroll AND NOT between_bodies\n  GROUP BY year, municipality_id, municipality, body, supplier_kind, supplier_id, CASE WHEN supplier_kind = 'company' THEN '' ELSE supplier END\n  ORDER BY municipality_id, supplier_id, body;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/sp_city_suppliers.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/sp_city_suppliers/' ORDER BY supplier_id, municipality_id, year, body;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("sp_city_spending", SQL, got.params, ["--op-memory", "6GiB", "--spill-cap", "40GiB"]);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
