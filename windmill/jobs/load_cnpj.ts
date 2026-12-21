// f/data/load_cnpj: Receita Federal's company registry (CNPJ): companies, establishments, activity by city (monthly, 7 GB; replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/cnpj.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The newest month of the Receita Federal's CNPJ files (CNPJ_MONTH, YYYY-MM,
 * takes another), all but the partners' (Socios): the site's public share,
 * listed and read over WebDAV, 32 MiB pieces and twelve at a time, as each
 * connection gets half a megabyte a second. Some 7 GB. */
async function prepare(): Promise<{ params: Record<string, string | number>; clean: string[] }> {
  const { mkdir, open } = await import("node:fs/promises");
  const base = "https://arquivos.receitafederal.gov.br/public.php/webdav/";
  const auth = { Authorization: "Basic " + btoa("YggdBLfdninEJX9:") };
  const list = async (path: string) => {
    const r = await fetch(base + path, { method: "PROPFIND", headers: { ...auth, Depth: "1" } });
    if (r.status !== 207) throw new Error(`Receita's file share: HTTP ${r.status}`);
    return [...(await r.text()).matchAll(/<d:response>([\s\S]*?)<\/d:response>/g)].map(([, x]) => ({
      name: decodeURIComponent(x.match(/<d:href>(.*?)<\/d:href>/)![1]).split("/").filter(Boolean).pop()!,
      size: Number(x.match(/getcontentlength>(\d+)/)?.[1] ?? 0),
      made: new Date(x.match(/getlastmodified>(.*?)</)?.[1] ?? 0),
    }));
  };
  const month = process.env.CNPJ_MONTH ?? (await list("")).map((e) => e.name).filter((n) => /^\d{4}-\d\d$/.test(n)).sort().pop();
  const files = (await list(`${month}/`)).filter((f) => f.name.endsWith(".zip") && !f.name.startsWith("Socios"));
  if (files.length !== 27) throw new Error(`CNPJ ${month} has ${files.length} files, not the 27 expected: not all there yet, or the layout changed`);
  const dir = `/tmp/vent_data_cnpj_${process.pid}`;
  await mkdir(`${dir}/stage`, { recursive: true });
  const piece = 32 << 20;
  const jobs: { name: string; from: number; to: number }[] = [];
  for (const f of files) {
    const h = await open(`${dir}/${f.name}`, "w");
    await h.truncate(f.size);
    await h.close();
    for (let a = 0; a < f.size; a += piece) jobs.push({ name: f.name, from: a, to: Math.min(a + piece, f.size) - 1 });
  }
  const one = async (j: { name: string; from: number; to: number }) => {
    let why = "";
    for (let t = 0; t < 12; t++) {
      try {
        const r = await fetch(`${base}${month}/${j.name}`, { headers: { ...auth, Range: `bytes=${j.from}-${j.to}` }, signal: AbortSignal.timeout(600e3) });
        if (r.status !== 206) throw new Error(`HTTP ${r.status}`);
        const body = Buffer.from(await r.arrayBuffer());
        if (body.length !== j.to - j.from + 1) throw new Error("cut short");
        const h = await open(`${dir}/${j.name}`, "r+");
        await h.write(body, 0, body.length, j.from);
        await h.close();
        return;
      } catch (e) {
        why = String(e);
        await Bun.sleep(3000 * (t + 1));
      }
    }
    throw new Error(`${j.name} from ${j.from}: ${why}`);
  };
  await Promise.all(Array.from({ length: 12 }, async () => {
    for (let j = jobs.shift(); j; j = jobs.shift()) await one(j);
  }));
  const made = files.map((f) => f.made.getTime()).sort().pop()!;
  return { params: { dir, as_of: new Date(made).toISOString().slice(0, 10) }, clean: [dir] };
}

const SQL = "-- Brazil's company registry (CNPJ) as the Receita Federal publishes it whole\n-- each month, in three tables:\n--   cnpj_companies       one row a company (`cnpj_root`, the first 8 characters\n--                        of its CNPJs): name, legal nature, capital, size, and\n--                        whether it is in the Simples or MEI tax regime\n--   cnpj_establishments  one row a place of business (`cnpj`, 14 characters),\n--                        the head office and each branch: status, opening day,\n--                        activity (CNAE), city and address\n--   cnpj_activity        how many are active, opened and closed over the last 12\n--                        months, by city, activity and kind of company\n-- CNPJs are text, never a number: since July 2026 new ones may hold letters, and\n-- older ones start with zeros. A city is IBGE's `municipality_id`.\n--\n-- Personal data stays out. The partners' file is not read; no telephone or\n-- e-mail is kept. A sole trader (`is_person`: legal nature 213-5 and those that\n-- start with 4) is a person, whose company name is their own, often with their\n-- CPF, at their home: name, trade name and address are null, and the city,\n-- activity, status and dates stay. Any other name loses a CPF written in it.\n--\n-- The month's files replace the tables; the Receita keeps the months before.\n-- They are read from local copies (windmill/fetch/cnpj.ts), staged beside them,\n-- as each is read more than once and the site gives half a megabyte a second.\n-- The joins go tenth by tenth, by the last character of `cnpj_root`, as a join\n-- holds its whole right side in memory whatever --op-memory says.\n\n-- The folder with the month's zips, and the month they are of.\nPARAM dir STRING;\nPARAM as_of DATE;\n\nLET cities = TABLE (\n  SELECT lpad(column1, 4, '0') AS rfb_code, CAST(column2 AS INT) AS municipality_id, m.municipality, m.uf\n  FROM 'https://www.gov.br/receitafederal/dados/municipios.csv' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true)\n  JOIN 's3://vent-data/serve/municipalities.parquet' m ON m.municipality_id = try_cast(column2 AS INT)\n);\n\nFOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)\n  SEQUENTIAL\n  LOAD INTO '${dir}/stage/companies_${i}.parquet' REPLACE AS\n  SELECT column1 AS cnpj_root,\n         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,\n         column3 = '2135' OR starts_with(column3, '4') AS is_person,\n         CASE WHEN column3 = '2135' OR starts_with(column3, '4') THEN NULL\n              ELSE trim(regexp_replace(column2, '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\\.[0-9]{3}\\.[0-9]{3}-[0-9]{2})', '', 'g')) END AS company,\n         column3 AS nature_code,\n         try_cast(replace(column5, ',', '.') AS DECIMAL(20, 2)) AS capital_brl,\n         CASE column6 WHEN '01' THEN 'micro' WHEN '03' THEN 'small' WHEN '05' THEN 'other' END AS size\n  FROM '${dir}/Empresas${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);\nEND FOR;\n\nFOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS i FROM RANGE(10)) AS (i)\n  SEQUENTIAL\n  LOAD INTO '${dir}/stage/establishments_${i}.parquet' REPLACE AS\n  SELECT column1 || column2 || column3 AS cnpj,\n         column1 AS cnpj_root,\n         CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,\n         column4 = '1' AS head_office,\n         NULLIF(trim(regexp_replace(column5, '[ -]*(CPF)?[ :]*([0-9]{11,}|[0-9]{3}\\.[0-9]{3}\\.[0-9]{3}-[0-9]{2})', '', 'g')), '') AS trade_name,\n         CASE column6 WHEN '01' THEN 'void' WHEN '02' THEN 'active' WHEN '03' THEN 'suspended' WHEN '04' THEN 'unfit' WHEN '08' THEN 'closed' END AS status,\n         CAST(try_strptime(column7, '%Y%m%d') AS DATE) AS status_on,\n         column8 AS reason_code,\n         CASE WHEN column20 = 'EX' THEN NULLIF(column10, '') END AS country_code,\n         CAST(try_strptime(column11, '%Y%m%d') AS DATE) AS opened_on,\n         column12 AS activity_code,\n         NULLIF(column13, '') AS other_activity_codes,\n         NULLIF(trim(column14 || ' ' || column15), '') AS street,\n         NULLIF(trim(column16), '') AS number,\n         NULLIF(trim(regexp_replace(column17, ' +', ' ', 'g')), '') AS complement,\n         NULLIF(trim(column18), '') AS district,\n         NULLIF(column19, '') AS cep,\n         column20 AS rfb_uf,\n         lpad(column21, 4, '0') AS rfb_city\n  FROM '${dir}/Estabelecimentos${i}.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);\nEND FOR;\n\n-- The tax regimes, staged as the rest.\nLOAD INTO '${dir}/stage/simples.parquet' REPLACE AS\nSELECT column1 AS cnpj_root,\n       CASE WHEN regexp_matches(substr(column1, 8, 1), '[1-9]') THEN substr(column1, 8, 1) ELSE '0' END AS tenth,\n       column2 = 'S' AS simples,\n       CAST(try_strptime(column3, '%Y%m%d') AS DATE) AS simples_since,\n       CAST(try_strptime(column4, '%Y%m%d') AS DATE) AS simples_until,\n       column5 = 'S' AS mei,\n       CAST(try_strptime(column6, '%Y%m%d') AS DATE) AS mei_since,\n       CAST(try_strptime(column7, '%Y%m%d') AS DATE) AS mei_until\nFROM '${dir}/Simples.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true);\n\n-- A company or an establishment listed twice counts once.\nFOR EACH ROW OF (SELECT CAST(range AS VARCHAR) AS tenth FROM RANGE(10)) AS (tenth)\n  SEQUENTIAL\n  LOAD INTO '${dir}/stage/whole_companies_${tenth}.parquet' REPLACE AS\n  SELECT c.cnpj_root, c.company, c.is_person, c.nature_code, n.column2 AS nature, c.capital_brl, c.size,\n         COALESCE(s.simples, false) AS simples, s.simples_since, s.simples_until,\n         COALESCE(s.mei, false) AS mei, s.mei_since, s.mei_until,\n         $as_of AS as_of\n  FROM '${dir}/stage/companies_*.parquet' c\n  LEFT JOIN (SELECT * FROM '${dir}/stage/simples.parquet' WHERE tenth = $tenth) s ON s.cnpj_root = c.cnpj_root\n  LEFT JOIN '${dir}/Naturezas.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) n ON n.column1 = c.nature_code\n  WHERE c.tenth = $tenth\n  QUALIFY row_number() OVER (PARTITION BY c.cnpj_root ORDER BY c.nature_code = '0000', c.capital_brl DESC, s.simples_since DESC) = 1;\n\n  LOAD INTO '${dir}/stage/whole_establishments_${tenth}.parquet' REPLACE AS\n  SELECT e.cnpj, e.cnpj_root, e.head_office, c.company, c.is_person,\n         CASE WHEN NOT c.is_person THEN e.trade_name END AS trade_name,\n         e.status, e.status_on, r.column2 AS status_reason, e.opened_on,\n         e.activity_code, a.column2 AS activity, e.other_activity_codes,\n         t.municipality_id, t.municipality, COALESCE(t.uf, NULLIF(e.rfb_uf, 'EX')) AS uf,\n         CASE WHEN NOT c.is_person THEN e.cep END AS cep,\n         CASE WHEN NOT c.is_person THEN e.district END AS district,\n         CASE WHEN NOT c.is_person THEN e.street END AS street,\n         CASE WHEN NOT c.is_person THEN e.number END AS number,\n         CASE WHEN NOT c.is_person THEN e.complement END AS complement,\n         p.column2 AS country,\n         c.size, $as_of AS as_of\n  FROM '${dir}/stage/establishments_*.parquet' e\n  JOIN '${dir}/stage/whole_companies_${tenth}.parquet' c ON c.cnpj_root = e.cnpj_root\n  LEFT JOIN cities t ON t.rfb_code = e.rfb_city\n  LEFT JOIN '${dir}/Cnaes.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) a ON a.column1 = e.activity_code\n  LEFT JOIN '${dir}/Motivos.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) r ON r.column1 = e.reason_code\n  LEFT JOIN '${dir}/Paises.zip' WITH (format = 'csv', header = false, encoding = 'latin1', delimiter = ';', all_varchar = true) p ON p.column1 = e.country_code\n  WHERE e.tenth = $tenth\n  QUALIFY row_number() OVER (PARTITION BY e.cnpj ORDER BY e.status_on DESC) = 1;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/cnpj_companies.parquet' REPLACE AS\nSELECT * FROM '${dir}/stage/whole_companies_*.parquet' ORDER BY cnpj_root;\n\nLOAD INTO 's3://vent-data/serve/cnpj_establishments.parquet' REPLACE AS\nSELECT * FROM '${dir}/stage/whole_establishments_*.parquet' ORDER BY cnpj;\n\nLOAD INTO 's3://vent-data/serve/cnpj_activity.parquet' REPLACE AS\nSELECT municipality_id, municipality, uf, activity_code, activity,\n       CASE WHEN is_person THEN 'sole trader' ELSE 'company' END AS kind,\n       count(*) FILTER (WHERE status = 'active') AS active,\n       count(*) FILTER (WHERE opened_on > $as_of - INTERVAL 12 MONTH) AS opened_12m,\n       count(*) FILTER (WHERE status = 'closed' AND status_on > $as_of - INTERVAL 12 MONTH) AS closed_12m,\n       max(as_of) AS as_of\nFROM '${dir}/stage/whole_establishments_*.parquet'\nWHERE municipality_id IS NOT NULL\nGROUP BY ALL\nHAVING active > 0 OR opened_12m > 0 OR closed_12m > 0\nORDER BY municipality_id, activity_code, kind;\n\n-- How many rows the big tables hold, for the summary of sources (sources.sql),\n-- which would read gigabytes to count them.\nLOAD INTO 's3://vent-data/serve/cnpj_counts.parquet' REPLACE AS\nSELECT 'cnpj_companies' AS tbl, count(*) AS n, $as_of AS as_of FROM '${dir}/stage/whole_companies_*.parquet'\nUNION ALL\nSELECT 'cnpj_establishments', count(*), $as_of FROM '${dir}/stage/whole_establishments_*.parquet';\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("cnpj", SQL, got.params, ["--op-memory", "6GiB", "--spill-cap", "60GiB"]);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
