// f/data/load_federal_debts: PGFN: what companies owe the federal government and the FGTS, the newest quarter.
// The SQL is a copy of ~/remote/vent-data/pipelines/federal_debts.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The federal debt office's (PGFN) files of everyone it collects from: the newest
 * quarter's three zips, 1.5 GB, from a server slow on each connection, so in parts of
 * 16 MB, eight at a time, each tried again. The zips are read as they are. PGFN_DIR
 * names a folder that has them already. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { mkdir, open, readdir } = await import("node:fs/promises");
  const site = "https://dadosabertos.pgfn.gov.br/", PART = 16 << 20;
  const ask = async (url: string, init: RequestInit = {}) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { ...init, signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return { headers: r.headers, body: Buffer.from(await r.arrayBuffer()) };
      } catch (e) {
        if (tries === 8) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const quarter = [...(await ask(site)).body.toString().matchAll(/href="(\d{4}_trimestre_\d\d)\/"/g)].map((m) => m[1]).sort().at(-1);
  if (!quarter) throw new Error("no quarter in PGFN's list: it moved its files");
  const names = [...new Set([...(await ask(`${site}${quarter}/`)).body.toString().matchAll(/href="(Dados_abertos_[^"]+\.zip)"/g)].map((m) => m[1]))];
  const kinds: [string, RegExp][] = [["fgts", /_FGTS/i], ["social security", /_Previdenciario/i], ["tax", /_(Sistema_SIDA|Nao_Previdenciario)/i]];
  const dir = process.env.PGFN_DIR ?? `/tmp/vent_data_federal_debts_${process.pid}`;
  await mkdir(dir, { recursive: true });
  const files: string[] = [];
  for (const [kind, which] of kinds) {
    const name = names.find((n) => which.test(n));
    if (!name) throw new Error(`no file of ${kind} debts in ${quarter}`);
    const path = `${dir}/${name}`;
    if (!(await readdir(dir)).includes(name)) {
      const size = Number((await ask(`${site}${quarter}/${name}`, { method: "HEAD" })).headers.get("content-length"));
      if (!size) throw new Error(`${name}: no size given`);
      const file = await open(path, "w");
      const parts = Array.from({ length: Math.ceil(size / PART) }, (_, i) => i * PART);
      await Promise.all(Array.from({ length: 8 }, async () => {
        for (let from = parts.shift(); from !== undefined; from = parts.shift()) {
          const to = Math.min(size, from + PART), { body } = await ask(`${site}${quarter}/${name}`, { headers: { Range: `bytes=${from}-${to - 1}` } });
          if (body.length !== to - from) throw new Error(`${name}: ${body.length} bytes of ${to - from}`);
          await file.write(body, 0, body.length, from);
        }
      }));
      await file.close();
    }
    const p = Bun.spawn(["python3", "-I", "-c", "import sys, zipfile\nprint('\\n'.join(zipfile.ZipFile(sys.argv[1]).namelist()))", path], { stdout: "pipe" });
    const members = (await new Response(p.stdout).text()).split("\n").filter((m) => /\.csv$/i.test(m));
    if ((await p.exited) !== 0 || !members.length) throw new Error(`${name}: a damaged zip`);
    files.push(...members.map((m) => `${kind}|${name}|${m}`));
  }
  return { params: { dir, files: files.join(","), quarter: quarter.replace("_trimestre_0", "-Q") }, clean: process.env.PGFN_DIR ? [] : [dir] };
}

const SQL = "-- What companies in Brazil owe the federal government and the workers' severance fund\n-- (FGTS), as the federal debt office (PGFN) publishes each quarter:\n--   federal_debts     one row a debt and company that answers for it\n--   federal_debtors   one row a company (all its branches), with its totals\n-- Only debts sent to PGFN for collection are in: not recent ones still with the\n-- Receita Federal, nor states', cities' or labour courts'. So a company that is not\n-- here may still have debts, and one that is may hold a valid certificate, when its\n-- debts are negotiated, guaranteed or suspended. `role` tells the main debtor from\n-- those who answer with it (co-responsible, joint): the same debt is then in several\n-- rows, so sums over many companies take the main debtor's only. People are left out,\n-- and a CPF inside a sole trader's name is cut out. Values are as of the\n-- quarter's end, with interest and fees. The files are downloaded first\n-- (windmill/fetch/federal_debts.ts). Brazilian federal open data.\n\n-- The folder of the zips, their members as kind|zip|member, comma-separated, and the\n-- quarter, as 2026-Q3.\nPARAM dir STRING;\nPARAM files STRING;\nPARAM quarter STRING;\n\nFOR EACH ROW OF (\n  SELECT split_part(f, '|', 1) AS kind, split_part(f, '|', 2) AS zip, split_part(f, '|', 3) AS member,\n         CASE WHEN f LIKE 'social%' THEN 'TIPO_CREDITO' ELSE 'RECEITA_PRINCIPAL' END AS owed\n  FROM (SELECT $files AS all_files FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_files, ',')) AS f\n) AS (kind, zip, member, owed)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/federal_debts/${quarter}/${member}.parquet' REPLACE AS\n  SELECT translate(\"CPF_CNPJ\", './-', '') AS cnpj, NULLIF(trim(regexp_replace(\"NOME_DEVEDOR\", ' *[0-9]{3}[. ]?[0-9]{3}[. ]?[0-9]{3}[-. ]?[0-9]{2}', '')), '') AS name, NULLIF(\"UF_DEVEDOR\", '') AS uf, $kind AS kind,\n         CASE upper(strip_accents(\"TIPO_DEVEDOR\")) WHEN 'PRINCIPAL' THEN 'main' WHEN 'CORRESPONSAVEL' THEN 'co-responsible' WHEN 'SOLIDARIO' THEN 'joint' ELSE lower(\"TIPO_DEVEDOR\") END AS role,\n         \"NUMERO_INSCRICAO\" AS debt_id,\n         CASE \"TIPO_SITUACAO_INSCRICAO\" WHEN 'Em cobrança' THEN 'in collection' WHEN 'Benefício Fiscal' THEN 'negotiated' WHEN 'Em negociação' THEN 'negotiating' WHEN 'Garantia' THEN 'guaranteed'\n              WHEN 'Suspenso por decisão judicial' THEN 'suspended by a court' ELSE \"TIPO_SITUACAO_INSCRICAO\" END AS status,\n         \"SITUACAO_INSCRICAO\" AS status_detail, \"${owed}\" AS owed_for,\n         CASE WHEN \"DATA_INSCRICAO\" NOT LIKE '%/1000' THEN CAST(try_strptime(\"DATA_INSCRICAO\", '%d/%m/%Y') AS DATE) END AS registered_on,\n         \"INDICADOR_AJUIZADO\" = 'SIM' AS in_court, CAST(\"VALOR_CONSOLIDADO\" AS DOUBLE) AS brl\n  FROM '${dir}/${zip} :: ${member}' WITH (format = 'csv', encoding = 'latin1', delimiter = ';', all_varchar = true)\n  WHERE \"TIPO_PESSOA\" = 'Pessoa jurídica' AND length(\"CPF_CNPJ\") = 18;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/federal_debts.parquet' REPLACE AS\nSELECT substr(cnpj, 1, 8) AS cnpj_root, cnpj, name, uf, kind, role, debt_id, status, status_detail, owed_for, registered_on, in_court, brl, $quarter AS quarter, now() AS fetched_at\nFROM 's3://vent-data/lake/federal_debts/${quarter}/'\nORDER BY cnpj_root, cnpj, brl DESC;\n\nLOAD INTO 's3://vent-data/serve/federal_debtors.parquet' REPLACE AS\nSELECT cnpj_root, arg_max(name, brl) AS name, arg_max(uf, brl) AS uf, sum(CASE WHEN role = 'main' THEN 1 ELSE 0 END) AS debts,\n       round(sum(CASE WHEN role = 'main' THEN brl ELSE 0 END), 2) AS brl,\n       round(sum(CASE WHEN role = 'main' AND kind = 'tax' THEN brl ELSE 0 END), 2) AS tax_brl,\n       round(sum(CASE WHEN role = 'main' AND kind = 'social security' THEN brl ELSE 0 END), 2) AS social_security_brl,\n       round(sum(CASE WHEN role = 'main' AND kind = 'fgts' THEN brl ELSE 0 END), 2) AS fgts_brl,\n       round(sum(CASE WHEN role = 'main' AND status = 'in collection' THEN brl ELSE 0 END), 2) AS in_collection_brl,\n       round(sum(CASE WHEN role = 'main' AND status IN ('negotiated', 'negotiating') THEN brl ELSE 0 END), 2) AS negotiated_brl,\n       round(sum(CASE WHEN role = 'main' AND status IN ('guaranteed', 'suspended by a court') THEN brl ELSE 0 END), 2) AS guaranteed_or_suspended_brl,\n       round(sum(CASE WHEN role = 'main' AND in_court THEN brl ELSE 0 END), 2) AS in_court_brl,\n       sum(CASE WHEN role <> 'main' THEN 1 ELSE 0 END) AS others_debts, round(sum(CASE WHEN role <> 'main' THEN brl ELSE 0 END), 2) AS others_debts_brl,\n       min(registered_on) AS oldest_on, max(registered_on) AS newest_on, max(quarter) AS quarter, now() AS fetched_at\nFROM 's3://vent-data/serve/federal_debts.parquet'\nGROUP BY cnpj_root\nORDER BY cnpj_root;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("federal_debts", SQL, got.params, ["--op-memory", "4GiB", "--spill-cap", "20GiB"]);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
