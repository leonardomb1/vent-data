// f/data/load_anp_royalties: ANP: oil royalties due to each city (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/anp_royalties.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** ANP's oil royalties paid to each city, one file a year under changing names, as
 * one CSV of their first six columns. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/participacoes-governamentais";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return new TextDecoder("windows-1252").decode(await r.arrayBuffer());
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const links = [...new Set([...(await get(page)).matchAll(/href="([^"]+\/royalties-municipios\/[^"]+\.csv)/g)].map((m) => m[1]))];
  if (links.length < 17) throw new Error(`${links.length} files of royalties by city on ${page}, 17 or more expected: the page changed`);
  const out = ["accrued;paid;city;uf;minimum;excess"];
  for (const text of await Promise.all(links.map(get)))
    for (const line of text.split(/\r?\n/)) {
      const c = line.split(";").slice(0, 6).map((x) => x.trim());
      if (/^\d{5}$/.test(c[0])) out.push(c.join(";"));
    }
  const dir = `/tmp/vent_data_anp_royalties_${process.pid}`;
  await Bun.write(`${dir}/royalties.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- ANP: oil and gas royalties due to each city, month by month since November\n-- 2008, in reais: the part due at the minimum 5% rate and the part above it. One\n-- file a year, without accents and with some old spellings, matched here to\n-- IBGE's cities; they are joined first by windmill/fetch/anp_royalties.ts. The\n-- files count days from 1899-12-30, as Excel does. In 2018 Embu-Guaçu is also\n-- written Embu: it is the smaller of the two, as in every other year. Brazilian\n-- federal open data.\n\n-- The folder of the prepared file.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/anp_royalties/' WITH (format = 'delta') REPLACE AS\nWITH old_names (uf, old, now_named) AS (\n  VALUES ('SP', 'embu', 'embudasartes'), ('RJ', 'parati', 'paraty'), ('RJ', 'trajanodemorais', 'trajanodemoraes'),\n         ('RN', 'acu', 'assu'), ('RN', 'augustosevero', 'campogrande'), ('SE', 'amparodesaofrancisco', 'amparodosaofrancisco'),\n         ('SE', 'grachocardoso', 'gracchocardoso'), ('SP', 'mojidascruzes', 'mogidascruzes'), ('BA', 'santateresinha', 'santaterezinha'),\n         ('SP', 'saoluisdoparaitinga', 'saoluizdoparaitinga'), ('CE', 'itapage', 'itapaje'), ('MG', 'queluzita', 'queluzito'),\n         ('RN', 'ares', 'arez'), ('RN', 'presidentejuscelino', 'serracaiada')\n),\ncities AS (\n  SELECT municipality_id, uf, regexp_replace(lower(strip_accents(municipality)), '[^a-z]', '', 'g') AS name\n  FROM 's3://vent-data/lake/municipalities/'\n),\nr AS (\n  SELECT CAST(DATE '1899-12-30' + INTERVAL (CAST(accrued AS INT)) DAY AS DATE) AS accrued_month,\n         CAST(DATE '1899-12-30' + INTERVAL (CAST(paid AS INT)) DAY AS DATE) AS paid_month,\n         upper(uf) AS uf,\n         regexp_replace(CASE WHEN city LIKE '%-' || uf THEN substr(city, 1, length(city) - 3) ELSE city END, '[^a-z]', '', 'g') AS name,\n         CAST(replace(COALESCE(NULLIF(NULLIF(minimum, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS minimum_brl,\n         CAST(replace(COALESCE(NULLIF(NULLIF(excess, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS excess_brl\n  FROM (SELECT * FROM '${dir}/royalties.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n),\nnamed AS (\n  SELECT r.accrued_month, r.paid_month, r.uf, r.minimum_brl, r.excess_brl,\n         CASE WHEN r.name = 'embu' AND row_number() OVER (PARTITION BY r.accrued_month, r.uf, r.name ORDER BY r.minimum_brl DESC) = 2 THEN 'embuguacu'\n              ELSE COALESCE(o.now_named, r.name) END AS name\n  FROM r LEFT JOIN old_names o ON o.uf = r.uf AND o.old = r.name\n)\nSELECT c.municipality_id, n.uf, n.accrued_month, n.paid_month, n.minimum_brl, n.excess_brl,\n       n.minimum_brl + n.excess_brl AS royalties_brl, now() AS fetched_at\nFROM named n LEFT JOIN cities c ON c.uf = n.uf AND c.name = n.name;\nLOAD INTO 's3://vent-data/serve/anp_royalties.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/anp_royalties/' ORDER BY municipality_id, accrued_month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("anp_royalties", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
