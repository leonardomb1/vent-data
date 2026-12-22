// f/data/load_anp_royalties: ANP: oil royalties due to each city (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/anp_royalties.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** ANP's oil royalties paid to each city, one file a year under changing names, as
 * one CSV of their first six columns. Those files come a year late: the years after
 * the last one are read from the workbooks ANP updates each month (a zip of them
 * once the year is over), whose months are the payment's, two after the accrual. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/participacoes-governamentais";
  const news = "https://www.gov.br/anp/pt-br/assuntos/royalties-e-outras-participacoes/royalties";
  const bytes = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return Buffer.from(await r.arrayBuffer());
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const get = async (url: string) => new TextDecoder("windows-1252").decode(await bytes(url));
  const { inflateRawSync } = await import("node:zlib");
  const unzip = (z: Buffer) => {
    const files = new Map<string, Buffer>();
    const end = z.lastIndexOf(Buffer.from([0x50, 0x4b, 5, 6]));
    if (end < 0) throw new Error("ANP answered something other than a workbook or a zip");
    for (let i = 0, at = z.readUInt32LE(end + 16); i < z.readUInt16LE(end + 10); i++) {
      const [name, extra, comment] = [28, 30, 32].map((o) => z.readUInt16LE(at + o));
      const local = z.readUInt32LE(at + 42);
      const from = local + 30 + z.readUInt16LE(local + 26) + z.readUInt16LE(local + 28);
      const data = z.subarray(from, from + z.readUInt32LE(at + 20));
      files.set(z.toString("utf8", at + 46, at + 46 + name), z.readUInt16LE(at + 10) === 0 ? data : inflateRawSync(data));
      at += 46 + name + extra + comment;
    }
    return files;
  };
  const text = (x: string) => x.replace(/<[^>]+>/g, "").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&amp;/g, "&");
  /** The sheet TOTAL (concession and sharing together), a map of column to value a row. */
  const total = (book: Map<string, Buffer>) => {
    const part = (n: string) => book.get(n)?.toString("utf8") ?? "";
    const id = part("xl/workbook.xml").match(/<sheet [^>]*?name="TOTAL"[^>]*?r:id="([^"]+)"/)?.[1];
    const rel = [...part("xl/_rels/workbook.xml.rels").matchAll(/<Relationship [^>]+>/g)].map((m) => m[0]).find((r) => r.includes(`Id="${id}"`));
    const sheet = part("xl/" + rel?.match(/Target="(?:\/?xl\/)?([^"]+)"/)?.[1]);
    const shared = [...part("xl/sharedStrings.xml").matchAll(/<si>(.*?)<\/si>/gs)].map((m) => text(m[1]));
    return [...sheet.matchAll(/<row [^>]*?>(.*?)<\/row>/gs)].map((r) => new Map(
      [...r[1].matchAll(/<c r="([A-Z]+)\d+"([^>]*)>(?:<f[^>]*?\/>|<f.*?<\/f>)?<v>(.*?)<\/v>/gs)].map((c) => [c[1], c[2].includes('t="s"') ? shared[+c[3]] : text(c[3])] as [string, string]),
    ));
  };
  const column = (n: number): string => (n > 26 ? String.fromCharCode(64 + Math.floor((n - 1) / 26)) : "") + String.fromCharCode(65 + ((n - 1) % 26));
  const serial = (year: number, month: number) => Math.round((Date.UTC(year, month - 1, 1) - Date.UTC(1899, 11, 30)) / 86400e3);
  const links = [...new Set([...(await get(page)).matchAll(/href="([^"]+\/royalties-municipios\/[^"]+\.csv)/g)].map((m) => m[1]))];
  if (links.length < 17) throw new Error(`${links.length} files of royalties by city on ${page}, 17 or more expected: the page changed`);
  const out = ["accrued;paid;city;uf;minimum;excess"];
  for (const text of await Promise.all(links.map(get)))
    for (const line of text.split(/\r?\n/)) {
      const c = line.split(";").slice(0, 6).map((x) => x.trim());
      if (/^\d{5}$/.test(c[0])) out.push(c.join(";"));
    }
  const last = Math.max(...out.slice(1).map((l) => new Date(Date.UTC(1899, 11, 30) + +l.split(";")[1] * 86400e3).getUTCFullYear()));
  const books = [...(await get(news)).matchAll(/href="([^"]+\/(?:royalties-tabelas-jan-dez-|beneficiarios_)(\d{4})[^"\/]*\.(?:xlsx|zip))"/g)];
  const now = new Date().getUTCFullYear();
  for (let year = last + 1; year <= now; year++) {
    const url = books.findLast((b) => +b[2] === year)?.[1];
    if (!url) {
      if (year === now) break;
      throw new Error(`no royalties of ${year} on ${page} nor ${news}: a page changed`);
    }
    let book = unzip(await bytes(url));
    const inner = [...book.keys()].find((n) => /royalties-tabelas[^/]*\.xlsx$/.test(n));
    if (inner) book = unzip(book.get(inner)!);
    const rows = total(book);
    const heads = rows.find((r) => r.get("B")?.trim() === "BENEFICIÁRIOS");
    const cities = rows.filter((r) => /^[A-Z]{2}$/.test(r.get("A")?.trim() ?? "") && r.get("B")?.trim().endsWith("-" + r.get("A")!.trim()));
    if (cities.length < 5500) throw new Error(`${cities.length} cities in ${url}, some 5571 expected: the workbook changed`);
    for (let month = 1; month <= 12; month++) {
      const [low, high] = [column(month * 3), column(month * 3 + 1)];
      if (!heads?.get(low)?.includes("até 5%") || !heads.get(high)?.includes("excedentes")) throw new Error(`the columns of month ${month} moved in ${url}`);
      for (const r of cities) {
        const [a, b] = [low, high].map((c) => Number(r.get(c) ?? 0) || 0);
        if (a || b) out.push([serial(year, month - 2), serial(year, month), r.get("B")!.trim().toLowerCase(), r.get("A")!.trim().toLowerCase(), a.toFixed(2), b.toFixed(2)].join(";"));
      }
    }
  }
  const dir = `/tmp/vent_data_anp_royalties_${process.pid}`;
  await Bun.write(`${dir}/royalties.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- ANP: oil and gas royalties due to each city, month by month since November\n-- 2008, in reais: the part due at the minimum 5% rate and the part above it. One\n-- file a year, without accents and with some old spellings, matched here to\n-- IBGE's cities; they are joined first by windmill/fetch/anp_royalties.ts, which\n-- takes the months these files don't have yet from ANP's monthly workbook. The\n-- files count days from 1899-12-30, as Excel does. In 2018 Embu-Guaçu is also\n-- written Embu: it is the smaller of the two, as in every other year. Brazilian\n-- federal open data.\n\n-- The folder of the prepared file.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/anp_royalties/' WITH (format = 'delta') REPLACE AS\nWITH old_names (uf, old, now_named) AS (\n  VALUES ('SP', 'embu', 'embudasartes'), ('RJ', 'parati', 'paraty'), ('RJ', 'trajanodemorais', 'trajanodemoraes'),\n         ('RN', 'acu', 'assu'), ('RN', 'augustosevero', 'campogrande'), ('SE', 'amparodesaofrancisco', 'amparodosaofrancisco'),\n         ('SE', 'grachocardoso', 'gracchocardoso'), ('SP', 'mojidascruzes', 'mogidascruzes'), ('BA', 'santateresinha', 'santaterezinha'),\n         ('SP', 'saoluisdoparaitinga', 'saoluizdoparaitinga'), ('CE', 'itapage', 'itapaje'), ('MG', 'queluzita', 'queluzito'),\n         ('RN', 'ares', 'arez'), ('RN', 'presidentejuscelino', 'serracaiada')\n),\ncities AS (\n  SELECT municipality_id, uf, regexp_replace(lower(strip_accents(municipality)), '[^a-z]', '', 'g') AS name\n  FROM 's3://vent-data/lake/municipalities/'\n),\nr AS (\n  SELECT CAST(DATE '1899-12-30' + INTERVAL (CAST(accrued AS INT)) DAY AS DATE) AS accrued_month,\n         CAST(DATE '1899-12-30' + INTERVAL (CAST(paid AS INT)) DAY AS DATE) AS paid_month,\n         upper(uf) AS uf,\n         regexp_replace(CASE WHEN city LIKE '%-' || uf THEN substr(city, 1, length(city) - 3) ELSE city END, '[^a-z]', '', 'g') AS name,\n         CAST(replace(COALESCE(NULLIF(NULLIF(minimum, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS minimum_brl,\n         CAST(replace(COALESCE(NULLIF(NULLIF(excess, ''), '-'), '0'), ',', '.') AS DECIMAL(18, 2)) AS excess_brl\n  FROM (SELECT * FROM '${dir}/royalties.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n),\nnamed AS (\n  SELECT r.accrued_month, r.paid_month, r.uf, r.minimum_brl, r.excess_brl,\n         CASE WHEN r.name = 'embu' AND row_number() OVER (PARTITION BY r.accrued_month, r.uf, r.name ORDER BY r.minimum_brl DESC) = 2 THEN 'embuguacu'\n              ELSE COALESCE(o.now_named, r.name) END AS name\n  FROM r LEFT JOIN old_names o ON o.uf = r.uf AND o.old = r.name\n)\nSELECT c.municipality_id, n.uf, n.accrued_month, n.paid_month, n.minimum_brl, n.excess_brl,\n       n.minimum_brl + n.excess_brl AS royalties_brl, now() AS fetched_at\nFROM named n LEFT JOIN cities c ON c.uf = n.uf AND c.name = n.name;\nLOAD INTO 's3://vent-data/serve/anp_royalties.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/anp_royalties/' ORDER BY municipality_id, accrued_month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("anp_royalties", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
