// f/data/load_foreign_trade: Brazil's exports and imports by product, country and state, this year and last (MDIC; replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/foreign_trade.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Brazil's foreign trade (Comex Stat's raw data): the exports and imports of this
 * year and the last, or of the years in TRADE_YEARS (`2003` or `1997-2003`), and
 * the names of products, countries, units, customs offices and ways of transport; and the same trade by city, by
 * product group (SH4). The server drops connections that
 * come together, so files come one by one, going on where one broke; each year is
 * then checked against the ministry's own count of lines and dollars.
 *
 * The server does not send the certificate that links its own to GlobalSign's
 * root, so that one is given here (AC SERPRO AR46 OV TLS CA 2025, valid to
 * 2030-10-15); the server's is still checked against it and the usual roots. */
const SERPRO_CA = `-----BEGIN CERTIFICATE-----
MIIFpzCCA4+gAwIBAgIRAIRx9G2LfAoKwTKl53hyfAswDQYJKoZIhvcNAQELBQAw
RjELMAkGA1UEBhMCQkUxGTAXBgNVBAoTEEdsb2JhbFNpZ24gbnYtc2ExHDAaBgNV
BAMTE0dsb2JhbFNpZ24gUm9vdCBSNDYwHhcNMjUxMDE1MDMxMDI1WhcNMzAxMDE1
MDAwMDAwWjByMQswCQYDVQQGEwJCUjE7MDkGA1UEChMyU0VSVklDTyBGRURFUkFM
IERFIFBST0NFU1NBTUVOVE8gREUgREFET1MgKFNFUlBSTykxJjAkBgNVBAMTHUFD
IFNFUlBSTyBBUjQ2IE9WIFRMUyBDQSAyMDI1MIIBIjANBgkqhkiG9w0BAQEFAAOC
AQ8AMIIBCgKCAQEAyMRQ+shSUPjCphR87q8phTDqKNHDF4vPorY+Fyj6LQw75f6Z
cv1sGTbeqfNlrvh9hj1ealgKX/EfBnOVUzFzT0r0SoiLrXL7aun+qnIie7jpaTRd
BuvzSvjfYFVuHs9z+s2iTytmKb1AqJ3NhOvSnrrO6Bz/0ofBjaiwahAQip7SVpdA
LuZOIckg1cW9tHjJTrJKcgsk6IBSLiCI38Wq7G3v5umngmAzCCUadC3ZMz8e7sHj
I7GEo/AKG5SPHysNL44SEhzTLU+aywXMQ+n/g4+71KMbJyKoAeHHx0bv1AjLj3QS
YeG/3caYWlKVLjt7sl882Z7wY9vmlsYcH82jxQIDAQABo4IBYjCCAV4wDgYDVR0P
AQH/BAQDAgGGMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBIGA1UdEwEB/wQIMAYBAf8C
AQAwHQYDVR0OBBYEFEFQmVF44XVOwf9nFeEu0LIj1D2GMB8GA1UdIwQYMBaAFANc
q3OBh6jMsKbVlOI2lkn/BZksMHsGCCsGAQUFBwEBBG8wbTAuBggrBgEFBQcwAYYi
aHR0cDovL29jc3AuZ2xvYmFsc2lnbi5jb20vcm9vdHI0NjA7BggrBgEFBQcwAoYv
aHR0cDovL3NlY3VyZS5nbG9iYWxzaWduLmNvbS9jYWNlcnQvcm9vdHI0Ni5jcnQw
NgYDVR0fBC8wLTAroCmgJ4YlaHR0cDovL2NybC5nbG9iYWxzaWduLmNvbS9yb290
cjQ2LmNybDAuBgNVHSAEJzAlMAgGBmeBDAECAjAMBgorBgEEAaAyCgECMAsGCSsG
AQQBoDIBFDANBgkqhkiG9w0BAQsFAAOCAgEAMuKjBsN1ZzTAC+2mPeg0WHz24WGF
zmR4YZgNAdniTXKZXlCwB7Sdgfx/O7nM0dDKJXvDSHM4U7A7ZIm9Kii1kDAIsi9P
UQg0uSX002FHw+6//EWxAjYp2SealDrNewpu31SWBwuY6cqwbrlIRaO5meyQL+iN
ZxNfQX7Xz2q2LJqbn5KXIaYXyUy8QGXWSJR4ezZUMFQK6MY48h8IFjxjh709yQiQ
wm6UH9pR+uCllCD0yF5GvbaII1MVp3BYud99IOu0Pcl1UPxtDsLPNy6gndm9gwDS
imc3lE6kzLdVdlDyVM/d5yY5g16OLMgAqdT0NH2rZMviIsanM3Wj8QDx2QFwoa5+
eN4gc1gCT45oiSzX4yHs61Hve+X9pArxv131lsIg5ycS+MGfF2d9PihcrJxUx0s/
dk+5Y1b9LUdDQm9VRFhaU3fhCxoTpchNZhPJpVecP7wuc+7DaphfI/y5UIKOh4dr
NpUPEy65MXw9zz/DOrFK1s4d9iz6Zk9oriZkeQq6Hzs3rQ5IZ4xWSBE6eZXYmuJF
octVsACXaDuOPSWmSAWnZQWRR/8r6lettq614jWzhFTVtV9lPCcY47r3+owtYqDG
V4NDxqRf0TrkkbR2kiPh4x1cdM9sjQukc3CkTThHXHQCP9TULHO2cgz2Oys2kBav
BheS1LHxSa8rZ7o=
-----END CERTIFICATE-----`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { appendFile, mkdir, rm, stat } = await import("node:fs/promises");
  const { rootCertificates } = await import("node:tls");
  const base = "https://balanca.mdic.gov.br/balanca/bd/";
  const dir = `/tmp/vent_data_foreign_trade_${process.pid}`;
  await mkdir(dir, { recursive: true });
  const now = new Date().getUTCFullYear();
  const [first, last] = process.env.TRADE_YEARS ? process.env.TRADE_YEARS.split("-").map(Number) : [now - 1, now];
  const years = Array.from({ length: (last ?? first) - first + 1 }, (_, i) => first + i);

  const get = async (path: string, to: string): Promise<boolean> => {
    const file = `${dir}/${to}`;
    await rm(file, { force: true });
    for (let tries = 1; ; tries++) {
      const have = await stat(file).then((s) => s.size, () => 0);
      try {
        const r = await fetch(base + path, {
          headers: have ? { Range: `bytes=${have}-` } : {},
          tls: { ca: [...rootCertificates, SERPRO_CA] },
          signal: AbortSignal.timeout(600_000),
        } as RequestInit);
        if (r.status === 404) return false;
        if (r.status !== (have ? 206 : 200)) throw new Error(`HTTP ${r.status}`);
        const whole = have + Number(r.headers.get("content-length"));
        for await (const part of r.body as unknown as AsyncIterable<Uint8Array>) await appendFile(file, part);
        const got = (await stat(file)).size;
        if (got !== whole) throw new Error(`${got} bytes of ${whole}`);
        return true;
      } catch (e) {
        if (tries === 8) throw new Error(`${base + path}: ${(e as Error).message}`);
        await Bun.sleep(tries * 3000);
      }
    }
  };

  for (const [path, to] of [["tabelas/NCM.csv", "products.csv"], ["tabelas/NCM_SH.csv", "groups.csv"], ["tabelas/PAIS.csv", "countries.csv"], ["tabelas/NCM_UNIDADE.csv", "units.csv"], ["tabelas/URF.csv", "offices.csv"], ["tabelas/VIA.csv", "ways.csv"]])
    if (!(await get(path, to))) throw new Error(`${base + path} is gone: the ministry's files changed`);

  let loaded = years;
  for (const [folder, end] of [["ncm", ""], ["mun", "_MUN"]]) for (const flow of ["EXP", "IMP"]) {
    await get(`comexstat-bd/${folder}/${flow}_TOTAIS_CONFERENCIA${end}.csv`, "totals.csv");
    const totals = (await Bun.file(`${dir}/totals.csv`).text()).split(/\r?\n/).map((l) => l.replaceAll('"', "").split(";"));
    const head = totals[0];
    for (const y of years) {
      const name = `${flow}_${y}${end}.csv`;
      if (!(await get(`comexstat-bd/${folder}/${name}`, name))) {
        if (y === now) { loaded = loaded.filter((x) => x !== y); continue; }
        throw new Error(`no ${name}: the ministry's files changed`);
      }
      const want = totals.find((t) => t[0] === name);
      if (!want) throw new Error(`${name} is not among the ministry's totals`);
      let lines = 0, usd = 0n, rest = "", at = -1;
      const read = (l: string) => {
        if (!l) return;
        const c = l.split(";");
        if (at < 0) { at = c.findIndex((x) => x.replaceAll('"', "") === "VL_FOB"); return; }
        lines++;
        usd += BigInt(c[at]);
      };
      const text = new TextDecoder("latin1");
      for await (const part of Bun.file(`${dir}/${name}`).stream() as unknown as AsyncIterable<Uint8Array>) {
        const ls = (rest + text.decode(part, { stream: true })).split(/\r?\n/);
        rest = ls.pop()!;
        for (const l of ls) read(l);
      }
      read(rest.trim());
      const wl = want[head.indexOf("NUMERO_LINHAS")], wu = want[head.indexOf("VL_FOB")];
      if (String(lines) !== wl || String(usd) !== wu) throw new Error(`${name}: ${lines} lines and US$ ${usd}, where the ministry counts ${wl} and ${wu}`);
    }
  }
  if (!loaded.length) throw new Error("no year to load");
  return { params: { dir, first_year: String(loaded[0]), last_year: String(loaded.at(-1)) }, clean: [dir] };
}

const SQL = "-- Brazil's foreign trade in goods since 1997, from the ministry's Comex Stat raw\n-- data (MDIC, Secex):\n--   trade_monthly   each month's exports and imports by product (NCM, 8 digits),\n--                   country and state: weight, quantity, dollars; one file a year\n--   trade_products  the same by month and product alone, all years in one file\n--   trade_states    the same by month, state and country alone\n--   trade_cities    each month's exports and imports by city, product group (SH4)\n--                   and country: weight and dollars; one file a year\n--   trade_ports     each month's exports and imports by customs office (a port, an\n--                   airport, a border), way of transport, product group (SH4) and\n--                   country; one file a year\n--   trade_ncm       what each NCM code is, and its groups (SH6, SH4, SH2)\n--   trade_country_names  each country's code and names\n-- The ministry republishes this year's and last year's files as it corrects them,\n-- so a year is replaced whole. The files are downloaded and checked against its\n-- totals first (windmill/fetch/foreign_trade.ts). Only trade_ports keeps the\n-- customs office, the one that cleared the goods. Values are FOB, in\n-- current dollars; an export's state is where the goods were made or grown, an\n-- import's where the buyer is. A city is the seat of the company that exported or\n-- imported, not where the goods were made. The city files number the states their\n-- own way (São Paulo 34, Mato Grosso do Sul 52, Goiás 53, Distrito Federal 54), so\n-- a city is found by its state and its code's last five digits, which are\n-- IBGE's. Brazilian federal open data.\n\n-- The folder of the downloaded files, and the years in it.\nPARAM dir STRING;\nPARAM first_year INT;\nPARAM last_year INT;\n\nFOR EACH ROW OF (\n  SELECT CAST($first_year + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - $first_year + 1 AS INT))\n) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/trade_monthly/${y}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT 'export' AS flow, CO_MES, CO_NCM, CO_PAIS, SG_UF_NCM, QT_ESTAT, KG_LIQUIDO, VL_FOB, CAST(NULL AS VARCHAR) AS VL_FRETE, CAST(NULL AS VARCHAR) AS VL_SEGURO\n    FROM '${dir}/EXP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n    UNION ALL\n    SELECT 'import', CO_MES, CO_NCM, CO_PAIS, SG_UF_NCM, QT_ESTAT, KG_LIQUIDO, VL_FOB, VL_FRETE, VL_SEGURO\n    FROM '${dir}/IMP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n  )\n  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(CO_MES AS INT), 1) AS month, flow,\n         CO_NCM AS ncm, CO_PAIS AS country_code, SG_UF_NCM AS uf,\n         sum(CAST(KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(QT_ESTAT AS BIGINT)) AS quantity, sum(CAST(VL_FOB AS BIGINT)) AS usd,\n         sum(CAST(VL_FRETE AS BIGINT)) AS freight_usd, sum(CAST(VL_SEGURO AS BIGINT)) AS insurance_usd,\n         now() AS fetched_at\n  FROM t\n  GROUP BY CO_MES, flow, CO_NCM, CO_PAIS, SG_UF_NCM\n  ORDER BY ncm, flow, month;\n  LOAD INTO 's3://vent-data/serve/trade_cities/${y}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT 'export' AS flow, CO_MES, SH4, CO_PAIS, SG_UF_MUN, CO_MUN, KG_LIQUIDO, VL_FOB\n    FROM '${dir}/EXP_${y}_MUN.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n    UNION ALL\n    SELECT 'import', CO_MES, SH4, CO_PAIS, SG_UF_MUN, CO_MUN, KG_LIQUIDO, VL_FOB\n    FROM '${dir}/IMP_${y}_MUN.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n  ),\n  cities AS (\n    SELECT municipality_id, uf, municipality_id % 100000 AS tail FROM 's3://vent-data/lake/municipalities/'\n  )\n  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(t.CO_MES AS INT), 1) AS month, t.flow,\n         c.municipality_id, t.SG_UF_MUN AS uf, t.SH4 AS sh4, t.CO_PAIS AS country_code,\n         sum(CAST(t.KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(t.VL_FOB AS BIGINT)) AS usd,\n         now() AS fetched_at\n  FROM t LEFT JOIN cities c ON c.uf = t.SG_UF_MUN AND c.tail = CAST(t.CO_MUN AS INT) % 100000\n  GROUP BY t.CO_MES, t.flow, c.municipality_id, t.SG_UF_MUN, t.SH4, t.CO_PAIS\n  ORDER BY municipality_id, flow, month;\n  LOAD INTO 's3://vent-data/serve/trade_ports/${y}.parquet' REPLACE AS\n  WITH t AS (\n    SELECT 'export' AS flow, CO_MES, CO_NCM, CO_PAIS, CO_VIA, CO_URF, KG_LIQUIDO, VL_FOB\n    FROM '${dir}/EXP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n    UNION ALL\n    SELECT 'import', CO_MES, CO_NCM, CO_PAIS, CO_VIA, CO_URF, KG_LIQUIDO, VL_FOB\n    FROM '${dir}/IMP_${y}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)\n  ),\n  offices AS (\n    SELECT CO_URF, trim(regexp_replace(NO_URF, '^[0-9]+ *- *', '')) AS office\n    FROM (SELECT * FROM '${dir}/offices.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) o\n  )\n  SELECT CAST($y AS INT) AS year, make_date(CAST($y AS INT), CAST(t.CO_MES AS INT), 1) AS month, t.flow, t.CO_URF AS office_code, max(o.office) AS office,\n         CASE t.CO_VIA WHEN '01' THEN 'sea'\n         WHEN '02' THEN 'river'\n         WHEN '03' THEN 'lake'\n         WHEN '04' THEN 'air'\n         WHEN '05' THEN 'post'\n         WHEN '06' THEN 'rail'\n         WHEN '07' THEN 'road'\n         WHEN '08' THEN 'pipeline or power line'\n         WHEN '14' THEN 'pipeline or power line'\n         WHEN '09' THEN 'own power'\n         WHEN '10' THEN 'on paper only'\n         WHEN '11' THEN 'courier'\n         WHEN '12' THEN 'carried by hand'\n         WHEN '13' THEN 'towed'\n         WHEN '15' THEN 'border neighbours'\n         ELSE 'not declared' END AS transport,\n         substr(t.CO_NCM, 1, 4) AS sh4, t.CO_PAIS AS country_code,\n         sum(CAST(t.KG_LIQUIDO AS BIGINT)) AS kg, sum(CAST(t.VL_FOB AS BIGINT)) AS usd, now() AS fetched_at\n  FROM t LEFT JOIN offices o ON o.CO_URF = t.CO_URF\n  GROUP BY t.CO_MES, t.flow, t.CO_URF, t.CO_VIA, substr(t.CO_NCM, 1, 4), t.CO_PAIS\n  ORDER BY office_code, flow, sh4, month;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/trade_products.parquet' REPLACE AS\nSELECT ncm, flow, month, sum(kg) AS kg, sum(quantity) AS quantity, sum(usd) AS usd, sum(freight_usd) AS freight_usd, sum(insurance_usd) AS insurance_usd,\n       max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/trade_monthly/'\nGROUP BY ncm, flow, month\nORDER BY ncm, flow, month;\n\nLOAD INTO 's3://vent-data/serve/trade_states.parquet' REPLACE AS\nSELECT uf, flow, month, country_code, sum(kg) AS kg, sum(usd) AS usd, max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/trade_monthly/'\nGROUP BY uf, flow, month, country_code\nORDER BY uf, flow, month, country_code;\n\nLOAD INTO 's3://vent-data/serve/trade_ncm.parquet' REPLACE AS\nSELECT n.CO_NCM AS ncm, n.NO_NCM_POR AS name_pt, n.NO_NCM_ING AS name_en, trim(u.NO_UNID) AS quantity_unit,\n       n.CO_SH6 AS sh6, g.NO_SH6_ING AS sh6_en, g.CO_SH4 AS sh4, g.NO_SH4_POR AS sh4_pt, g.NO_SH4_ING AS sh4_en,\n       g.CO_SH2 AS sh2, g.NO_SH2_POR AS sh2_pt, g.NO_SH2_ING AS sh2_en, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/products.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) n\nLEFT JOIN (SELECT * FROM '${dir}/groups.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) g ON g.CO_SH6 = n.CO_SH6\nLEFT JOIN (SELECT * FROM '${dir}/units.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) u ON u.CO_UNID = n.CO_UNID\nORDER BY ncm;\n\nLOAD INTO 's3://vent-data/serve/trade_country_names.parquet' REPLACE AS\nSELECT CO_PAIS AS country_code, CO_PAIS_ISOA3 AS iso3, NO_PAIS AS name_pt, NO_PAIS_ING AS name_en, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/countries.csv' WITH (format = 'csv', delimiter = ';', encoding = 'latin1', all_varchar = true)) c\nORDER BY country_code;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("foreign_trade", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
