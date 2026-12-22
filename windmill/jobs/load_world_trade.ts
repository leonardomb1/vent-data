// f/data/load_world_trade: CEPII: trade between every two countries by product (replace; a new version each January).
// The SQL is a copy of ~/remote/vent-data/pipelines/world_trade.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** CEPII's BACI, trade between every two countries by product: its latest version's
 * files in the 2017 list of products (0.8 GB) and in the 1992 one (2.4 GB), which
 * goes back to 1995. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.cepii.fr/CEPII/en/bdd_modele/bdd_modele_item.asp?id=37";
  const versions = [...(await (await fetch(page)).text()).matchAll(/BACI_HS17_V(\d{6})\.zip/g)].map((m) => m[1]).sort();
  const version = versions.at(-1);
  if (!version) throw new Error(`no BACI_HS17 file on ${page}: the page changed`);
  const dir = `/tmp/vent_data_world_trade_${process.pid}`;
  for (const list of ["HS17", "HS92"]) {
    const url = `https://www.cepii.fr/DATA_DOWNLOAD/baci/data/BACI_${list}_V${version}.zip`;
    for (let tries = 1; ; tries++) {
      const r = await fetch(url, { signal: AbortSignal.timeout(1_800_000) });
      if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
      const size = await Bun.write(`${dir}/${list}.zip`, r);
      const want = Number(r.headers.get("content-length"));
      if (!want || size === want) break;
      if (tries === 3) throw new Error(`${url} came cut short: ${size} bytes of ${want}`);
    }
  }
  return { params: { dir, version, last_year: String(Number(version.slice(0, 4)) - 2) }, clean: [dir] };
}

const SQL = "-- Trade in goods between every two countries of the world, year by year, from\n-- CEPII's BACI, which reconciles what the seller and the buyer each declared to the\n-- UN:\n--   world_trade            exporter, importer and product (6 digits of the 2017\n--                          list): dollars and tonnes, since 2017; one file a year\n--   world_trade_products   each country's exports and imports by product group (4\n--                          digits of the 1992 list) since 1995, all partners added\n--   world_trade_pairs      what each country sold each other since 1995, all goods\n--   world_trade_codes      what each 6-digit code of the 2017 list is\n--   world_trade_country_names  each country's code; `Other Asia` (S19) is mostly\n--                          Taiwan\n-- The product lists change with the years, so a group may not be the same in the\n-- two. Values are FOB, in dollars of the time (BACI prints thousands). It ends some\n-- two years back: trade_monthly and us_trade_monthly are fresher for Brazil and the\n-- US. A new version comes each January and revises every year. The files are\n-- downloaded first (windmill/fetch/world_trade.ts). CEPII, Etalab open licence 2.0;\n-- cite Gaulier and Zignago (2010).\n\n-- The folder of the downloaded files, BACI's version and its last year.\nPARAM dir STRING;\nPARAM version STRING;\nPARAM last_year INT;\n\nLOAD INTO 's3://vent-data/serve/world_trade_country_names.parquet' REPLACE AS\nSELECT CAST(c.country_code AS INT) AS country_code, trim(c.country_name) AS country, CASE WHEN c.country_code = '516' THEN 'NA' ELSE NULLIF(trim(c.country_iso2), '') END AS iso2, trim(c.country_iso3) AS iso3, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/HS17.zip :: country_codes_V${version}.csv' WITH (format = 'csv', all_varchar = true)) c\nORDER BY country_code;\n\nLOAD INTO 's3://vent-data/serve/world_trade_codes.parquet' REPLACE AS\nSELECT c.code AS hs6, c.description AS name, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/HS17.zip :: product_codes_HS17_V${version}.csv' WITH (format = 'csv', all_varchar = true)) c\nORDER BY hs6;\n\nFOR EACH ROW OF (SELECT CAST(2017 + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - 2016 AS INT))) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/world_trade/${y}.parquet' REPLACE AS\n  SELECT CAST(b.t AS INT) AS year, b.k AS hs6, e.iso3 AS exporter, i.iso3 AS importer,\n         CAST(trim(b.v) AS DOUBLE) * 1000 AS usd, TRY_CAST(trim(b.q) AS DOUBLE) AS tonnes, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/HS17.zip :: BACI_HS17_Y${y}_V${version}.csv' WITH (format = 'csv', all_varchar = true)) b\n  LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' e ON e.country_code = CAST(b.i AS INT)\n  LEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' i ON i.country_code = CAST(b.j AS INT)\n  ORDER BY hs6, exporter, importer;\nEND FOR;\n\nFOR EACH ROW OF (SELECT CAST(1995 + range AS VARCHAR) AS y FROM RANGE(CAST($last_year - 1994 AS INT))) AS (y)\n  SEQUENTIAL\n  LOAD INTO '${dir}/groups/${y}.parquet' REPLACE AS\n  SELECT CAST(b.t AS INT) AS year, substr(b.k, 1, 4) AS hs4, CAST(b.i AS INT) AS i, CAST(b.j AS INT) AS j,\n         sum(CAST(trim(b.v) AS DOUBLE)) * 1000 AS usd, sum(TRY_CAST(trim(b.q) AS DOUBLE)) AS tonnes\n  FROM (SELECT * FROM '${dir}/HS92.zip :: BACI_HS92_Y${y}_V${version}.csv' WITH (format = 'csv', all_varchar = true)) b\n  GROUP BY CAST(b.t AS INT), substr(b.k, 1, 4), CAST(b.i AS INT), CAST(b.j AS INT);\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/world_trade_products.parquet' REPLACE AS\nSELECT g.hs4, g.flow, c.iso3 AS country, g.year, g.usd, g.tonnes, now() AS fetched_at\nFROM (\n  SELECT hs4, 'export' AS flow, i AS code, year, sum(usd) AS usd, sum(tonnes) AS tonnes FROM '${dir}/groups/' GROUP BY hs4, i, year\n  UNION ALL\n  SELECT hs4, 'import', j, year, sum(usd), sum(tonnes) FROM '${dir}/groups/' GROUP BY hs4, j, year\n) g\nLEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' c ON c.country_code = g.code\nORDER BY hs4, flow, country, year;\n\nLOAD INTO 's3://vent-data/serve/world_trade_pairs.parquet' REPLACE AS\nSELECT e.iso3 AS exporter, i.iso3 AS importer, g.year, g.usd, now() AS fetched_at\nFROM (SELECT i, j, year, sum(usd) AS usd FROM '${dir}/groups/' GROUP BY i, j, year) g\nLEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' e ON e.country_code = g.i\nLEFT JOIN 's3://vent-data/serve/world_trade_country_names.parquet' i ON i.country_code = g.j\nORDER BY exporter, importer, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("world_trade", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
