// f/data/load_commodity_prices: World Bank: monthly commodity prices since 1960 (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/commodity_prices.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The World Bank's monthly commodity prices, a spreadsheet whose link changes with
 * the year. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const page = "https://www.worldbank.org/en/research/commodity-markets";
  const link = /https?:\/\/[^"]+\/CMO-Historical-Data-Monthly\.xlsx/.exec(await (await fetch(page)).text())?.[0];
  if (!link) throw new Error(`no CMO-Historical-Data-Monthly.xlsx on ${page}: the page changed`);
  const r = await fetch(link);
  if (!r.ok) throw new Error(`HTTP ${r.status} from ${link}`);
  const dir = `/tmp/vent_data_commodity_prices_${process.pid}`;
  await Bun.write(`${dir}/prices.xlsx`, r);
  return { params: { file: `${dir}/prices.xlsx` }, clean: [dir] };
}

const SQL = "-- The World Bank's commodity prices (the Pink Sheet): the monthly average price of\n-- 70 goods since 1960, oil, gas, coal, metals, grains, coffee, sugar, meat, timber,\n-- fertilizers, in dollars of the time, and its gas index. The spreadsheet has a\n-- column a good, with its name and unit on top, read from there: the load stops\n-- when a column is added, until it is listed here. The file is whole, so the table\n-- is replaced; its link is found first by windmill/fetch/commodity_prices.ts. World\n-- Bank, CC BY 4.0 (Data Catalog 0038238).\n\n-- The downloaded spreadsheet.\nPARAM file STRING;\n\nLOAD INTO 's3://vent-data/lake/commodity_prices/' WITH (format = 'delta') REPLACE AS\nWITH c AS (\n  SELECT u.month, u.col, trim(u.cell) AS cell\n  FROM (SELECT A AS month, * EXCLUDE (A) FROM IDENTIFIER($file) WITH (format = 'xlsx', sheet = 'Monthly Prices', header = false, range = 'A5:BT5000')) p\n  UNPIVOT (cell FOR col IN (B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD, AE, AF, AG, AH, AI, AJ, AK, AL, AM, AN, AO, AP, AQ, AR, AS, AT, AU, AV, AW, AX, AY, AZ, BA, BB, BC, BD, BE, BF, BG, BH, BI, BJ, BK, BL, BM, BN, BO, BP, BQ, BR, BS, BT)) AS u\n),\nh AS (\n  SELECT col, trim(replace(max(CASE WHEN NOT regexp_matches(cell, '^[(].*[)]$') THEN cell END), '**', '')) AS name,\n         max(CASE WHEN regexp_matches(cell, '^[(].*[)]$') THEN translate(cell, '()', '') END) AS unit\n  FROM c WHERE month IS NULL\n  GROUP BY col\n)\nSELECT h.name AS commodity,\n       CASE WHEN h.name IN ('Crude oil, average', 'Crude oil, Brent', 'Crude oil, Dubai', 'Crude oil, WTI', 'Coal, Australian', 'Coal, South African', 'Natural gas, US', 'Natural gas, Europe', 'Liquefied natural gas, Japan', 'Natural gas index') THEN 'Energy'\n            WHEN h.name IN ('Cocoa', 'Coffee, Arabica', 'Coffee, Robusta', 'Tea, avg 3 auctions', 'Tea, Colombo', 'Tea, Kolkata', 'Tea, Mombasa') THEN 'Beverages'\n            WHEN h.name IN ('Coconut oil', 'Groundnuts', 'Fish meal', 'Groundnut oil', 'Palm oil', 'Palm kernel oil', 'Soybeans', 'Soybean oil', 'Soybean meal', 'Rapeseed oil', 'Sunflower oil') THEN 'Oils and meals'\n            WHEN h.name IN ('Barley', 'Maize', 'Sorghum', 'Rice, Thai 5%', 'Rice, Thai 25%', 'Rice, Thai A.1', 'Rice, Viet Namese 5%', 'Wheat, US SRW', 'Wheat, US HRW') THEN 'Grains'\n            WHEN h.name IN ('Banana, Europe', 'Banana, US', 'Orange', 'Beef', 'Chicken', 'Lamb', 'Shrimps, Mexican', 'Sugar, EU', 'Sugar, US', 'Sugar, world') THEN 'Other food'\n            WHEN h.name IN ('Tobacco, US import u.v.', 'Logs, Cameroon', 'Logs, Malaysian', 'Sawnwood, Cameroon', 'Sawnwood, Malaysian', 'Plywood', 'Cotton, A Index', 'Rubber, TSR20', 'Rubber, RSS3') THEN 'Raw materials'\n            WHEN h.name IN ('Phosphate rock', 'DAP', 'TSP', 'Urea', 'Potassium chloride') THEN 'Fertilizers'\n            WHEN h.name IN ('Aluminum', 'Iron ore, cfr spot', 'Copper', 'Lead', 'Tin', 'Nickel', 'Zinc') THEN 'Metals and ores'\n            WHEN h.name IN ('Gold', 'Platinum', 'Silver') THEN 'Precious metals'\n            ELSE CAST(CAST('new series ' || h.name || ', give it a group' AS INT) AS VARCHAR) END AS commodity_group,\n       make_date(CAST(substr(c.month, 1, 4) AS INT), CAST(substr(c.month, 6, 2) AS INT), 1) AS month,\n       CAST(c.cell AS DOUBLE) AS price,\n       CASE h.unit WHEN '$/bbl' THEN 'USD per barrel' WHEN '$/mt' THEN 'USD per tonne' WHEN '$/kg' THEN 'USD per kg' WHEN '$/mmbtu' THEN 'USD per million Btu'\n                   WHEN '$/troy oz' THEN 'USD per troy ounce' WHEN '$/cubic meter' THEN 'USD per m3' WHEN '$/dmtu' THEN 'USD per dry tonne'\n                   WHEN 'cents/sheet' THEN 'US cents per sheet' ELSE h.unit END AS unit,\n       now() AS fetched_at\nFROM c JOIN h ON h.col = c.col\nWHERE regexp_matches(c.month, '^[0-9]{4}M[0-9]{2}$') AND NOT regexp_matches(c.cell, '^[.… ]*$');\nLOAD INTO 's3://vent-data/serve/commodity_prices.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/commodity_prices/' ORDER BY commodity, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("commodity_prices", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
