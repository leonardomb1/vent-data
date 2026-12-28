// f/data/load_spain_fuel: Spain: fuel prices by station now, and by province each month (replace, upsert by month).
// The SQL is a copy of ~/remote/vent-data/pipelines/spain_fuel.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** What Spain's stations charge: the ministry's list of now, and its list of the
 * 15th of each month for the history, asked for one at a time: the last two, or
 * those of SPAIN_FUEL_MONTHS (`2015-01..2026-11`). */
const FUELS: Record<string, string> = { "Precio Gasoleo A": "diesel", "Precio Gasoleo Premium": "diesel premium", "Precio Gasolina 95 E5": "petrol 95", "Precio Gasolina 95 E10": "petrol 95 E10", "Precio Gasolina 98 E5": "petrol 98", "Precio Gasoleo B": "farm diesel", "Precio Gases licuados del petróleo": "LPG", "Precio Gas Natural Comprimido": "CNG", "Precio Diésel Renovable": "renewable diesel", "Precio Adblue": "AdBlue" };
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_spain_fuel_${process.pid}`;
  const api = "https://energia.serviciosmin.gob.es/ServiciosRESTCarburantes/PreciosCarburantes";
  const get = async (path: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`${api}/${path}`, { signal: AbortSignal.timeout(180_000), headers: { Accept: "application/json" } });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return (await r.json()) as any;
      } catch (e) {
        if (tries === 5) throw new Error(`${api}/${path}: ${(e as Error).message}`);
        await Bun.sleep(tries * 20_000);
      }
    }
  };
  const q = (s: string) => `"${String(s ?? "").replaceAll('"', '""').replace(/\s+/g, " ").trim()}"`;
  const n = (s: string) => String(s ?? "").replace(",", ".").trim();
  const now = await get("EstacionesTerrestres/");
  const m = String(now.Fecha).match(/^(\d\d)\/(\d\d)\/(\d{4}) (\d\d?:\d\d:\d\d)$/);
  if (!m || now.ListaEESSPrecio.length < 9000) throw new Error(`${now.ListaEESSPrecio?.length} stations at ${now.Fecha}`);
  const rows = ["station,brand,address,city,municipality,province,postal_code,hours,latitude,longitude,public,fuel,price"];
  for (const e of now.ListaEESSPrecio)
    for (const [k, fuel] of Object.entries(FUELS))
      if (n(e[k])) rows.push([e.IDEESS, q(e["Rótulo"]), q(e["Dirección"]), q(e.Localidad), q(e.Municipio), q(e.Provincia), e["C.P."], q(e.Horario), n(e.Latitud), n(e["Longitud (WGS84)"]), e["Tipo Venta"], fuel, n(e[k])].join(","));
  await Bun.write(`${dir}/now.csv`, rows.join("\n") + "\n");
  const today = new Date(), months: string[] = [];
  const [first, last = first] = process.env.SPAIN_FUEL_MONTHS?.split("..") ?? [];
  const start = first ? new Date(`${first}-15T00:00:00Z`) : new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth() - 1, 15));
  const end = last ? new Date(`${last}-15T00:00:00Z`) : new Date(today.getTime() - 86_400_000);
  for (const d = start; d <= end; d.setUTCMonth(d.getUTCMonth() + 1)) months.push(d.toISOString().slice(0, 7));
  for (const month of months) {
    const [y, mm] = month.split("-");
    const L = (await get(`EstacionesTerrestresHist/15-${mm}-${y}`)).ListaEESSPrecio as any[];
    if (!L || L.length < 5000) throw new Error(`${L?.length} stations on 15 ${month}`);
    const h = ["station,province,fuel,price"];
    for (const e of L) if (e["Tipo Venta"] !== "R") for (const [k, fuel] of Object.entries(FUELS)) if (n(e[k])) h.push(`${e.IDEESS},${q(e.Provincia)},${fuel},${n(e[k])}`);
    await Bun.write(`${dir}/${month}.csv`, h.join("\n") + "\n");
    await Bun.sleep(3000);
  }
  return { params: { dir, at: `${m[3]}-${m[2]}-${m[1]} ${m[4].padStart(8, "0")}`, months: months.join(",") }, clean: [dir] };
}

const SQL = "-- What fuel costs in Spain, from the prices every station must give the ministry:\n--   spain_fuel_prices   what each station charges now for each fuel, with its brand\n--   spain_fuel_history  each province's average on the 15th of each month since 2015\n-- Euros a litre, a kilo for CNG, taxes included, as sent by the stations. Stations\n-- that sell only to members say so. Downloaded first (windmill/fetch/\n-- spain_fuel.ts). Reuse with the source and date credited and the figures\n-- unaltered: Ministerio para la Transición Ecológica y el Reto Demográfico.\n\n-- The folder of the files, when the list was made (Spain's time) and the months.\nPARAM dir STRING;\nPARAM at STRING;\nPARAM months STRING;\n\nLOAD INTO 's3://vent-data/serve/spain_fuel_prices.parquet' REPLACE AS\nSELECT CAST(n.station AS INT) AS station_id, n.fuel, CAST(n.price AS DOUBLE) AS eur, n.brand, n.address, n.city, n.municipality, n.province, n.postal_code, n.hours, n.public <> 'R' AS open_to_all,\n       TRY_CAST(n.latitude AS DOUBLE) AS latitude, TRY_CAST(n.longitude AS DOUBLE) AS longitude, CAST($at AS TIMESTAMP) AS listed_at, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/now.csv' WITH (format = 'csv', all_varchar = true)) n\nWHERE TRY_CAST(n.price AS DOUBLE) > 0\nORDER BY province, fuel, eur;\n\nFOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (m)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/spain_fuel/${m}.parquet' REPLACE AS\n  SELECT CAST($m || '-15' AS DATE) AS date, h.province, h.fuel, avg(CAST(h.price AS DOUBLE)) AS eur, median(CAST(h.price AS DOUBLE)) AS median_eur, count(*) AS stations, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/${m}.csv' WITH (format = 'csv', all_varchar = true)) h\n  WHERE CAST(h.price AS DOUBLE) BETWEEN 0.2 AND 5\n  GROUP BY h.province, h.fuel;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/spain_fuel_history.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/spain_fuel/' ORDER BY fuel, province, date;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("spain_fuel", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
