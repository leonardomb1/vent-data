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
