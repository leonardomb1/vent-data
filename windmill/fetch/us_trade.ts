/** The US Census Bureau's full monthly trade files, exports and imports: the last
 * three months it has, as it corrects them, or those of US_TRADE_MONTHS
 * (`2025-01` or `2025-01..2025-06`; from 2013-01 on). Some 400 MB a month. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_trade_${process.pid}`;
  const url = (ym: string, flow: "ex" | "im") => `https://www.census.gov/trade/downloads/${ym.slice(0, 4)}/Merch/${flow}_m/${flow === "ex" ? "EXDB" : "IMDB"}${ym.slice(2, 4)}${ym.slice(5, 7)}.ZIP`;
  const next = (ym: string, by: number) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + by, 1)).toISOString().slice(0, 7);
  const there = async (ym: string) => {
    const r = await fetch(url(ym, "im"), { method: "HEAD", signal: AbortSignal.timeout(60_000) });
    if (r.status === 404) return false;
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url(ym, "im")}`);
    return true;
  };
  let months: string[] = [];
  if (process.env.US_TRADE_MONTHS) {
    const [first, last] = process.env.US_TRADE_MONTHS.split("..");
    for (let m = first; m <= (last ?? first); m = next(m, 1)) months.push(m);
  } else {
    for (let m = next(new Date().toISOString().slice(0, 7), -1), i = 0; months.length < 3 && i < 8; m = next(m, -1), i++) if (await there(m)) months.unshift(m);
    if (!months.length) throw new Error("no month of US trade in the last eight: the Census moved its files");
  }
  for (const ym of months) for (const flow of ["ex", "im"] as const) {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url(ym, flow), { signal: AbortSignal.timeout(900_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const body = new Uint8Array(await r.arrayBuffer());
        const tail = new DataView(body.buffer, body.length - 22);
        if (tail.getUint32(0, true) !== 0x06054b50) throw new Error(`cut short at ${body.length} bytes`);
        await Bun.write(`${dir}/${flow}_${ym}.zip`, body);
        break;
      } catch (e) {
        if (tries === 4) throw new Error(`${url(ym, flow)}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  }
  return { params: { dir, months: months.join(","), latest: months.at(-1)! }, clean: [dir] };
}
