/** The UK's trade in goods from HM Revenue & Customs' API: the last three months it
 * has, or those of UK_TRADE_MONTHS (`2025-01..2025-06`; from 2000-01 on), added up
 * over ports. Each month is then checked against the API's own totals. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const api = "https://api.uktradeinfo.com/";
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        await Bun.sleep(1000);
        return (await r.json()) as { value: Record<string, number | string | null>[]; "@odata.nextLink"?: string };
      } catch (e) {
        if (tries === 5) throw new Error(`${url}: ${(e as Error).message}`);
        await Bun.sleep(tries * 10_000);
      }
    }
  };
  const apply = (s: string) => `${api}OTS?$apply=${encodeURIComponent(s)}`;
  const next = (ym: string, by: number) => new Date(Date.UTC(Number(ym.slice(0, 4)), Number(ym.slice(5, 7)) - 1 + by, 1)).toISOString().slice(0, 7);
  const totals = async (ym: string) => (await get(apply(`filter(MonthId eq ${ym.replace("-", "")})/groupby((MonthId,FlowTypeId),aggregate(Value with sum as V))`))).value;
  const months: string[] = [];
  if (process.env.UK_TRADE_MONTHS) {
    const [first, last] = process.env.UK_TRADE_MONTHS.split("..");
    for (let m = first; m <= (last ?? first); m = next(m, 1)) months.push(m);
  } else {
    for (let m = next(new Date().toISOString().slice(0, 7), -1), i = 0; months.length < 3 && i < 8; m = next(m, -1), i++) if ((await totals(m)).length) months.unshift(m);
    if (!months.length) throw new Error("no month of UK trade in the last eight: the API changed");
  }
  const dir = `/tmp/vent_data_uk_trade_${process.pid}`;
  const countries = (await get(`${api}Country`)).value;
  if (countries.length < 200) throw new Error(`${countries.length} countries in the UK's list, over 200 expected`);
  await Bun.write(`${dir}/countries.csv`, ["id\tcode\tcountry", ...countries.map((c) => [c.CountryId, c.CountryCodeAlpha ?? "", c.CountryName].map((x) => String(x).trim()).join("\t"))].join("\n") + "\n");
  for (const m of months) {
    const out = ["flow\tcommodity\tcountry\tgbp\tkg"], sum = new Map<string, number>(), want = await totals(m);
    if (!want.length) throw new Error(`the UK has no trade for ${m}`);
    for (const { FlowTypeId } of want) {
      let url: string | undefined = apply(`filter(MonthId eq ${m.replace("-", "")} and FlowTypeId eq ${FlowTypeId})/groupby((MonthId,FlowTypeId,CommodityId,CountryId),aggregate(Value with sum as V,NetMass with sum as M))`);
      while (url) {
        const page = await get(url);
        for (const r of page.value) {
          out.push([FlowTypeId, r.CommodityId, r.CountryId, r.V ?? 0, r.M ?? ""].join("\t"));
          sum.set(String(FlowTypeId), (sum.get(String(FlowTypeId)) ?? 0) + Number(r.V ?? 0));
        }
        url = page["@odata.nextLink"];
      }
    }
    for (const w of want) {
      const got = sum.get(String(w.FlowTypeId)) ?? 0;
      if (Math.abs(got - Number(w.V)) > 1) throw new Error(`UK trade of ${m}, flow ${w.FlowTypeId}: ${got} pounds read, ${w.V} published`);
    }
    await Bun.write(`${dir}/${m}.csv`, out.join("\n") + "\n");
  }
  return { params: { dir, months: months.join(",") }, clean: [dir] };
}
