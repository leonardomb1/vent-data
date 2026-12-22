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
