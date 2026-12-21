/** The newest USGS Mineral Commodity Summaries data release: finds it in
 * ScienceBase by its title and downloads its commodity file, whose text is
 * Windows-1252, as UTF-8. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const find = "https://www.sciencebase.gov/catalog/items?format=json&max=50&fields=title&q=" + encodeURIComponent("Mineral Commodity Summaries Data Release");
  const ok = async (url: string) => {
    const r = await fetch(url);
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
    return r;
  };
  const found = ((await (await ok(find)).json()).items as { id: string; title: string }[])
    .map((i) => ({ id: i.id, year: Number(/^Mineral Commodity Summaries (\d{4}) Data Release$/.exec(i.title)?.[1] ?? 0) }))
    .filter((i) => i.year >= 2026)
    .sort((a, b) => b.year - a.year);
  if (!found.length) throw new Error("no Mineral Commodity Summaries release of 2026 or later in ScienceBase");
  const { id, year } = found[0];
  const item = await (await ok(`https://www.sciencebase.gov/catalog/item/${id}?format=json`)).json();
  const file = (item.files as { name: string; url: string }[]).find((f) => f.name === `MCS${year}_Commodities_Data.csv`);
  if (!file) throw new Error(`the ${year} release has no MCS${year}_Commodities_Data.csv: its files changed`);
  const dir = `/tmp/vent_data_usgs_minerals_${process.pid}`;
  await Bun.write(`${dir}/minerals.csv`, new TextDecoder("windows-1252").decode(await (await ok(file.url)).arrayBuffer()));
  return { params: { dir, edition: String(year) }, clean: [dir] };
}
