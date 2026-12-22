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
