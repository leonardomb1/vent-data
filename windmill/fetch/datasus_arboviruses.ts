// with lib/datasus.ts
/** DATASUS's notifications (SINAN) of dengue, chikungunya and Zika, one national file
 * a year each: the last two years, as they are corrected, or those of DATASUS_YEARS
 * (`2010` or `2010..2015`, dengue from 2000 on). The newest are preliminary. Each
 * year is one CSV of the three. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_datasus_arboviruses_${process.pid}`;
  const files = new Map<string, { path: string; size: number; year: string; disease: string }>();
  for (const folder of ["SINAN/DADOS/PRELIM", "SINAN/DADOS/FINAIS"]) {
    for (const [name, size] of await listed(folder)) {
      const m = name.match(/^(DENG|CHIK|ZIKA)BR(\d\d)\.dbc$/i);
      if (m) files.set(m[1] + m[2], { path: `${folder}/${name}`, size, year: "20" + m[2], disease: { DENG: "dengue", CHIK: "chikungunya", ZIKA: "zika" }[m[1].toUpperCase()]! });
    }
  }
  const [first, last] = (process.env.DATASUS_YEARS ?? "").split("..");
  const years = [...new Set([...files.values()].map((f) => f.year))].sort().filter((y) => !first || (y >= first && y <= (last ?? first))).slice(first ? 0 : -2);
  const wanted = [...files.values()].filter((f) => years.includes(f.year));
  if (!wanted.some((f) => f.disease === "dengue")) throw new Error("no year of dengue: DATASUS moved its files");
  const names = ["DT_NOTIFIC", "ID_MN_RESI", "SG_UF", "CLASSI_FIN", "CON_CLASSI", "EVOLUCAO", "CON_EVOLUC"];
  await download(wanted, async (path, body) => {
    const f = wanted.find((w) => w.path === path)!;
    await Bun.write(`${dir}/${f.year}/${f.disease}.csv`, columns(body, names).replace(/^(?=.)/gm, `${f.disease};`).replace(f.disease, "DISEASE"));
  });
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}
