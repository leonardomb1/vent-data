// with lib/datasus.ts
/** DATASUS's birth records (SINASC), one national file a year: the last two years
 * it has, as they are corrected, or those of DATASUS_YEARS (`2010` or `2010..2015`,
 * from 1996 on). The newest are preliminary. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_datasus_births_${process.pid}`;
  const years = new Map<string, { path: string; size: number }>();
  for (const folder of ["SINASC/PRELIM/DNRES", "SINASC/1996_/Dados/DNRES"]) {
    for (const [name, size] of await listed(folder)) {
      const year = name.match(/^DNBR(\d{4})\.dbc$/i)?.[1];
      if (year) years.set(year, { path: `${folder}/${name}`, size });
    }
  }
  const [first, last] = (process.env.DATASUS_YEARS ?? "").split("..");
  const wanted = [...years.keys()].sort().filter((y) => !first || (y >= first && y <= (last ?? first))).slice(first ? 0 : -2);
  if (!wanted.length) throw new Error("no year of births: DATASUS moved its files");
  await download(wanted.map((y) => years.get(y)!), async (path, body) => {
    await Bun.write(`${dir}/${path.match(/(\d{4})\.dbc$/i)![1]}.csv`, columns(body, ["CODMUNRES", "DTNASC", "SEXO", "IDADEMAE", "PARTO", "GESTACAO", "PESO", "GRAVIDEZ", "CONSULTAS"]));
  });
  return { params: { dir, years: wanted.join(",") }, clean: [dir] };
}
