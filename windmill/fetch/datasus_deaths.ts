// with lib/datasus.ts
/** DATASUS's death records (SIM), one national file a year: the last two years it
 * has, as they are corrected, or those of DATASUS_YEARS (`2010` or `2010..2015`,
 * from 1996 on). The newest are preliminary. Also its list of diseases. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_datasus_deaths_${process.pid}`;
  const years = new Map<string, { path: string; size: number }>();
  for (const folder of ["SIM/PRELIM/DORES", "SIM/CID10/DORES"]) {
    for (const [name, size] of await listed(folder)) {
      const year = name.match(/^DOBR(\d{4})\.dbc$/i)?.[1];
      if (year) years.set(year, { path: `${folder}/${name}`, size });
    }
  }
  const [first, last] = (process.env.DATASUS_YEARS ?? "").split("..");
  const wanted = [...years.keys()].sort().filter((y) => !first || (y >= first && y <= (last ?? first))).slice(first ? 0 : -2);
  if (!wanted.length) throw new Error("no year of deaths: DATASUS moved its files");
  const codes = await listed("SIM/CID10/TABELAS");
  await download([...wanted.map((y) => years.get(y)!), { path: "SIM/CID10/TABELAS/CID10.DBF", size: codes.get("CID10.DBF")! }], async (path, body) => {
    if (path.endsWith("CID10.DBF")) await Bun.write(`${dir}/codes.csv`, columns(body, ["CID10", "CAT", "DESCR"]));
    else await Bun.write(`${dir}/${path.match(/(\d{4})\.dbc$/i)![1]}.csv`, columns(body, ["TIPOBITO", "DTOBITO", "CODMUNRES", "CAUSABAS", "SEXO", "IDADE"]));
  });
  return { params: { dir, years: wanted.join(",") }, clean: [dir] };
}
