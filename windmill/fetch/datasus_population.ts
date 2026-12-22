// with lib/datasus.ts
/** The people of each city by sex and age, as the health ministry estimates them for
 * its rates, one file a year since 2000, whose zip may hold older versions too: all, or those of DATASUS_YEARS. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { inflateRawSync } = await import("node:zlib");
  const dir = `/tmp/vent_data_datasus_population_${process.pid}`;
  const [first, last] = (process.env.DATASUS_YEARS ?? "").split("..");
  const files = [...await listed("IBGE/POPSVS")].map(([name, size]) => ({ year: "20" + name.match(/^POPSBR(\d\d)\.zip$/i)?.[1], path: `IBGE/POPSVS/${name}`, size }))
    .filter((f) => f.year.length === 4 && (!first || (f.year >= first && f.year <= (last ?? first)))).sort((a, b) => a.year.localeCompare(b.year));
  if (!files.length) throw new Error("no year of population: DATASUS moved its files");
  await download(files, async (path, body) => {
    const year = files.find((f) => f.path === path)!.year, end = body.lastIndexOf(Buffer.from([0x50, 0x4b, 5, 6]));
    if (end < 0) throw new Error(`${path} is not a zip`);
    let at = body.readUInt32LE(end + 16), left = body.readUInt16LE(end + 10);
    const name = () => body.toString("latin1", at + 46, at + 46 + body.readUInt16LE(at + 28)).toUpperCase();
    while (left > 0 && name() !== `POP${year.slice(2)}.DBF`) at += 46 + body.readUInt16LE(at + 28) + body.readUInt16LE(at + 30) + body.readUInt16LE(at + 32), left--;
    if (!left) throw new Error(`${path} lacks the table of its year`);
    const local = body.readUInt32LE(at + 42), from = local + 30 + body.readUInt16LE(local + 26) + body.readUInt16LE(local + 28);
    const table = inflateRawSync(body.subarray(from, from + body.readUInt32LE(at + 20)));
    await Bun.write(`${dir}/${year}.csv`, columns(table, ["COD_MUN", "ANO", "SEXO", "IDADE", "POP"]));
  });
  return { params: { dir }, clean: [dir] };
}
