// with lib/mte.ts
/** The labour ministry's yearly census of formal jobs (RAIS), its file of employers:
 * the last year it published whole, or those of RAIS_YEARS (`2020` or `2006..2020`,
 * from 2006 on). Each year's file, 60 to 140 MB of one line an employer, is counted
 * here by city, activity and kind of employer into a small CSV, as the older files
 * name two columns alike and the newer are of another CSV. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { mkdir, rm } = await import("node:fs/promises");
  const dir = `/tmp/vent_data_rais_${process.pid}`;
  await mkdir(dir, { recursive: true });
  const there = (await curl("RAIS/")).toString("latin1").split(/\r?\n/).map((l) => l.match(/<DIR>\s+(\d{4})$/)?.[1]).filter((y) => y !== undefined).sort();
  const [first, last] = (process.env.RAIS_YEARS ?? "").split("..");
  const years = first ? there.filter((y) => y >= first && y <= (last ?? first)) : there.slice(-1);
  if (!years.length) throw new Error("no such year of RAIS: the ministry moved its files");
  for (const y of years) {
    const [name, size] = [...(await listed(`RAIS/${y}`))].find(([n]) => /^(estb\d{4}|rais_estab_pub)\.(7z|zip)$/i.test(n)) ?? [];
    if (!name) throw new Error(`no file of employers in RAIS ${y}`);
    const raw = `${dir}/${y}.raw`;
    await download([{ path: `RAIS/${y}/${name}`, size: size! }], async (_, body) => {
      await Bun.write(`${dir}/${name}`, body);
      if (/zip$/i.test(name)) {
        const p = Bun.spawn(["python3", "-I", "-c", "import shutil, sys, zipfile\nz = zipfile.ZipFile(sys.argv[1]); [n] = z.namelist()\nshutil.copyfileobj(z.open(n), open(sys.argv[2], 'wb'))", `${dir}/${name}`, raw]);
        if ((await p.exited) !== 0) throw new Error(`RAIS ${y}: a damaged zip`);
      } else await un7z(`${dir}/${name}`, raw);
      await rm(`${dir}/${name}`);
    });
    const counts = new Map<string, number[]>(), text = new TextDecoder("latin1");
    let rest = "", cut = "", lines = 0;
    const count = (line: string) => {
      const f = line.split(cut), of = (i: number) => f[i].replaceAll('"', "").trim();
      if (f.length < 21 || !/^\d{6}$/.test(of(14)) || !/^\d+$/.test(of(7))) throw new Error(`RAIS ${y}, a line not understood: ${line.slice(0, 200)}`);
      const jobs = Number(of(7));
      lines++;
      if (!jobs) return;
      const key = `${of(14)};${of(17).padStart(7, "0")};${of(15).startsWith("1") ? "government" : "private"}`, c = counts.get(key);
      if (c) c[0]++, (c[1] += jobs), (c[2] += Number(of(8)));
      else counts.set(key, [1, jobs, Number(of(8))]);
    };
    for await (const chunk of Bun.file(raw).stream()) {
      const got = (rest + text.decode(chunk, { stream: true })).split("\n");
      rest = got.pop()!;
      if (!cut) {
        const head = got.shift()!;
        cut = head.includes(";") ? ";" : ",";
        const names = head.split(cut);
        if (!/V.nculos Ativos/.test(names[7]) || !/Munic.pio/.test(names[14]) || !/Subclasse/.test(names[17]) || !/Natureza/.test(names[15]) || !/Estatut/.test(names[8])) throw new Error(`RAIS ${y} has other columns: ${head.slice(0, 600)}`);
      }
      for (const line of got) if (line.trim()) count(line);
    }
    if (rest.trim()) count(rest);
    if (lines < 5e6) throw new Error(`RAIS ${y} has ${lines} employers, some 7 to 14 million expected`);
    await rm(raw);
    await Bun.write(`${dir}/${y}.csv`, "city;activity;employer_kind;employers;jobs;statutory\n" + [...counts].map(([k, c]) => `${k};${c.join(";")}\n`).join(""));
  }
  await Bun.write(`${dir}/codes.xlsx`, await curl("NOVO%20CAGED/Layout%20N%E3o-identificado%20Novo%20Caged%20Movimenta%E7%E3o.xlsx"));
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}
