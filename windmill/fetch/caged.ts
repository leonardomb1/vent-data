// with lib/mte.ts
/** The labour ministry's monthly record of formal hires and dismissals (Novo CAGED):
 * the last two months it published, or those of CAGED_MONTHS (`2025-01` or
 * `2020-01..2020-12`, from 2020-01 on). A month brings its own moves, those of
 * earlier months declared late, and those of earlier months struck out. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { mkdir, rm } = await import("node:fs/promises");
  const dir = `/tmp/vent_data_caged_${process.pid}`, root = "NOVO%20CAGED";
  await mkdir(dir, { recursive: true });
  const folders = async (path: string) => (await curl(path + "/")).toString("latin1").split(/\r?\n/).map((l) => l.match(/<DIR>\s+(\d+)$/)?.[1]).filter((n) => n !== undefined);
  const [first, last] = (process.env.CAGED_MONTHS ?? "").replaceAll("-", "").split("..");
  const years = (await folders(root)).filter((y) => /^20\d\d$/.test(y)).sort();
  const months: string[] = [];
  for (const y of first ? years.filter((y) => y >= first.slice(0, 4) && y <= (last ?? first).slice(0, 4)) : years.slice(-2)) months.push(...(await folders(`${root}/${y}`)).filter((m) => /^\d{6}$/.test(m)));
  const wanted = months.sort().filter((m) => !first || (m >= first && m <= (last ?? first))).slice(first ? 0 : -2);
  if (!wanted.length) throw new Error("no month of CAGED: the ministry moved its files");
  for (const m of wanted) {
    const there = await listed(`${root}/${m.slice(0, 4)}/${m}`);
    const files = ["MOV", "FOR", "EXC"].map((k) => ({ kind: k, name: [...there.keys()].find((n) => n.toUpperCase() === `CAGED${k}${m}.7Z`) }));
    if (!files[0].name) throw new Error(`no moves of ${m} among CAGED's files`);
    await download(files.filter((f) => f.name).map((f) => ({ path: `${root}/${m.slice(0, 4)}/${m}/${f.name}`, size: there.get(f.name!)! })), async (path, body) => {
      const kind = files.find((f) => path.endsWith("/" + f.name))!.kind;
      await Bun.write(`${dir}/${m}${kind}.7z`, body);
      await un7z(`${dir}/${m}${kind}.7z`, `${dir}/${m}${kind}.csv`);
      await rm(`${dir}/${m}${kind}.7z`);
    });
    for (const f of files) if (!f.name) await Bun.write(`${dir}/${m}${f.kind}.csv`, (await Bun.file(`${dir}/${m}MOV.csv`).slice(0, 4096).text()).split("\n")[0] + "\n");
  }
  await Bun.write(`${dir}/codes.xlsx`, await curl(`${root}/Layout%20N%E3o-identificado%20Novo%20Caged%20Movimenta%E7%E3o.xlsx`));
  return { params: { dir, months: wanted.join(",") }, clean: [dir] };
}
