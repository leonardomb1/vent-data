/** The import tariffs in force in Brazil, the spreadsheet Gecex keeps up to date and
 * whose link carries the day, and in the US, the Harmonized Tariff Schedule from the
 * US International Trade Commission, made one line a code: a code of 10 digits
 * takes the rate of the 8-digit line above it, and every code its full name. Its
 * server only answers clients it knows, curl among them. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_import_tariffs_${process.pid}`;
  const page = "https://www.gov.br/mdic/pt-br/assuntos/camex/se-camex/strat/tarifas/vigentes";
  const ua = { headers: { "User-Agent": "Mozilla/5.0" } };
  const link = /href="([^"]+anexos-i-a-[^"]*272[^"]*\.xlsx)"/i.exec(await (await fetch(page, ua)).text())?.[1];
  if (!link) throw new Error(`no spreadsheet of the annexes of Resolução Gecex 272 on ${page}: the page changed`);
  const sheet = await fetch(link, ua);
  if (!sheet.ok) throw new Error(`HTTP ${sheet.status} from ${link}`);
  await Bun.write(`${dir}/brazil.xlsx`, sheet);

  type Line = { htsno: string; indent: string; description: string; units: string[] | null; general: string; special: string; other: string };
  const curl = Bun.spawnSync(["curl", "-fsS", "--retry", "3", "-m", "300", "https://hts.usitc.gov/reststop/exportList?from=0101&to=9999&format=JSON&styles=false"]);
  if (curl.exitCode !== 0) throw new Error(`the USITC's tariff schedule: ${curl.stderr}`);
  const lines = JSON.parse(curl.stdout.toString()) as Line[];
  if (lines.length < 30_000) throw new Error(`${lines.length} lines in the USITC's tariff schedule, 35,000 expected`);
  const clean = (s: unknown) => String(s ?? "").replace(/<[^>]+>/g, "").replace(/[\t\r\n"]+/g, " ").replace(/ +/g, " ").trim();
  const out = ["code\tdigits\tname\tunits\tgeneral\tspecial\tother"], path: { name: string; general: string; special: string; other: string }[] = [];
  for (const l of lines) {
    const level = Number(l.indent) || 0;
    path.length = level;
    const above = path.findLast(Boolean);
    path[level] = { name: clean(l.description), general: clean(l.general) || above?.general || "", special: clean(l.special) || above?.special || "", other: clean(l.other) || above?.other || "" };
    if (!l.htsno) continue;
    const code = l.htsno.replaceAll(".", ""), here = path[level];
    out.push([code, code.length, path.filter(Boolean).map((p) => p.name.replace(/:$/, "")).join(" > "), clean((l.units ?? []).join(", ")), here.general, here.special, here.other].join("\t"));
  }
  await Bun.write(`${dir}/us.csv`, out.join("\n") + "\n");
  return { params: { dir }, clean: [dir] };
}
