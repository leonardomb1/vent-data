/** Jonathan McDowell's General Catalog of Artificial Space Objects (GCAT): launches,
 * objects, payloads, organizations and sites, as tab-separated files. Each of its
 * dates, vague ones too (`1957 Oct  4 1933`, `1944 Jan`, `1958 Q1`), gets a plain
 * one beside it, its first day, and the time of day. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_space_objects_${process.pid}`;
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const plain = (d: string) => {
    const m = d.match(/^(\d{4})(?: ([A-Z][a-z]{2})(?: +(\d{1,2})(?: (\d{2})(\d{2}))?)?)?/);
    if (!m) return ["", ""];
    const month = m[2] ? months.indexOf(m[2]) + 1 : 1;
    return [`${m[1]}-${String(month || 1).padStart(2, "0")}-${(m[3] ?? "1").padStart(2, "0")}`, m[4] ? `${m[4]}:${m[5]}` : ""];
  };
  const files: [string, string, number][] = [["launch/launch", "launches", 70000], ["cat/satcat", "objects", 60000], ["cat/satcat100k", "objects100k", 0], ["cat/psatcat", "payloads", 25000], ["cat/psatcat100k", "payloads100k", 0], ["tables/orgs", "orgs", 3000], ["tables/sites", "sites", 500]];
  for (const [path, to, least] of files) {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`https://planet4589.org/space/gcat/tsv/${path}.tsv`, { signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        const lines = (await r.text()).split("\n"), head = lines[0].replace(/^#/, "");
        const names = head.split("\t"), dates = names.flatMap((n, i) => (["Launch_Date", "LDate", "DDate"].includes(n) ? [i] : []));
        const rows = lines.slice(1).filter((l) => l && !l.startsWith("#")).map((l) => {
          const x = l.split("\t").map((v) => (v.trim() === "-" ? "" : v.trim().replaceAll('"', "'")));
          return [...x, ...dates.flatMap((i) => plain(x[i]))].join("\t");
        });
        if (!head.includes("\t") || rows.length < least) throw new Error(`${rows.length} rows, ${least} expected`);
        await Bun.write(`${dir}/${to}.tsv`, [[...names, ...dates.flatMap((i) => [`${names[i]}_day`, `${names[i]}_time`])].join("\t"), ...rows].join("\n") + "\n");
        break;
      } catch (e) {
        if (tries === 4) throw new Error(`GCAT ${path}: ${(e as Error).message}`);
        await Bun.sleep(tries * 10_000);
      }
    }
    await Bun.sleep(2000);
  }
  return { params: { dir }, clean: [dir] };
}
