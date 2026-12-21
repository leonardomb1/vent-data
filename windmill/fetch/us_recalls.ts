/** openFDA's three files of recalls, whole and one by one: its server answers
 * "busy" to a file read in parts. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_recalls_${process.pid}`;
  for (const kind of ["food", "drug", "device"]) {
    const list = (await (await fetch("https://api.fda.gov/download.json")).json()).results[kind].enforcement.partitions as { file: string }[];
    if (list.length !== 1) throw new Error(`openFDA now splits ${kind} recalls in ${list.length} files: read them all`);
    for (let tries = 1; ; tries++) {
      const r = await fetch(list[0].file, { signal: AbortSignal.timeout(300_000) });
      if (r.ok) { await Bun.write(`${dir}/${kind}.zip`, await r.arrayBuffer()); break; }
      if (tries === 4) throw new Error(`HTTP ${r.status} from ${list[0].file}`);
      await Bun.sleep(tries * 10_000);
    }
  }
  return { params: { dir }, clean: [dir] };
}
