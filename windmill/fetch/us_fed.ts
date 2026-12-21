/** The Federal Reserve Board's releases, a zip each, made on request. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_fed_${process.pid}`;
  for (const release of ["H15", "H10", "G17", "G19", "H6"]) {
    const url = `https://www.federalreserve.gov/datadownload/Output.aspx?rel=${release}&filetype=zip`;
    const r = await fetch(url, { signal: AbortSignal.timeout(180_000) });
    const body = new Uint8Array(await r.arrayBuffer());
    if (!r.ok || body[0] !== 0x50 || body[1] !== 0x4b) throw new Error(`HTTP ${r.status} and no zip from ${url}: the Board was to withdraw these files on 2027-03-31`);
    await Bun.write(`${dir}/${release}.zip`, body);
  }
  return { params: { dir }, clean: [dir] };
}
