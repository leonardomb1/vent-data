/** NOAA's hourly readings of a year, a Parquet file a station (12,600 files, 5 GB),
 * shared out in eight folders so that each fits in memory:
 * this year's, or WEATHER_YEAR's. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const base = "https://noaa-ghcnh-pds.s3.amazonaws.com/";
  const year = process.env.WEATHER_YEAR ?? String(new Date(Date.now() - 5 * 86_400_000).getUTCFullYear());
  const dir = `/tmp/vent_data_weather_stations_${process.pid}`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(120_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return await r.arrayBuffer();
      } catch (e) {
        if (tries === 5) throw e;
        await Bun.sleep(tries * 2000);
      }
    }
  };
  const keys: string[] = [];
  for (let token = ""; ; ) {
    const page = new TextDecoder().decode(await get(`${base}?list-type=2&prefix=hourly/access/by-year/${year}/parquet/${token && `&continuation-token=${encodeURIComponent(token)}`}`));
    for (const m of page.matchAll(/<Key>([^<]+\.parquet)</g)) keys.push(m[1]);
    const next = /<NextContinuationToken>([^<]+)/.exec(page);
    if (!next) break;
    token = next[1];
  }
  if (keys.length < 5000) throw new Error(`${keys.length} stations for ${year}, thousands more expected: NOAA's folders changed`);
  let i = 0;
  await Promise.all(Array.from({ length: 24 }, async () => {
    while (i < keys.length) {
      const n = i++;
      await Bun.write(`${dir}/readings/${n % 8}/${keys[n].split("/").pop()}`, await get(base + keys[n]));
    }
  }));
  await Bun.write(`${dir}/stations.csv`, await get("https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/doc/ghcnh-station-list.csv"));
  return { params: { dir, year }, clean: [dir] };
}
