/** The US Treasury's daily yields, debt and monthly budget, each as one CSV. The
 * yield files' columns change over the years, so they are turned to one line a
 * maturity: this year and the last, or every year from YIELDS_FROM (1990 on). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_us_treasury_${process.pid}`;
  const get = async (url: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(url, { signal: AbortSignal.timeout(60_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status} from ${url}`);
        return r;
      } catch (e) {
        if (tries === 4) throw e;
        await Bun.sleep(tries * 3000);
      }
    }
  };
  const now = new Date().getUTCFullYear();
  const yields = ["date,maturity,months,pct"];
  for (let y = Number(process.env.YIELDS_FROM ?? now - 1); y <= now; y++) {
    const text = await (await get(`https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/${y}/all?type=daily_treasury_yield_curve&_format=csv`)).text();
    const [head, ...rows] = text.trim().split(/\r?\n/).map((l) => l.replaceAll('"', "").split(","));
    if (head?.[0] !== "Date") { if (y === now) continue; throw new Error(`no yields for ${y}: the Treasury's page changed`); }
    const terms = head.map((h) => /^([\d.]+) (Mo|Month|Yr)$/.exec(h));
    terms.forEach((t, i) => { if (i && !t) throw new Error(`unknown maturity "${head[i]}" in ${y}`); });
    for (const r of rows) {
      const [m, d, yy] = r[0].split("/");
      terms.forEach((t, i) => {
        if (!t || !r[i] || r[i] === "N/A") return;
        const months = Number(t[1]) * (t[2] === "Yr" ? 12 : 1);
        yields.push(`${yy}-${m}-${d},${months < 12 ? `${t[1]} month` : `${t[1]} year`},${months},${r[i]}`);
      });
    }
  }
  await Bun.write(`${dir}/yields.csv`, yields.join("\n") + "\n");
  const api = async (path: string, fields: string[], to: string) => {
    const out = [fields.join(";")];
    for (let page = 1, pages = 1; page <= pages; page++) {
      const j = await (await get(`https://api.fiscaldata.treasury.gov/services/api/fiscal_service/${path}?sort=record_date,src_line_nbr&page[size]=10000&page[number]=${page}`)).json();
      pages = j.meta["total-pages"];
      for (const d of j.data) out.push(fields.map((f) => (d[f] === "null" || d[f] == null ? "" : String(d[f]).replaceAll(";", ","))).join(";"));
      if (page === pages && out.length - 1 !== j.meta["total-count"]) throw new Error(`${path}: ${out.length - 1} lines of ${j.meta["total-count"]}`);
    }
    await Bun.write(`${dir}/${to}.csv`, out.join("\n") + "\n");
  };
  await api("v2/accounting/od/debt_to_penny", ["record_date", "debt_held_public_amt", "intragov_hold_amt", "tot_pub_debt_out_amt"], "debt");
  await api("v1/accounting/mts/mts_table_9", ["record_date", "record_type_cd", "data_type_cd", "sequence_number_cd", "classification_desc", "current_month_rcpt_outly_amt", "current_fytd_rcpt_outly_amt", "record_fiscal_year"], "budget");
  return { params: { dir }, clean: [dir] };
}
