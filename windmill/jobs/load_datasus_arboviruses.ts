// f/data/load_datasus_arboviruses: DATASUS: dengue, chikungunya and Zika by city, the last two years.
// The SQL is a copy of ~/remote/vent-data/pipelines/datasus_arboviruses.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Files of a government FTP server that drops connections, or gives each little: a
 * file comes in parts of 4 MB, FTP_LINES at a time (5), each tried again until whole.
 * Paths are under SERVER, which the file that uses this declares. */
const curl = async (path: string, args: string[] = []) => {
  for (let tries = 1; ; tries++) {
    const p = Bun.spawn(["curl", "-sS", "--connect-timeout", "10", "--speed-time", "30", "--speed-limit", "1000", ...args, SERVER + path], { stdout: "pipe", stderr: "pipe" });
    const [body, said, code] = await Promise.all([new Response(p.stdout).arrayBuffer(), new Response(p.stderr).text(), p.exited]);
    if (code === 0 && body.byteLength) return Buffer.from(body);
    if (tries === 60) throw new Error(`${SERVER}${path}: ${said.trim() || "an empty answer"}`);
    await Bun.sleep(1000 + Math.random() * 2000);
  }
};
/** What a folder holds, each file's size by its name. */
const listed = async (folder: string) =>
  new Map((await curl(folder + "/")).toString("latin1").split(/\r?\n/).map((l) => l.match(/^\S+\s+\S+\s+(\d+)\s+(.+)$/)).filter((m) => m !== null).map((m) => [m[2], Number(m[1])] as [string, number]));
/** One download of many files: each handed over whole, in no order. */
const download = async (files: { path: string; size: number }[], each: (path: string, body: Buffer) => Promise<void>) => {
  const PART = 4 << 20;
  const parts = files.flatMap((f) => {
    const body = Buffer.alloc(f.size), state = { left: Math.ceil(f.size / PART) };
    return Array.from({ length: state.left }, (_, i) => ({ f, body, state, from: i * PART, to: Math.min(f.size, (i + 1) * PART) }));
  });
  const line = async () => {
    for (let p = parts.shift(); p; p = parts.shift()) {
      for (let tries = 1; ; tries++) {
        const got = await curl(p.f.path, ["-r", `${p.from}-${p.to - 1}`]);
        if (got.length === p.to - p.from) { got.copy(p.body, p.from); break; }
        if (tries === 10) throw new Error(`${SERVER}${p.f.path}: ${got.length} bytes of ${p.to - p.from}`);
      }
      if (--p.state.left === 0) await each(p.f.path, p.body);
    }
  };
  await Promise.all(Array.from({ length: Number(process.env.FTP_LINES ?? 5) }, line));
};
const SERVER = "ftp://ftp.datasus.gov.br/dissemin/publicos/";
/** The records of a DATASUS .dbc file: a DBF whose records are packed with
 * PKWARE's implode, after its plain header and a 4-byte checksum. */
const undbc = (file: Buffer) => {
  const head = file.readUInt16LE(8), size = file.readUInt16LE(10), count = file.readUInt32LE(4);
  const out = new Uint8Array(count * size + 1);
  const LIT = [11,124,8,7,28,7,188,13,76,4,10,8,12,10,12,10,8,23,8,9,7,6,7,8,7,6,55,8,23,24,12,11,7,9,11,12,6,7,22,5,7,24,6,11,9,6,7,22,7,11,38,7,9,8,25,11,8,11,9,12,8,12,5,38,5,38,5,11,7,5,6,21,6,10,53,8,7,24,10,27,44,253,253,253,252,252,252,13,12,45,12,45,12,61,12,45,44,173];
  const table = (rep: number[]) => {
    const len: number[] = [];
    for (const r of rep) for (let i = 0; i <= r >> 4; i++) len.push(r & 15);
    const n = new Array(16).fill(0), at = new Array(16).fill(0), sym = new Array(len.length);
    for (const l of len) n[l]++;
    for (let i = 1; i < 15; i++) at[i + 1] = at[i] + n[i];
    len.forEach((l, s) => { if (l) sym[at[l]++] = s; });
    return { n, sym };
  };
  type Table = ReturnType<typeof table>;
  const lits = table(LIT), lens = table([2, 35, 36, 53, 38, 23]), dists = table([2, 20, 53, 230, 247, 151, 248]);
  const BASE = [3, 2, 4, 5, 6, 7, 8, 9, 10, 12, 16, 24, 40, 72, 136, 264], EXTRA = [0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8];
  let at = head + 4, buf = 0, have = 0, to = 0;
  const bits = (n: number) => {
    while (have < n) {
      if (at >= file.length) throw new Error("a .dbc file ends too early");
      buf |= file[at++] << have; have += 8;
    }
    const v = buf & ((1 << n) - 1); buf >>>= n; have -= n;
    return v;
  };
  const symbol = (t: Table) => {
    for (let len = 1, code = 0, first = 0, index = 0; len < 14; len++) {
      code |= bits(1) ^ 1;
      if (code < first + t.n[len]) return t.sym[index + code - first];
      index += t.n[len]; first = (first + t.n[len]) << 1; code <<= 1;
    }
    throw new Error("a .dbc file is damaged");
  };
  const coded = bits(8), dict = bits(8);
  if (coded > 1 || dict < 4 || dict > 6) throw new Error("not a .dbc file");
  for (;;) {
    if (!bits(1)) { out[to++] = coded ? symbol(lits) : bits(8); continue; }
    const s = symbol(lens), len = BASE[s] + bits(EXTRA[s]);
    if (len === 519) break;
    const low = len === 2 ? 2 : dict, d = (symbol(dists) << low) + bits(low) + 1;
    if (d > to || to + len > out.length) throw new Error("a .dbc file is damaged");
    for (let i = 0; i < len; i++, to++) out[to] = out[to - d];
  }
  if (to < count * size) throw new Error(`a .dbc file holds ${to} bytes of ${count * size}`);
  return { head: file.subarray(0, head), size, count, data: Buffer.from(out.buffer) };
};
/** The named columns of a DATASUS table as CSV, `;` between them; a column the
 * file lacks, as old years do, is empty. */
const columns = (file: Buffer, names: string[]) => {
  const packed = file.readUInt16LE(8) + file.readUInt32LE(4) * file.readUInt16LE(10) > file.length;
  const { head, size, count, data } = packed ? undbc(file) : { head: file, size: file.readUInt16LE(10), count: file.readUInt32LE(4), data: file.subarray(file.readUInt16LE(8)) };
  const at = new Map<string, [number, number]>();
  for (let i = 32, from = 1; head[i] !== 13; i += 32) {
    at.set(head.toString("latin1", i, i + 11).replace(/\0.*/s, ""), [from, (from += head[i + 16])]);
  }
  const cols = names.map((n) => at.get(n)), lines = [names.join(";")];
  for (let r = 0; r < count * size; r += size) {
    if (data[r] !== 42) lines.push(cols.map((c) => (c ? data.latin1Slice(r + c[0], r + c[1]).trim().replace(/[;"\r\n]/g, " ") : "")).join(";"));
  }
  return lines.join("\n") + "\n";
};
/** DATASUS's notifications (SINAN) of dengue, chikungunya and Zika, one national file
 * a year each: the last two years, as they are corrected, or those of DATASUS_YEARS
 * (`2010` or `2010..2015`, dengue from 2000 on). The newest are preliminary. Each
 * year is one CSV of the three. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_datasus_arboviruses_${process.pid}`;
  const files = new Map<string, { path: string; size: number; year: string; disease: string }>();
  for (const folder of ["SINAN/DADOS/PRELIM", "SINAN/DADOS/FINAIS"]) {
    for (const [name, size] of await listed(folder)) {
      const m = name.match(/^(DENG|CHIK|ZIKA)BR(\d\d)\.dbc$/i);
      if (m) files.set(m[1] + m[2], { path: `${folder}/${name}`, size, year: "20" + m[2], disease: { DENG: "dengue", CHIK: "chikungunya", ZIKA: "zika" }[m[1].toUpperCase()]! });
    }
  }
  const [first, last] = (process.env.DATASUS_YEARS ?? "").split("..");
  const years = [...new Set([...files.values()].map((f) => f.year))].sort().filter((y) => !first || (y >= first && y <= (last ?? first))).slice(first ? 0 : -2);
  const wanted = [...files.values()].filter((f) => years.includes(f.year));
  if (!wanted.some((f) => f.disease === "dengue")) throw new Error("no year of dengue: DATASUS moved its files");
  const names = ["DT_NOTIFIC", "ID_MN_RESI", "SG_UF", "CLASSI_FIN", "CON_CLASSI", "EVOLUCAO", "CON_EVOLUC"];
  await download(wanted, async (path, body) => {
    const f = wanted.find((w) => w.path === path)!;
    await Bun.write(`${dir}/${f.year}/${f.disease}.csv`, columns(body, names).replace(/^(?=.)/gm, `${f.disease};`).replace(f.disease, "DISEASE"));
  });
  return { params: { dir, years: years.join(",") }, clean: [dir] };
}

const SQL = "-- DATASUS: dengue since 2000, chikungunya and Zika since the mid 2010s, by the city\n-- the person lives in and the month the case was notified (SINAN), counted, never one\n-- by one: arbovirus_city, one serving file a year. `cases` are the probable ones, all\n-- but those ruled out; `deaths` those of the disease. The latest year is preliminary\n-- and still grows. The files are downloaded and unpacked first\n-- (windmill/fetch/datasus_arboviruses.ts). Brazilian federal open data.\n\n-- The folder of the prepared files and their years, comma-separated.\nPARAM dir STRING;\nPARAM years STRING;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/arbovirus_city/${y}.parquet' REPLACE AS\n  WITH a AS (\n    SELECT \"DISEASE\" AS disease, substr(\"DT_NOTIFIC\", 1, 6) AS ym,\n           CASE WHEN \"ID_MN_RESI\" LIKE '53%' THEN '530010' ELSE substr(\"ID_MN_RESI\", 1, 6) END AS city,\n           COALESCE(NULLIF(\"CLASSI_FIN\", ''), \"CON_CLASSI\", '') AS class, COALESCE(NULLIF(\"EVOLUCAO\", ''), \"CON_EVOLUC\", '') AS outcome\n    FROM (SELECT * FROM '${dir}/${y}/*.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n    WHERE \"DT_NOTIFIC\" LIKE $y || '%'\n  ),\n  n AS (\n    SELECT disease, ym, city, count(*) AS cases, count(CASE WHEN outcome = '2' THEN 1 END) AS deaths\n    FROM a WHERE NOT (disease = 'zika' AND class = '2') AND NOT (disease <> 'zika' AND class = '5')\n    GROUP BY disease, ym, city\n  )\n  SELECT CAST(substr(n.ym, 1, 4) || '-' || substr(n.ym, 5, 2) || '-01' AS DATE) AS month, n.disease, m.municipality_id, m.uf, n.cases, n.deaths, now() AS fetched_at\n  FROM n JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = n.city\n  ORDER BY disease, municipality_id, month;\nEND FOR;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("datasus_arboviruses", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
