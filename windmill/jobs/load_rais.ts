// f/data/load_rais: Labour ministry: formal jobs by city and activity, the last year.
// The SQL is a copy of ~/remote/vent-data/pipelines/rais.sql; change it there, run windmill/gen.py and redeploy.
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
const SERVER = "ftp://ftp.mtps.gov.br/pdet/microdados/";
/** Unpacks the one file of a 7z archive (LZMA or LZMA2), checking its sum. Python
 * does it, whose own library has the method and Bun's doesn't. */
const UN7Z = String.raw`
import io, lzma, struct, sys, zlib

def number(f):
    first = f.read(1)[0]; mask = 0x80; value = 0
    for i in range(8):
        if not first & mask:
            return value | (first & (mask - 1)) << (8 * i)
        value |= f.read(1)[0] << (8 * i); mask >>= 1
    return value

def digests(f, n):
    some = [True] * n
    if not f.read(1)[0]:
        bits = f.read((n + 7) // 8); some = [bool(bits[i // 8] & 0x80 >> i % 8) for i in range(n)]
    return [struct.unpack("<I", f.read(4))[0] if s else None for s in some]

def streams(f):
    at = 0; packed = []; coder = None; size = None; crc = None
    while (kind := number(f)) != 0:
        if kind == 6:
            at = number(f); n = number(f)
            while (k := number(f)) != 0:
                if k == 9: packed = [number(f) for _ in range(n)]
                elif k == 10: digests(f, n)
        elif kind == 7:
            while (k := number(f)) != 0:
                if k == 11:
                    if number(f) != 1 or f.read(1)[0] or number(f) != 1: sys.exit("a 7z of more than one file or method")
                    flag = f.read(1)[0]; name = f.read(flag & 15)
                    if flag & 16: sys.exit("a 7z method of many streams")
                    coder = (name, f.read(number(f)) if flag & 32 else b"")
                elif k == 12: size = number(f)
                elif k == 10: crc = digests(f, 1)[0]
        elif kind == 8:
            while (k := number(f)) != 0:
                if k == 13:
                    if number(f) != 1: sys.exit("a 7z of more than one file")
                elif k == 10: crc = digests(f, 1)[0]
            break
    return at, packed[0], coder, size, crc

def unpack(f, info, write):
    at, packed, (name, props), size, crc = info
    if name == b"\x03\x01\x01":
        d = props[0]; how = {"id": lzma.FILTER_LZMA1, "lc": d % 9, "lp": d // 9 % 5, "pb": d // 45, "dict_size": max(4096, struct.unpack("<I", props[1:5])[0])}
    elif name == b"\x21":
        b = props[0]; how = {"id": lzma.FILTER_LZMA2, "dict_size": 0xFFFFFFFF if b == 40 else (2 | b & 1) << (b // 2 + 11)}
    else: sys.exit(f"7z method {name.hex()} is not read")
    codec = lzma.LZMADecompressor(lzma.FORMAT_RAW, filters=[how]); f.seek(32 + at); done = 0; sum_ = 0
    while done < size:
        got = b"" if not packed else f.read(min(1 << 20, packed)); packed -= len(got)
        out = codec.decompress(got)[: size - done]
        if not got and not out: sys.exit("a 7z archive cut short")
        done += len(out); sum_ = zlib.crc32(out, sum_); write(out)
    if crc is not None and crc != sum_: sys.exit("a damaged 7z archive")

with open(sys.argv[1], "rb") as f, open(sys.argv[2], "wb") as to:
    head = f.read(32)
    if head[:6] != b"7z\xbc\xaf\x27\x1c": sys.exit("not a 7z archive")
    at, size = struct.unpack("<QQ", head[12:28]); f.seek(32 + at); h = io.BytesIO(f.read(size))
    kind = number(h)
    while kind == 23:
        out = io.BytesIO(); unpack(f, streams(h), out.write); h = io.BytesIO(out.getvalue()); kind = number(h)
    if kind != 1 or number(h) != 4: sys.exit("a 7z header not understood")
    unpack(f, streams(h), to.write)
`;
const un7z = async (archive: string, to: string) => {
  const p = Bun.spawn(["python3", "-I", "-c", UN7Z, archive, to], { stdout: "ignore", stderr: "pipe" });
  const [said, code] = await Promise.all([new Response(p.stderr).text(), p.exited]);
  if (code !== 0) throw new Error(`${archive}: ${said.trim().split("\n").at(-1)}`);
};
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

const SQL = "-- How many formal jobs there are in each Brazilian city, by activity, on 31 December\n-- of each year since 2006: the yearly census every employer answers (RAIS), civil\n-- servants included, counted, never one by one:\n--   jobs_stock/<year>    by city and activity (CNAE, 7 digits)\n--   jobs_stock_city      by city and section of the economy, all years\n-- `employers` have at least one job that day; `statutory_jobs` are civil servants\n-- under their own statute and `government_jobs` all those of public bodies. Jobs are\n-- counted where the employer's branch is, which for a state government is often its\n-- capital. The way employers declare changed as they moved to eSocial, all of them by\n-- 2022, so a jump about then may be the count and not the jobs. In 2006 to 2008 one or\n-- two jobs in a hundred have no activity stated. The files are\n-- downloaded and counted first (windmill/fetch/rais.ts). Brazilian federal open data.\n\n-- The folder of the prepared files and their years, comma-separated.\nPARAM dir STRING;\nPARAM years STRING;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (year)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/jobs_stock/${year}.parquet' REPLACE AS\n  WITH sections (first_division, last_division, section, sector) AS (\n    VALUES (1, 3, 'A', 'Farming, forestry and fishing'), (5, 9, 'B', 'Mining'), (10, 33, 'C', 'Manufacturing'), (35, 35, 'D', 'Electricity and gas'), (36, 39, 'E', 'Water, sewage and waste'),\n           (41, 43, 'F', 'Construction'), (45, 47, 'G', 'Trade and vehicle repair'), (49, 53, 'H', 'Transport, storage and mail'), (55, 56, 'I', 'Hotels and restaurants'),\n           (58, 63, 'J', 'Information and communication'), (64, 66, 'K', 'Finance and insurance'), (68, 68, 'L', 'Real estate'), (69, 75, 'M', 'Professional and technical services'),\n           (77, 82, 'N', 'Administrative and support services'), (84, 84, 'O', 'Government'), (85, 85, 'P', 'Education'), (86, 88, 'Q', 'Health and social care'),\n           (90, 93, 'R', 'Arts, culture and sport'), (94, 96, 'S', 'Other services'), (97, 97, 'T', 'Household work'), (99, 99, 'U', 'International bodies')\n  ),\n  divisions AS (SELECT lpad(CAST(d.range AS VARCHAR), 2, '0') AS division, s.section, s.sector FROM RANGE(1, 100) d JOIN sections s ON d.range BETWEEN s.first_division AND s.last_division),\n  names AS (SELECT lpad(CAST(\"Código\" AS VARCHAR), 7, '0') AS code, \"Descrição\" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'subclasse')) x),\n  g AS (\n    SELECT CASE WHEN city LIKE '53%' THEN '530010' ELSE city END AS city, activity, sum(CAST(employers AS BIGINT)) AS employers, sum(CAST(jobs AS BIGINT)) AS jobs, sum(CAST(statutory AS BIGINT)) AS statutory_jobs,\n           sum(CASE WHEN employer_kind = 'government' THEN CAST(jobs AS BIGINT) ELSE 0 END) AS government_jobs\n    FROM (SELECT * FROM '${dir}/${year}.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n    GROUP BY CASE WHEN city LIKE '53%' THEN '530010' ELSE city END, activity\n  )\n  SELECT CAST($year AS INT) AS year, m.municipality_id, m.municipality, m.uf, coalesce(d.section, 'Z') AS section, coalesce(d.sector, 'Not stated') AS sector, CASE WHEN g.activity NOT LIKE '%-1' THEN g.activity END AS activity_code, n.name AS activity,\n         g.employers, g.jobs, g.statutory_jobs, g.government_jobs, now() AS fetched_at\n  FROM g LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = g.city\n  LEFT JOIN divisions d ON d.division = substr(g.activity, 1, 2) LEFT JOIN names n ON n.code = g.activity\n  ORDER BY municipality_id, activity_code;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/jobs_stock_city.parquet' REPLACE AS\nSELECT year, municipality_id, municipality, uf, section, sector, sum(employers) AS employers, sum(jobs) AS jobs, sum(statutory_jobs) AS statutory_jobs, sum(government_jobs) AS government_jobs, max(fetched_at) AS fetched_at\nFROM 's3://vent-data/serve/jobs_stock/'\nGROUP BY year, municipality_id, municipality, uf, section, sector\nORDER BY municipality_id, section, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("rais", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
