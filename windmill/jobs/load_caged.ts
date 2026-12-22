// f/data/load_caged: Labour ministry: formal hires and dismissals by city, activity and occupation, the last two months.
// The SQL is a copy of ~/remote/vent-data/pipelines/caged.sql; change it there, run windmill/gen.py and redeploy.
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

const SQL = "-- Formal jobs in Brazil month by month since 2020: hires and dismissals that\n-- employers declare to the labour ministry (Novo CAGED), counted, never one by one:\n--   jobs_city         by city and section of the economy\n--   jobs_activity     by state and activity (CNAE, 7 digits)\n--   jobs_occupation   by state and occupation (CBO, 6 digits)\n-- `balance` is hires less dismissals: the change in jobs, not how many there are.\n-- `hire_pay_brl` is the average monthly pay of those hired, in reais of the month,\n-- over `paid_hires`: as the ministry does, it leaves out on-call work and pay under\n-- 0.3 or over 150 minimum wages. Each month also brings moves of earlier months,\n-- declared late or struck out, so a month settles over the year after it; the\n-- counts here follow the date of the move with every correction so far. A few\n-- moves name no city, or no state either: their rows have none. Civil servants and\n-- informal work are not in CAGED. The files are downloaded and unpacked\n-- first (windmill/fetch/caged.ts). Brazilian federal open data.\n\n-- The folder of the prepared files and their months, comma-separated.\nPARAM dir STRING;\nPARAM months STRING;\n\nFOR EACH ROW OF (SELECT m FROM (SELECT $months AS all_months FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_months, ',')) AS m) AS (ym)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/caged/${ym}.parquet' REPLACE AS\n  WITH wages (year, wage) AS (VALUES ('2020', 1045.0), ('2021', 1100.0), ('2022', 1212.0), ('2023', 1320.0), ('2024', 1412.0), ('2025', 1518.0), ('2026', 1621.0)),\n  a AS (\n    SELECT 1 AS way, \"competênciamov\" AS month, \"uf\" AS state, \"município\" AS city, \"seção\" AS section, \"subclasse\" AS activity, \"cbo2002ocupação\" AS occupation, \"saldomovimentação\" AS move, \"indtrabintermitente\" AS on_call, \"salário\" AS pay\n    FROM (SELECT * FROM '${dir}/${ym}MOV.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n    UNION ALL\n    SELECT 1, \"competênciamov\", \"uf\", \"município\", \"seção\", \"subclasse\", \"cbo2002ocupação\", \"saldomovimentação\", \"indtrabintermitente\", \"salário\"\n    FROM (SELECT * FROM '${dir}/${ym}FOR.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n    UNION ALL\n    SELECT -1, \"competênciamov\", \"uf\", \"município\", \"seção\", \"subclasse\", \"cbo2002ocupação\", \"saldomovimentação\", \"indtrabintermitente\", \"salário\"\n    FROM (SELECT * FROM '${dir}/${ym}EXC.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f\n  ),\n  p AS (\n    SELECT a.way, a.month, a.state, a.city, a.section, a.activity, a.occupation, a.move, try_cast(replace(a.pay, ',', '.') AS DOUBLE) AS pay, a.on_call, w.wage\n    FROM a LEFT JOIN wages w ON w.year = CASE WHEN substr(a.month, 1, 4) > '2026' THEN '2026' ELSE substr(a.month, 1, 4) END\n  )\n  SELECT $ym AS declared, month, state, city, section, activity, occupation,\n         sum(CASE WHEN move = '1' THEN way ELSE 0 END) AS hires, sum(CASE WHEN move = '-1' THEN way ELSE 0 END) AS dismissals,\n         sum(CASE WHEN move = '1' AND on_call <> '1' AND pay BETWEEN 0.3 * wage AND 150 * wage THEN way ELSE 0 END) AS paid_hires,\n         sum(CASE WHEN move = '1' AND on_call <> '1' AND pay BETWEEN 0.3 * wage AND 150 * wage THEN way * pay ELSE 0 END) AS pay_total\n  FROM p\n  GROUP BY month, state, city, section, activity, occupation;\nEND FOR;\n\nLOAD INTO 's3://vent-data/serve/jobs_city.parquet' REPLACE AS\nWITH sections (section, sector) AS (\n  VALUES ('A', 'Farming, forestry and fishing'), ('B', 'Mining'), ('C', 'Manufacturing'), ('D', 'Electricity and gas'), ('E', 'Water, sewage and waste'), ('F', 'Construction'),\n         ('G', 'Trade and vehicle repair'), ('H', 'Transport, storage and mail'), ('I', 'Hotels and restaurants'), ('J', 'Information and communication'), ('K', 'Finance and insurance'),\n         ('L', 'Real estate'), ('M', 'Professional and technical services'), ('N', 'Administrative and support services'), ('O', 'Government'), ('P', 'Education'), ('Q', 'Health and social care'),\n         ('R', 'Arts, culture and sport'), ('S', 'Other services'), ('T', 'Household work'), ('U', 'International bodies'), ('Z', 'Not stated')\n),\nstates AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),\ng AS (\n  SELECT month, state, city, section, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total\n  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, city, section\n)\nSELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, m.municipality_id, m.municipality, coalesce(m.uf, t.uf) AS uf, g.section, s.sector,\n       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at\nFROM g LEFT JOIN 's3://vent-data/serve/municipalities.parquet' m ON substr(CAST(m.municipality_id AS VARCHAR), 1, 6) = CASE WHEN g.city LIKE '53%' THEN '530010' ELSE g.city END\nLEFT JOIN sections s ON s.section = g.section LEFT JOIN states t ON t.code = g.state\nORDER BY municipality_id, section, month;\n\nLOAD INTO 's3://vent-data/serve/jobs_activity.parquet' REPLACE AS\nWITH states AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),\nnames AS (SELECT lpad(CAST(\"Código\" AS VARCHAR), 7, '0') AS code, \"Descrição\" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'subclasse')) x),\ng AS (\n  SELECT month, state, section, lpad(activity, 7, '0') AS activity, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total\n  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, section, lpad(activity, 7, '0')\n)\nSELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, s.uf, g.section, g.activity AS activity_code, n.name AS activity,\n       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at\nFROM g LEFT JOIN states s ON s.code = g.state LEFT JOIN names n ON n.code = g.activity\nORDER BY activity_code, uf, month;\n\nLOAD INTO 's3://vent-data/serve/jobs_occupation.parquet' REPLACE AS\nWITH states AS (SELECT substr(CAST(municipality_id AS VARCHAR), 1, 2) AS code, min(uf) AS uf FROM 's3://vent-data/serve/municipalities.parquet' GROUP BY substr(CAST(municipality_id AS VARCHAR), 1, 2)),\nnames AS (SELECT lpad(CAST(\"Código\" AS VARCHAR), 6, '0') AS code, \"Descrição\" AS name FROM (SELECT * FROM '${dir}/codes.xlsx' WITH (format = 'xlsx', sheet = 'cbo2002ocupação')) x),\ng AS (\n  SELECT month, state, lpad(occupation, 6, '0') AS occupation, sum(hires) AS hires, sum(dismissals) AS dismissals, sum(paid_hires) AS paid_hires, sum(pay_total) AS pay_total\n  FROM 's3://vent-data/lake/caged/' GROUP BY month, state, lpad(occupation, 6, '0')\n)\nSELECT make_date(CAST(substr(g.month, 1, 4) AS INT), CAST(substr(g.month, 5, 2) AS INT), 1) AS month, s.uf, g.occupation AS occupation_code, n.name AS occupation,\n       g.hires, g.dismissals, g.hires - g.dismissals AS balance, round(g.pay_total / NULLIF(g.paid_hires, 0), 2) AS hire_pay_brl, g.paid_hires, now() AS fetched_at\nFROM g LEFT JOIN states s ON s.code = g.state LEFT JOIN names n ON n.code = g.occupation\nORDER BY occupation_code, uf, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("caged", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
