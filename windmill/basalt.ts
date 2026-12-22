// Windmill lib for the vent-data pipelines: each f/data/<job> script hands its SQL here.
//
//   import { runPipeline } from "/f/data/basalt.ts";
//   export async function main(days = 20) { return await runPipeline("bcb_sgs", SQL, { days }); }
//
// basalt is not taken from /opt/basalt: a pinned release is fetched into the worker's
// persistent cache once and checked against the release's sha256, so the host keeps a
// single basalt binary and every job runs the same, known build. The R2 writer's keys
// come from Windmill secrets into the environment basalt reads (AWS_*), never argv.
// Each job's SQL is a copy of ~/remote/vent-data/pipelines/<name>.sql, runnable by hand
// with that repo's run.sh, and written into the job by windmill/gen.py. The summary's loads_failed counts the loads a FOR EACH
// ... ON ERROR CONTINUE skipped: the job succeeds, the number says what was lost.
import * as wmill from "windmill-client";
import { createHash } from "node:crypto";
import { chmod, mkdir, rename, stat, writeFile, rm } from "node:fs/promises";

const VERSION = "v0.19.4";
const SHA256 = "a1818eee5667305e7a6bc754b533dc667648fbf21733050360d19e97f14d7fe6";
const DIR = `/tmp/windmill/cache/basalt/${VERSION}`;
const R2_ENDPOINT = "https://b901efb351651d45aab5fd7cd56fb105.r2.cloudflarestorage.com";

/** A run that failed for a while only is run again, up to RUNS times in all: one
 * basalt ends with TRANSIENT (a connection lost, even part way through a file, a
 * busy server, a file replaced as it was read), and one that could not connect to
 * a source, as some government sites fail a TLS handshake now and then. So is one whose
 * commit to a Delta table lost to another job's, as a merge and the daily upkeep
 * may meet; basalt then commits nothing. Every pipeline merges or replaces, so a
 * second run repeats no row. */
const RUNS = 5;
const TRANSIENT = 75;
const NOT_REACHED = /TlsInitializationFailed|ConnectionRefused|ConnectionResetByPeer|ConnectionTimedOut|UnknownHostName|TemporaryNameServerFailure/;
const LOST_COMMIT = /could not commit to Delta table .*(committed concurrently|created the table first|lost the race)/;

export type Metrics = {
  rows_read: number;
  rows_written: number;
  elapsed_ms: number;
  loads: number;
  loads_failed: number;
};

/** The pinned basalt, fetched and checked once per worker cache. */
async function basalt(): Promise<string> {
  const bin = `${DIR}/basalt`;
  try {
    await stat(bin);
    return bin;
  } catch {}
  await mkdir(DIR, { recursive: true });
  const r = await fetch(`https://github.com/leonardomb1/basalt/releases/download/${VERSION}/basalt-x86_64-linux`);
  if (!r.ok) throw new Error(`basalt ${VERSION} download: HTTP ${r.status}`);
  const buf = Buffer.from(await r.arrayBuffer());
  const got = createHash("sha256").update(buf).digest("hex");
  if (got !== SHA256) throw new Error(`basalt ${VERSION} sha256 is ${got}, expected ${SHA256}`);
  const tmp = `${bin}.${process.pid}.tmp`;
  await writeFile(tmp, buf);
  await chmod(tmp, 0o755);
  await rename(tmp, bin);
  return bin;
}

async function spawn(bin: string, args: string[], env: Record<string, string>) {
  const p = Bun.spawn([bin, ...args], { env: { ...process.env, ...env }, stdout: "pipe", stderr: "pipe" });
  const [stdout, stderr, code] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text(), p.exited]);
  return { stdout, stderr, code };
}

/** The run_complete line basalt writes last on stderr under --log-format json. */
function metricsFrom(stderr: string): Metrics | null {
  const lines = stderr.trimEnd().split("\n");
  for (let i = lines.length - 1; i >= 0; i--) {
    const line = lines[i].trim();
    if (!line.startsWith("{")) continue;
    try {
      const o = JSON.parse(line);
      if (o.event === "run_complete") {
        return {
          rows_read: o.rows_read ?? 0,
          rows_written: o.rows_written ?? 0,
          elapsed_ms: o.elapsed_ms ?? 0,
          loads: o.loads ?? 0,
          loads_failed: o.loads_failed ?? 0,
        };
      }
    } catch {}
  }
  return null;
}

function firstError(stderr: string): string {
  for (const line of stderr.split("\n")) {
    const t = line.trim();
    if (!t) continue;
    if (t.startsWith("{")) {
      try {
        const o = JSON.parse(t);
        if (o.level === "error" || o.event === "error") return o.msg ?? o.message ?? t;
      } catch {}
      continue;
    }
    return t;
  }
  return stderr.trim().split("\n").slice(-1)[0] ?? "no diagnostic";
}

/** Checks and runs one pipeline, with `flags` (such as --op-memory) on its run;
 * throws with basalt's own message on any failure. */
export async function runPipeline(name: string, sql: string, params: Record<string, string | number> = {}, flags: string[] = []): Promise<Metrics & { name: string }> {
  const bin = await basalt();
  const env = {
    AWS_ACCESS_KEY_ID: await wmill.getVariable("f/data/r2_key_id"),
    AWS_SECRET_ACCESS_KEY: await wmill.getVariable("f/data/r2_secret"),
    AWS_REGION: "auto",
    AWS_ENDPOINT_URL: R2_ENDPOINT,
  };
  const file = `/tmp/vent_data_${name}_${process.pid}.sql`;
  await writeFile(file, sql);
  try {
    const p: string[] = [];
    for (const [k, v] of Object.entries(params)) p.push("-p", `${k}=${v}`);
    const c = await spawn(bin, ["check", file, ...p], env);
    if (c.code !== 0) throw new Error(`basalt check ${name} (exit ${c.code}): ${firstError(c.stderr)}`);
    let r = await spawn(bin, ["run", file, ...p, ...flags, "--log-format", "json"], env);
    for (let again = 1; r.code !== 0 && again < RUNS; again++) {
      const why = firstError(r.stderr);
      if (r.code !== TRANSIENT && !NOT_REACHED.test(why) && !LOST_COMMIT.test(why)) break;
      console.log(`run ${again} ${LOST_COMMIT.test(why) ? "lost its commit to another job" : "failed on its source or connection"}, trying again: ${why.slice(0, 300)}`);
      await Bun.sleep(5000 * again);
      r = await spawn(bin, ["run", file, ...p, ...flags, "--log-format", "json"], env);
    }
    if (r.code !== 0) throw new Error(`basalt run ${name} (exit ${r.code}): ${firstError(r.stderr)}`);
    const m = metricsFrom(r.stderr);
    if (!m) throw new Error(`basalt run ${name} wrote no run_complete summary`);
    return { name, ...m };
  } finally {
    await rm(file, { force: true });
  }
}
