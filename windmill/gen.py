"""Writes the Windmill job scripts f/data/<job>.ts from ../pipelines/<pipeline>.sql:
each embeds its pipeline's SQL and hands it to f/data/basalt's runPipeline with
the job's parameters. jobs.json lists the jobs, their schedules and arguments. A
job with `fetch` first runs prepare() of fetch/<fetch>.ts, which downloads a file
and answers the pipeline's parameters and what to delete after the run (run.sh
runs the same step by hand). A fetch file whose first line is `// with lib/<x>.ts`
has that file, which others share and may start the same way, put in its place.
Run it after changing a pipeline, then redeploy the scripts it rewrote. Run with
python3 -I from anywhere."""

import json
import pathlib

here = pathlib.Path(__file__).resolve().parent
pipelines = here.parent / "pipelines"

for job in json.loads((here / "jobs.json").read_text()):
    sql = (pipelines / f"{job['pipeline']}.sql").read_text()
    params = job.get("params", [])
    sig = ", ".join(f"{p['name']}: {p['type']} = {json.dumps(p['default'])}" for p in params)
    args = "{ " + ", ".join(p["name"] for p in params) + " }" if params else "{}"
    flags = ", " + json.dumps(job["basalt_flags"]) if job.get("basalt_flags") else ""
    fetch = (here / "fetch" / f"{job['fetch']}.ts").read_text() if job.get("fetch") else ""
    while fetch.startswith("// with "):
        lib, fetch = fetch.removeprefix("// with ").split("\n", 1)
        fetch = (here / "fetch" / lib).read_text() + fetch
    body = f'  return await runPipeline("{job["pipeline"]}", SQL, {args}{flags});\n'
    if fetch:
        body = (
            "  const got = await prepare();\n"
            "  try {\n"
            f'    return await runPipeline("{job["pipeline"]}", SQL, got.params{flags});\n'
            "  } finally {\n"
            "    for (const f of got.clean) await rm(f, { recursive: true, force: true });\n"
            "  }\n"
        )
    text = (
        f"// f/data/{job['job']}: {job['summary']}\n"
        f"// The SQL is a copy of ~/remote/vent-data/pipelines/{job['pipeline']}.sql; change it there, run windmill/gen.py and redeploy.\n"
        'import { runPipeline } from "/f/data/basalt.ts";\n'
        + ('import { rm } from "node:fs/promises";\n\n' + fetch if fetch else "") + "\n"
        f"const SQL = {json.dumps(sql, ensure_ascii=False)};\n\n"
        f"export async function main({sig}) {{\n"
        f"{body}"
        "}\n"
    )
    out = here / "jobs" / f"{job['job']}.ts"
    out.parent.mkdir(exist_ok=True)
    old = out.read_text() if out.exists() else None
    if old != text:
        out.write_text(text)
        print(("rewrote " if old is not None else "wrote ") + out.name)
