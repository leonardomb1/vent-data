"""Writes the Windmill job scripts f/data/<job>.ts from ../pipelines/<pipeline>.sql:
each embeds its pipeline's SQL and hands it to f/data/basalt's runPipeline with
the job's parameters. jobs.json lists the jobs, their schedules and arguments.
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
    text = (
        f"// f/data/{job['job']}: {job['summary']}\n"
        f"// The SQL is a copy of ~/remote/vent-data/pipelines/{job['pipeline']}.sql; change it there, run windmill/gen.py and redeploy.\n"
        'import { runPipeline } from "/f/data/basalt.ts";\n\n'
        f"const SQL = {json.dumps(sql, ensure_ascii=False)};\n\n"
        f"export async function main({sig}) {{\n"
        f'  return await runPipeline("{job["pipeline"]}", SQL, {args}{flags});\n'
        "}\n"
    )
    out = here / "jobs" / f"{job['job']}.ts"
    out.parent.mkdir(exist_ok=True)
    old = out.read_text() if out.exists() else None
    if old != text:
        out.write_text(text)
        print(("rewrote " if old is not None else "wrote ") + out.name)
