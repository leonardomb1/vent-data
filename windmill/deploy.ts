// Run as a Windmill preview: deploys the bundle bundle.py wrote (served on the
// windmill_default network). A script whose code changed gets a new version on
// top of the deployed one, a new script is created, an unchanged one is left
// alone; a schedule that does not exist yet is created enabled, an existing one
// is left as it is.
import * as wmill from "windmill-client";

export async function main(url: string = "http://172.23.0.1:58321/bundle.json") {
  const workspace = wmill.getWorkspace();
  const bundle = await (await fetch(url)).json();
  const out: string[] = [];
  for (const s of bundle.scripts) {
    let old: any = null;
    try { old = await wmill.ScriptService.getScriptByPath({ workspace, path: s.path }); } catch {}
    if (old && old.content === s.content && old.summary === s.summary && (old.tag ?? null) === (s.tag ?? null)) { out.push(`${s.path}: unchanged`); continue; }
    const body = { ...s, deployment_message: "vent-data deploy", ...(old ? { parent_hash: old.hash } : {}) };
    try {
      const h = await wmill.ScriptService.createScript({ workspace, requestBody: body });
      out.push(`${s.path}: ${old ? "updated" : "created"} ${h}`);
    } catch (e) { out.push(`${s.path}: FAILED ${String(e).slice(0, 160)}`); }
  }
  for (const s of bundle.schedules) {
    const exists = await wmill.ScheduleService.existsSchedule({ workspace, path: s.path });
    if (exists) { out.push(`schedule ${s.path}: exists`); continue; }
    try {
      await wmill.ScheduleService.createSchedule({ workspace, requestBody: { ...s, is_flow: false, enabled: true } });
      out.push(`schedule ${s.path}: created`);
    } catch (e) { out.push(`schedule ${s.path}: FAILED ${String(e).slice(0, 160)}`); }
  }
  return out;
}
