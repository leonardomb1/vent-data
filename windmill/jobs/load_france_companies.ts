// f/data/load_france_companies: France's register of companies and their places, Sirene (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/france_companies.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** INSEE's Sirene, its two monthly files as Parquet, and Eurostat's English names
 * of the activities (NACE, which France's codes follow up to their letter). */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_companies_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const about = await fetch("https://www.data.gouv.fr/api/1/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret/", { signal: AbortSignal.timeout(60_000) });
  if (!about.ok) throw new Error(`HTTP ${about.status} from data.gouv.fr`);
  const files = ((await about.json()) as any).resources.filter((r: any) => r.format === "parquet");
  let as_of = "";
  for (const [name, match] of [["units", /Fichier StockUniteLegale -/], ["places", /Fichier StockEtablissement -/]] as const) {
    const f = files.filter((r: any) => match.test(r.title));
    if (f.length !== 1) throw new Error(`${f.length} Sirene files for ${name}, one expected`);
    as_of = f[0].url.match(/(\d{8})-\d+\//)?.[1] ?? as_of;
    const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "3000", "-o", `${dir}/${name}.parquet`, f[0].latest]);
    if (p.exitCode !== 0) throw new Error(`${f[0].title}: ${p.stderr.toString().trim()}`);
    if (Bun.file(`${dir}/${name}.parquet`).size !== f[0].filesize) throw new Error(`${f[0].title}: cut short`);
  }
  if (!as_of) throw new Error("no date in the Sirene files' addresses");
  const rows = ["version,code,name"];
  for (const [version, list] of [["2008", "NACE_R2"], ["2025", "NACE_R2_1"]]) {
    const r = await fetch(`https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/codelist/ESTAT/${list}?format=TSV&lang=en`, { signal: AbortSignal.timeout(60_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from Eurostat's ${list}`);
    let n = 0;
    for (const m of (await r.text()).matchAll(/^[A-Z](\d\d)(\d{0,2})\t(.+?)\r?$/gm)) { rows.push(`${version},${m[1]}${m[2] ? "." + m[2] : ""},"${m[3].replaceAll('"', '""')}"`); n++; }
    if (n < 500) throw new Error(`Eurostat's ${list} names ${n} activities only`);
  }
  await Bun.write(`${dir}/activities.csv`, rows.join("\n") + "\n");
  return { params: { dir, as_of: `${as_of.slice(0, 4)}-${as_of.slice(4, 6)}-${as_of.slice(6)}` }, clean: [dir] };
}

const SQL = "-- France's register of companies (INSEE's Sirene), once a month:\n--   france_companies       every legal entity, open or closed, and every open sole\n--                          trader: what it does, its size, when it began\n--   france_establishments  each open place of business, where it is and its activity\n--   nace_activities        what each activity code means, in English, in Europe's old\n--                          (2008) and new (2025) lists; France adds a letter\n-- A sole trader is a person: the name and the street are left out, whether or not\n-- they asked INSEE to hide them, as INSEE leaves it to whoever reuses the file to\n-- honour the latest wish and this copy may be a month old. activity_2025 is the\n-- code of the new list, which the register turns to on 2027-01-05. Staff is a band;\n-- employees_min is where it starts. Downloaded first (windmill/fetch/\n-- france_companies.ts). Licence Ouverte 2.0, INSEE.\n\n-- The folder of the downloaded files, and the day they were made.\nPARAM dir STRING;\nPARAM as_of DATE;\n\nLOAD INTO 's3://vent-data/serve/france_companies.parquet' REPLACE AS\nSELECT CAST(u.siren AS BIGINT) AS siren, CASE WHEN u.categorieJuridiqueUniteLegale <> 1000 AND u.statutDiffusionUniteLegale = 'O' THEN COALESCE(u.denominationUniteLegale, u.denominationUsuelle1UniteLegale) END AS name,\n       CASE WHEN u.categorieJuridiqueUniteLegale <> 1000 AND u.statutDiffusionUniteLegale = 'O' THEN u.sigleUniteLegale END AS short_name, u.categorieJuridiqueUniteLegale = 1000 AS sole_trader, u.categorieJuridiqueUniteLegale AS legal_form,\n       u.activitePrincipaleUniteLegale AS activity_code, u.activitePrincipaleNAF25UniteLegale AS activity_2025, u.categorieEntreprise AS size_class, u.trancheEffectifsUniteLegale AS staff_band,\n       CASE u.trancheEffectifsUniteLegale WHEN '00' THEN 0 WHEN '01' THEN 1 WHEN '02' THEN 3 WHEN '03' THEN 6 WHEN '11' THEN 10 WHEN '12' THEN 20 WHEN '21' THEN 50 WHEN '22' THEN 100 WHEN '31' THEN 200 WHEN '32' THEN 250 WHEN '41' THEN 500 WHEN '42' THEN 1000 WHEN '51' THEN 2000 WHEN '52' THEN 5000 WHEN '53' THEN 10000 END AS employees_min,\n       u.anneeEffectifsUniteLegale AS staff_year, u.dateCreationUniteLegale AS created, u.etatAdministratifUniteLegale = 'A' AS open, CASE WHEN u.etatAdministratifUniteLegale = 'C' THEN u.dateDebut END AS closed,\n       u.economieSocialeSolidaireUniteLegale = 'O' AS social_economy, u.societeMissionUniteLegale = 'O' AS mission_company, CAST(u.siren || u.nicSiegeUniteLegale AS BIGINT) AS head_office_siret, $as_of AS as_of, now() AS fetched_at\nFROM '${dir}/units.parquet' u\nWHERE u.categorieJuridiqueUniteLegale <> 1000 OR u.etatAdministratifUniteLegale = 'A'\nORDER BY siren;\n\nLOAD INTO 's3://vent-data/serve/france_establishments.parquet' REPLACE AS\nSELECT CAST(e.siret AS BIGINT) AS siret, CAST(e.siren AS BIGINT) AS siren, e.etablissementSiege AS head_office, u.sole_trader,\n       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN COALESCE(u.name, e.denominationUsuelleEtablissement) END AS company,\n       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN COALESCE(e.enseigne1Etablissement, e.denominationUsuelleEtablissement) END AS sign,\n       e.activitePrincipaleEtablissement AS activity_code, e.activitePrincipaleNAF25Etablissement AS activity_2025,\n       CASE e.trancheEffectifsEtablissement WHEN '00' THEN 0 WHEN '01' THEN 1 WHEN '02' THEN 3 WHEN '03' THEN 6 WHEN '11' THEN 10 WHEN '12' THEN 20 WHEN '21' THEN 50 WHEN '22' THEN 100 WHEN '31' THEN 200 WHEN '32' THEN 250 WHEN '41' THEN 500 WHEN '42' THEN 1000 WHEN '51' THEN 2000 WHEN '52' THEN 5000 WHEN '53' THEN 10000 END AS employees_min,\n       e.dateCreationEtablissement AS created,\n       CASE WHEN NOT u.sole_trader AND e.statutDiffusionEtablissement = 'O' THEN NULLIF(trim(COALESCE(e.numeroVoieEtablissement || ' ', '') || COALESCE(e.typeVoieEtablissement || ' ', '') || COALESCE(e.libelleVoieEtablissement, '')), '') END AS address,\n       e.codePostalEtablissement AS postal_code, e.codeCommuneEtablissement AS commune_id, COALESCE(e.libelleCommuneEtablissement, e.libelleCommuneEtrangerEtablissement) AS commune,\n       CASE WHEN e.codeCommuneEtablissement LIKE '97%' THEN substr(e.codeCommuneEtablissement, 1, 3) ELSE substr(e.codeCommuneEtablissement, 1, 2) END AS department, $as_of AS as_of, now() AS fetched_at\nFROM '${dir}/places.parquet' e\nJOIN (SELECT siren, categorieJuridiqueUniteLegale = 1000 AS sole_trader, CASE WHEN statutDiffusionUniteLegale = 'O' THEN COALESCE(denominationUniteLegale, denominationUsuelle1UniteLegale) END AS name FROM '${dir}/units.parquet' WHERE etatAdministratifUniteLegale = 'A') u ON u.siren = e.siren\nWHERE e.etatAdministratifEtablissement = 'A'\nORDER BY department, commune_id, activity_code, siret;\n\nLOAD INTO 's3://vent-data/serve/nace_activities.parquet' REPLACE AS\nSELECT CAST(a.version AS INT) AS version, a.code, a.name, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/activities.csv' WITH (format = 'csv', all_varchar = true)) a\nORDER BY version, code;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("france_companies", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
