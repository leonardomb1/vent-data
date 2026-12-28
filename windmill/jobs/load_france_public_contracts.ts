// f/data/load_france_public_contracts: France's public contracts, gathered by decp.info (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/france_public_contracts.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** France's public contracts, gathered from every portal by the DECP project. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_france_public_contracts_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "1800", "-o", `${dir}/decp.parquet`, "https://www.data.gouv.fr/api/1/datasets/r/11cea8e8-df3e-4ed1-932b-781e2635e432"]);
  if (p.exitCode !== 0) throw new Error(`the contracts' file: ${p.stderr.toString().trim()}`);
  if (Bun.file(`${dir}/decp.parquet`).size < 150e6) throw new Error("the contracts' file is cut short");
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- The contracts France's State, regions, cities and hospitals give, from 2018 and\n-- fuller each year, small ones that never reach the EU's journal included:\n--   france_public_contracts  a row for each contract and winner, as it stands after\n--                            its changes\n-- eur is the whole contract's, given again for each winner: share_eur divides it.\n-- A framework's is a ceiling, and some buyers type nonsense, which the source marks:\n-- add up share_eur of the rows that are summable. Companies are known by their SIRET,\n-- whose first nine digits are france_companies' siren. Downloaded first (windmill/\n-- fetch/france_public_contracts.ts). Licence Ouverte 2.0, gathered by Colin Maudry\n-- (decp.info) from the buyers' own declarations.\n\n-- The folder of the downloaded file.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/france_public_contracts.parquet' REPLACE AS\nWITH d AS (\n  SELECT *, count(*) OVER (PARTITION BY uid) AS winners, COALESCE(lower(nature) LIKE 'accord%', false) OR COALESCE(lower(techniques) LIKE '%accord-cadre%', false) OR COALESCE(lower(techniques) LIKE '%acquisition dynamique%', false) AS framework\n  FROM '${dir}/decp.parquet' WHERE COALESCE(donneesActuelles, true)\n)\nSELECT d.uid AS contract_id, CASE WHEN d.dateNotification BETWEEN DATE '2010-01-01' AND current_date THEN d.dateNotification END AS signed, d.datePublicationDonnees AS published,\n       TRY_CAST(d.acheteur_id AS BIGINT) AS buyer_siret, d.acheteur_nom AS buyer, d.acheteur_categorie AS buyer_kind, d.acheteur_commune_code AS buyer_commune_id, d.acheteur_commune_nom AS buyer_commune, d.acheteur_departement_code AS buyer_department, d.acheteur_region_nom AS buyer_region,\n       d.titulaire_id AS winner_id, TRY_CAST(CASE WHEN d.titulaire_typeIdentifiant = 'SIRET' THEN substr(d.titulaire_id, 1, 9) END AS BIGINT) AS winner_siren, d.titulaire_nom AS winner, d.titulaire_categorie AS winner_size, d.titulaire_departement_code AS winner_department, d.titulaire_activite_code AS winner_activity_code, d.titulaire_distance AS distance_km,\n       d.objet AS title, d.codeCPV AS cpv, d.type AS nature, d.procedure AS procedure_type, d.dureeMois AS months, d.offresRecues AS bids, d.montant AS eur, d.montant / d.winners AS share_eur, d.winners, d.framework, d.montant_anomalie IS NOT NULL AS doubtful,\n       NOT d.framework AND d.montant_anomalie IS NULL AND d.montant IS NOT NULL AS summable, now() AS fetched_at\nFROM d\nORDER BY buyer_department, buyer_siret, signed;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("france_public_contracts", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
