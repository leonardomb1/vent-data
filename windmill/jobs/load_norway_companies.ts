// f/data/load_norway_companies: Norway's company register and workplaces (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/norway_companies.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Norway's company register and its workplaces, whole, as the register makes them
 * each night. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_norway_companies_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(dir);
  for (const [name, path] of [["companies", "enheter"], ["workplaces", "underenheter"]]) {
    const p = Bun.spawnSync(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "1200", "-o", `${dir}/${name}.csv.gz`, `https://data.brreg.no/enhetsregisteret/api/${path}/lastned/csv`]);
    if (p.exitCode !== 0) throw new Error(`the register's ${path}: ${p.stderr.toString().trim()}`);
    const size = Bun.file(`${dir}/${name}.csv.gz`).size;
    if (size < 30e6) throw new Error(`the register's ${path} came with ${size} bytes: cut short`);
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- Norway's register of legal entities (Brønnøysundregistrene), every company,\n-- association, public body and sole trader now in it, and their workplaces:\n--   norway_companies   who they are, what they do, how many work there, whether\n--                      they are bankrupt or closing\n--   norway_workplaces  each place they work at, with its own activity and staff\n-- Both are replaced whole, so who left the register leaves here too, as it asks of\n-- copies. Phones and e-mails are left out, and so is a sole trader's street\n-- address, which is a home. Staff is known from 5 up, empty below; the register\n-- counts those paid as employees. Downloaded first (windmill/fetch/\n-- norway_companies.ts). Norwegian Licence for Open Government Data (NLOD) 2.0.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/norway_companies.parquet' REPLACE AS\nSELECT CAST(e.organisasjonsnummer AS BIGINT) AS org_number, e.navn AS name, e.\"organisasjonsform.kode\" AS form, e.\"organisasjonsform.beskrivelse\" AS form_name,\n       NULLIF(e.\"naeringskode1.kode\", '') AS activity_code, NULLIF(e.\"naeringskode1.beskrivelse\", '') AS activity, NULLIF(e.\"naeringskode2.kode\", '') AS activity_code_2, NULLIF(e.\"naeringskode3.kode\", '') AS activity_code_3,\n       TRY_CAST(e.antallAnsatte AS INT) AS employees, NULLIF(e.hjemmeside, '') AS website,\n       CASE WHEN e.\"organisasjonsform.kode\" <> 'ENK' THEN NULLIF(e.\"forretningsadresse.adresse\", '') END AS address, NULLIF(e.\"forretningsadresse.postnummer\", '') AS postal_code, NULLIF(e.\"forretningsadresse.poststed\", '') AS city,\n       NULLIF(e.\"forretningsadresse.kommunenummer\", '') AS municipality_id, NULLIF(e.\"forretningsadresse.kommune\", '') AS municipality, NULLIF(e.\"forretningsadresse.landkode\", '') AS country,\n       TRY_CAST(e.stiftelsesdato AS DATE) AS founded, TRY_CAST(e.registreringsdatoenhetsregisteret AS DATE) AS registered, e.registrertIMvaRegisteret = 'true' AS vat_registered, TRY_CAST(e.sisteInnsendteAarsregnskap AS INT) AS last_accounts_year,\n       e.konkurs = 'true' AS bankrupt, TRY_CAST(e.konkursdato AS DATE) AS bankrupt_date, e.underAvvikling = 'true' AS closing, e.underTvangsavviklingEllerTvangsopplosning = 'true' AS forced_closing,\n       TRY_CAST(e.overordnetEnhet AS BIGINT) AS parent_org_number, e.erIKonsern = 'true' AS in_group, NULLIF(e.\"institusjonellSektorkode.beskrivelse\", '') AS sector,\n       TRY_CAST(e.\"kapital.belop\" AS DOUBLE) AS share_capital, NULLIF(e.\"kapital.valuta\", '') AS share_capital_currency, NULLIF(e.aktivitet, '') AS does, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/companies.csv.gz' WITH (format = 'csv', all_varchar = true)) e\nORDER BY org_number;\n\nLOAD INTO 's3://vent-data/serve/norway_workplaces.parquet' REPLACE AS\nSELECT CAST(u.organisasjonsnummer AS BIGINT) AS org_number, u.navn AS name, TRY_CAST(u.overordnetEnhet AS BIGINT) AS company_org_number,\n       NULLIF(u.\"naeringskode1.kode\", '') AS activity_code, NULLIF(u.\"naeringskode1.beskrivelse\", '') AS activity, TRY_CAST(u.antallAnsatte AS INT) AS employees,\n       NULLIF(u.\"beliggenhetsadresse.postnummer\", '') AS postal_code, NULLIF(u.\"beliggenhetsadresse.poststed\", '') AS city, NULLIF(u.\"beliggenhetsadresse.kommunenummer\", '') AS municipality_id, NULLIF(u.\"beliggenhetsadresse.kommune\", '') AS municipality,\n       TRY_CAST(u.oppstartsdato AS DATE) AS started, TRY_CAST(u.nedleggelsesdato AS DATE) AS closed, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/workplaces.csv.gz' WITH (format = 'csv', all_varchar = true)) u\nORDER BY municipality_id, activity_code, org_number;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("norway_companies", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
