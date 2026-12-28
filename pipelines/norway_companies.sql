-- Norway's register of legal entities (Brønnøysundregistrene), every company,
-- association, public body and sole trader now in it, and their workplaces:
--   norway_companies   who they are, what they do, how many work there, whether
--                      they are bankrupt or closing
--   norway_workplaces  each place they work at, with its own activity and staff
-- Both are replaced whole, so who left the register leaves here too, as it asks of
-- copies. Phones and e-mails are left out, and so is a sole trader's street
-- address, which is a home. Staff is known from 5 up, empty below; the register
-- counts those paid as employees. Downloaded first (windmill/fetch/
-- norway_companies.ts). Norwegian Licence for Open Government Data (NLOD) 2.0.

-- The folder of the downloaded files.
PARAM dir STRING;

LOAD INTO 's3://vent-data/serve/norway_companies.parquet' REPLACE AS
SELECT CAST(e.organisasjonsnummer AS BIGINT) AS org_number, e.navn AS name, e."organisasjonsform.kode" AS form, e."organisasjonsform.beskrivelse" AS form_name,
       NULLIF(e."naeringskode1.kode", '') AS activity_code, NULLIF(e."naeringskode1.beskrivelse", '') AS activity, NULLIF(e."naeringskode2.kode", '') AS activity_code_2, NULLIF(e."naeringskode3.kode", '') AS activity_code_3,
       TRY_CAST(e.antallAnsatte AS INT) AS employees, NULLIF(e.hjemmeside, '') AS website,
       CASE WHEN e."organisasjonsform.kode" <> 'ENK' THEN NULLIF(e."forretningsadresse.adresse", '') END AS address, NULLIF(e."forretningsadresse.postnummer", '') AS postal_code, NULLIF(e."forretningsadresse.poststed", '') AS city,
       NULLIF(e."forretningsadresse.kommunenummer", '') AS municipality_id, NULLIF(e."forretningsadresse.kommune", '') AS municipality, NULLIF(e."forretningsadresse.landkode", '') AS country,
       TRY_CAST(e.stiftelsesdato AS DATE) AS founded, TRY_CAST(e.registreringsdatoenhetsregisteret AS DATE) AS registered, e.registrertIMvaRegisteret = 'true' AS vat_registered, TRY_CAST(e.sisteInnsendteAarsregnskap AS INT) AS last_accounts_year,
       e.konkurs = 'true' AS bankrupt, TRY_CAST(e.konkursdato AS DATE) AS bankrupt_date, e.underAvvikling = 'true' AS closing, e.underTvangsavviklingEllerTvangsopplosning = 'true' AS forced_closing,
       TRY_CAST(e.overordnetEnhet AS BIGINT) AS parent_org_number, e.erIKonsern = 'true' AS in_group, NULLIF(e."institusjonellSektorkode.beskrivelse", '') AS sector,
       TRY_CAST(e."kapital.belop" AS DOUBLE) AS share_capital, NULLIF(e."kapital.valuta", '') AS share_capital_currency, NULLIF(e.aktivitet, '') AS does, now() AS fetched_at
FROM (SELECT * FROM '${dir}/companies.csv.gz' WITH (format = 'csv', all_varchar = true)) e
ORDER BY org_number;

LOAD INTO 's3://vent-data/serve/norway_workplaces.parquet' REPLACE AS
SELECT CAST(u.organisasjonsnummer AS BIGINT) AS org_number, u.navn AS name, TRY_CAST(u.overordnetEnhet AS BIGINT) AS company_org_number,
       NULLIF(u."naeringskode1.kode", '') AS activity_code, NULLIF(u."naeringskode1.beskrivelse", '') AS activity, TRY_CAST(u.antallAnsatte AS INT) AS employees,
       NULLIF(u."beliggenhetsadresse.postnummer", '') AS postal_code, NULLIF(u."beliggenhetsadresse.poststed", '') AS city, NULLIF(u."beliggenhetsadresse.kommunenummer", '') AS municipality_id, NULLIF(u."beliggenhetsadresse.kommune", '') AS municipality,
       TRY_CAST(u.oppstartsdato AS DATE) AS started, TRY_CAST(u.nedleggelsesdato AS DATE) AS closed, now() AS fetched_at
FROM (SELECT * FROM '${dir}/workplaces.csv.gz' WITH (format = 'csv', all_varchar = true)) u
ORDER BY municipality_id, activity_code, org_number;
