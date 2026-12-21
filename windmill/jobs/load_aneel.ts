// f/data/load_aneel: ANEEL: plants, tariffs, tariff flags and rooftop generation, through the relay in Brazil (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/aneel.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** ANEEL's plants, tariffs, tariff flags and rooftop generation. Its site answers
 * only Brazilian addresses, so it is reached through 172.23.0.1:58443, which the
 * host's aneel-tunnel.service forwards to it by the relay in Brazil; the
 * certificate checked is still ANEEL's. Each file is found by name in its
 * dataset's list. */
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const site = "dadosabertos.aneel.gov.br";
  const get = async (path: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`https://172.23.0.1:58443${path}`, { headers: { Host: site }, tls: { serverName: site }, signal: AbortSignal.timeout(600_000) } as RequestInit);
        if (r.ok) return r;
        throw new Error(`HTTP ${r.status} from ${site}${path}`);
      } catch (e) {
        if (tries === 3) throw new Error(`${site} by the relay (aneel-tunnel.service on the host): ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const dir = `/tmp/vent_data_aneel_${process.pid}`;
  const files: [string, string, string][] = [
    ["siga-sistema-de-informacoes-de-geracao-da-aneel", "siga-empreendimentos-geracao-diario.csv", "plants.csv"],
    ["tarifas-distribuidoras-energia-eletrica", "tarifas-homologadas-distribuidoras-energia-eletrica.parquet", "tariffs.parquet"],
    ["bandeiras-tarifarias", "bandeira-tarifaria-acionamento.csv", "flags.csv"],
    ["relacao-de-empreendimentos-de-geracao-distribuida", "empreendimento-geracao-distribuida.parquet", "rooftop.parquet"],
  ];
  for (const [dataset, name, to] of files) {
    const list = (await (await get(`/api/3/action/package_show?id=${dataset}`)).json()).result.resources as { url: string }[];
    const url = list.map((x) => x.url).find((u) => u.endsWith(`/${name}`));
    if (!url) throw new Error(`no ${name} in ANEEL's ${dataset}: its files changed`);
    await Bun.write(`${dir}/${to}`, await (await get(new URL(url).pathname)).arrayBuffer());
  }
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- ANEEL, the electricity regulator:\n--   aneel_plants    every power plant it licensed: fuel, phase (running, being\n--                   built, not started), capacity, place, dates and owners\n--   aneel_tariffs   what each distributor may charge each kind of customer since\n--                   2010: TUSD (the grid) and TE (the energy), before taxes\n--   aneel_flags     the tariff flag of each month since 2015 and what it adds\n--   aneel_rooftop   small generation at homes and businesses (mostly rooftop\n--                   solar): how many and how much, by city, month and customer\n-- Each file is whole, so each table is replaced. They are downloaded first\n-- (windmill/fetch/aneel.ts), by the relay in Brazil. Rooftop units are counted\n-- here because the file names their owners; a plant's owners are kept only where\n-- they read as companies. ANEEL open data, ODbL.\n\n-- The folder of the downloaded files.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/lake/aneel_plants/' WITH (format = 'delta') REPLACE AS\nSELECT p.\"CodCEG\" AS aneel_code,\n       trim(p.\"NomEmpreendimento\") AS plant,\n       NULLIF(p.\"SigUFPrincipal\", '') AS uf,\n       p.\"SigTipoGeracao\" AS type,\n       CASE p.\"DscFaseUsina\" WHEN 'Operação' THEN 'running' WHEN 'Construção' THEN 'being built' WHEN 'Construção não iniciada' THEN 'not started' ELSE p.\"DscFaseUsina\" END AS phase,\n       trim(p.\"DscOrigemCombustivel\") AS origin,\n       trim(p.\"NomFonteCombustivel\") AS fuel,\n       p.\"DscTipoOutorga\" AS licence,\n       CAST(NULLIF(p.\"DatEntradaOperacao\", '') AS DATE) AS started_on,\n       CAST(NULLIF(replace(p.\"MdaPotenciaOutorgadaKw\", ',', '.'), '') AS DOUBLE) AS licensed_kw,\n       CAST(NULLIF(replace(p.\"MdaPotenciaFiscalizadaKw\", ',', '.'), '') AS DOUBLE) AS inspected_kw,\n       CAST(NULLIF(replace(p.\"MdaGarantiaFisicaKw\", ',', '.'), '') AS DOUBLE) AS firm_kw,\n       CAST(NULLIF(replace(p.\"NumCoordNEmpreendimento\", ',', '.'), '') AS DOUBLE) AS latitude,\n       CAST(NULLIF(replace(p.\"NumCoordEEmpreendimento\", ',', '.'), '') AS DOUBLE) AS longitude,\n       CAST(NULLIF(p.\"DatFimVigencia\", '') AS DATE) AS licence_ends_on,\n       trim(p.\"DscMuninicpios\") AS municipalities,\n       CASE WHEN regexp_matches(upper(p.\"DscPropriRegimePariticipacao\"), '(S[./]?A\\b|LTDA|EIRELI|\\bSPE\\b|COOPERATIVA|ENERG|COMPANHIA|\\bCIA\\b|INDÚSTRIA|INDUSTRIA)') THEN trim(p.\"DscPropriRegimePariticipacao\") END AS owners,\n       now() AS fetched_at\nFROM (SELECT * FROM '${dir}/plants.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) p;\nLOAD INTO 's3://vent-data/serve/aneel_plants.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/aneel_plants/' ORDER BY uf, type, plant;\n\nLOAD INTO 's3://vent-data/lake/aneel_tariffs/' WITH (format = 'delta') REPLACE AS\nSELECT t.\"SigAgente\" AS distributor,\n       lpad(CAST(t.\"NumCNPJDistribuidora\" AS VARCHAR), 14, '0') AS cnpj,\n       t.\"DatInicioVigencia\" AS valid_from,\n       t.\"DatFimVigencia\" AS valid_to,\n       CASE t.\"DscBaseTarifaria\" WHEN 'Tarifa de Aplicação' THEN 'charged' WHEN 'Base Econômica' THEN 'economic base' ELSE t.\"DscBaseTarifaria\" END AS basis,\n       t.\"DscSubGrupo\" AS subgroup,\n       t.\"DscModalidadeTarifaria\" AS plan,\n       NULLIF(t.\"DscClasse\", 'Não se aplica') AS customer_class,\n       NULLIF(t.\"DscSubClasse\", 'Não se aplica') AS customer_subclass,\n       NULLIF(t.\"DscDetalhe\", 'Não se aplica') AS detail,\n       NULLIF(t.\"NomPostoTarifario\", 'Não se aplica') AS time_of_day,\n       t.\"DscUnidadeTerciaria\" AS unit,\n       NULLIF(t.\"SigAgenteAcessante\", 'Não se aplica') AS accessing_agent,\n       t.\"VlrTUSD\" AS tusd_brl,\n       t.\"VlrTE\" AS te_brl,\n       t.\"DscREH\" AS resolution,\n       now() AS fetched_at\nFROM '${dir}/tariffs.parquet' t;\nLOAD INTO 's3://vent-data/serve/aneel_tariffs.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/aneel_tariffs/' ORDER BY distributor, valid_from, subgroup;\n\nLOAD INTO 's3://vent-data/lake/aneel_flags/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(f.\"DatCompetencia\" AS DATE) AS month,\n       f.\"NomBandeiraAcionada\" AS flag,\n       CAST(replace(f.\"VlrAdicionalBandeira\", ',', '.') AS DOUBLE) AS extra_brl_mwh,\n       now() AS fetched_at\nFROM (SELECT * FROM '${dir}/flags.csv' WITH (format = 'csv', delimiter = ';', all_varchar = true)) f;\nLOAD INTO 's3://vent-data/serve/aneel_flags.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/aneel_flags/' ORDER BY month;\n\nLOAD INTO 's3://vent-data/lake/aneel_rooftop/' WITH (format = 'delta') REPLACE AS\nSELECT CAST(g.\"CodMunicipioIbge\" AS INT) AS municipality_id,\n       max(g.\"SigUF\") AS uf,\n       CAST(date_trunc('month', g.\"DthAtualizaCadastralEmpreend\") AS DATE) AS month,\n       g.\"SigTipoGeracao\" AS type,\n       trim(g.\"DscClasseConsumo\") AS customer_class,\n       g.\"SigAgente\" AS distributor,\n       count(*) AS units,\n       sum(g.\"QtdUCRecebeCredito\") AS customers_credited,\n       sum(g.\"MdaPotenciaInstaladaKW\") AS capacity_kw,\n       now() AS fetched_at\nFROM '${dir}/rooftop.parquet' g\nGROUP BY g.\"CodMunicipioIbge\", CAST(date_trunc('month', g.\"DthAtualizaCadastralEmpreend\") AS DATE), g.\"SigTipoGeracao\", trim(g.\"DscClasseConsumo\"), g.\"SigAgente\";\nLOAD INTO 's3://vent-data/serve/aneel_rooftop.parquet' REPLACE AS\nSELECT * FROM 's3://vent-data/lake/aneel_rooftop/' ORDER BY municipality_id, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("aneel", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
