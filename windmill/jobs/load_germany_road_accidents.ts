// f/data/load_germany_road_accidents: Germany's Accident Atlas, all years (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/germany_road_accidents.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Germany's Accident Atlas, a CSV in a zip a year, whose columns changed names over
 * the years: one sheet with one set of names. */
const READ = String.raw`import sys,csv,io,zipfile,glob
OUT='year,month,hour,weekday,municipality_id,severity,kind,cause,light,surface,bicycle,car,pedestrian,motorcycle,lorry,other,longitude,latitude'.split(',')
W=dict(UJAHR='year',UMONAT='month',USTUNDE='hour',UWOCHENTAG='weekday',UKATEGORIE='severity',UART='kind',UTYP1='cause',ULICHTVERH='light',LICHT='light',ISTRAD='bicycle',ISTPKW='car',ISTFUSS='pedestrian',ISTKRAD='motorcycle',ISTGKFZ='lorry',ISTSONSTIGE='other',ISTSONSTIG='other',XGCSWGS84='longitude',YGCSWGS84='latitude',USTRZUSTAND='surface',STRZUSTAND='surface',ISTSTRASSENZUSTAND='surface',ISTSTRASSE='surface')
o=csv.writer(open(sys.argv[2],'w',newline='')); o.writerow(OUT); T={}
for z in sorted(glob.glob(sys.argv[1]+'/*.zip')):
    Z=zipfile.ZipFile(z); n=[x for x in Z.namelist() if x.lower().endswith(('.csv','.txt')) and Z.getinfo(x).file_size>1e6]
    assert len(n)==1,(z,n)
    r=csv.reader(io.TextIOWrapper(Z.open(n[0]),'utf-8-sig',errors='replace'),delimiter=';'); h=[c.strip().upper() for c in next(r)]
    at={W[c]:i for i,c in enumerate(h) if c in W}; ags=[h.index(c) for c in ('ULAND','UREGBEZ','UKREIS','UGEMEINDE')]
    miss=set(OUT)-set(at)-{'municipality_id','lorry','surface'}; assert not miss,(z,miss,h)
    k=0
    for l in r:
        if len(l)<len(h)-1: continue
        a=''.join(l[i].strip().zfill(w) for i,w in zip(ags,(2,1,2,3)))
        o.writerow([a if c=='municipality_id' else l[at[c]].strip().replace(',','.') if c in at else '' for c in OUT]); k+=1
    T[z[-8:-4]]=k
print(T,file=sys.stderr)
if min(T.values())<1e5 or len(T)<10: sys.exit('too few accidents: '+str(T))
`;
async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_germany_road_accidents_${process.pid}`;
  const base = "https://www.opengeodata.nrw.de/produkte/transport_verkehr/unfallatlas";
  const list = (await (await fetch(`${base}/index.json`, { signal: AbortSignal.timeout(60_000) })).json()) as any;
  for (const f of list.datasets.flatMap((d: any) => d.files)) {
    const y = f.name.match(/^Unfallorte(\d{4})_.*CSV\.zip$/)?.[1];
    if (!y) continue;
    const r = await fetch(`${base}/${f.name}`, { signal: AbortSignal.timeout(300_000) });
    if (!r.ok) throw new Error(`HTTP ${r.status} from ${f.name}`);
    await Bun.write(`${dir}/${y}.zip`, await r.arrayBuffer());
  }
  await Bun.write(`${dir}/read.py`, READ);
  const p = Bun.spawnSync(["python3", "-I", `${dir}/read.py`, dir, `${dir}/accidents.csv`]);
  if (p.exitCode !== 0) throw new Error(`reading the accidents: ${p.stderr.toString().slice(-500)}`);
  console.error(p.stderr.toString().trim());
  return { params: { dir }, clean: [dir] };
}

const SQL = "-- Every road accident in Germany that hurt someone and the police recorded, since\n-- 2016, on the map (the statistical offices' Accident Atlas):\n--   germany_road_accidents  when, where, how bad, who was in it, light and road\n-- Some states joined later: Rhineland-Palatinate, Saarland and Brandenburg in 2017,\n-- Berlin in 2018, North Rhine-Westphalia and Thuringia in 2019, Mecklenburg in\n-- 2020, so compare the whole country from 2020 on only. The source gives no day,\n-- only the month, weekday and hour. A year comes out each July. The municipality's\n-- name is the power register's. Downloaded first (windmill/fetch/\n-- germany_road_accidents.ts). Data licence Germany, attribution 2.0, Statistische\n-- Ämter des Bundes und der Länder.\n\n-- The folder of the downloaded sheet.\nPARAM dir STRING;\n\nLOAD INTO 's3://vent-data/serve/germany_road_accidents.parquet' REPLACE AS\nSELECT CAST(a.year || '-' || lpad(a.month, 2, '0') || '-01' AS DATE) AS month, TRY_CAST(a.hour AS INT) AS hour, CASE a.weekday WHEN '1' THEN 'Sunday' WHEN '2' THEN 'Monday' WHEN '3' THEN 'Tuesday' WHEN '4' THEN 'Wednesday' WHEN '5' THEN 'Thursday' WHEN '6' THEN 'Friday' WHEN '7' THEN 'Saturday' END AS weekday,\n       CASE substr(a.municipality_id, 1, 2) WHEN '01' THEN 'Schleswig-Holstein' WHEN '02' THEN 'Hamburg' WHEN '03' THEN 'Niedersachsen' WHEN '04' THEN 'Bremen' WHEN '05' THEN 'Nordrhein-Westfalen' WHEN '06' THEN 'Hessen' WHEN '07' THEN 'Rheinland-Pfalz' WHEN '08' THEN 'Baden-Württemberg'\n         WHEN '09' THEN 'Bayern' WHEN '10' THEN 'Saarland' WHEN '11' THEN 'Berlin' WHEN '12' THEN 'Brandenburg' WHEN '13' THEN 'Mecklenburg-Vorpommern' WHEN '14' THEN 'Sachsen' WHEN '15' THEN 'Sachsen-Anhalt' WHEN '16' THEN 'Thüringen' END AS state,\n       a.municipality_id, CASE WHEN a.municipality_id LIKE '11%' THEN 'Berlin' ELSE m.municipality END AS municipality, CASE WHEN a.municipality_id LIKE '11%' THEN 'Berlin' ELSE m.district END AS district, CASE a.severity WHEN '1' THEN 'killed' WHEN '2' THEN 'seriously hurt' WHEN '3' THEN 'slightly hurt' END AS severity,\n       CASE a.kind WHEN '1' THEN 'hit a vehicle starting, stopping or parked' WHEN '2' THEN 'hit a vehicle ahead' WHEN '3' THEN 'hit a vehicle alongside' WHEN '4' THEN 'head-on' WHEN '5' THEN 'turning or crossing' WHEN '6' THEN 'vehicle and pedestrian' WHEN '7' THEN 'hit an obstacle' WHEN '8' THEN 'left the road to the right' WHEN '9' THEN 'left the road to the left' ELSE 'other' END AS kind,\n       CASE a.light WHEN '0' THEN 'daylight' WHEN '1' THEN 'twilight' WHEN '2' THEN 'dark' END AS light, CASE a.surface WHEN '0' THEN 'dry' WHEN '1' THEN 'wet' WHEN '2' THEN 'icy' END AS surface,\n       a.bicycle = '1' AS bicycle, a.car = '1' AS car, a.pedestrian = '1' AS pedestrian, a.motorcycle = '1' AS motorcycle, CASE WHEN a.lorry <> '' THEN a.lorry = '1' END AS lorry, a.other = '1' AS other_vehicle, TRY_CAST(a.latitude AS DOUBLE) AS latitude, TRY_CAST(a.longitude AS DOUBLE) AS longitude, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/accidents.csv' WITH (format = 'csv', all_varchar = true)) a\nLEFT JOIN (SELECT municipality_id, max(municipality) AS municipality, max(district) AS district FROM 's3://vent-data/serve/germany_power_by_municipality.parquet' WHERE municipality_id IS NOT NULL GROUP BY municipality_id) m ON m.municipality_id = a.municipality_id\nORDER BY state, a.municipality_id, month;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("germany_road_accidents", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
