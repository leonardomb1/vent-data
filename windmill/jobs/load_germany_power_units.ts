// f/data/load_germany_power_units: Germany's register of power plants, solar roofs and batteries (replace).
// The SQL is a copy of ~/remote/vent-data/pipelines/germany_power_units.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** Germany's register of power plants (Marktstammdatenregister), one zip a night of
 * XML files in UTF-16, some 35 GB unpacked, read here file by file into sheets. */
const READ = String.raw`import sys,re,csv,zipfile,multiprocessing as mp
F=re.compile(r'<(\w+)>([^<]*)</')
U=dict(EinheitMastrNummer='unit_id',Energietraeger='source',EinheitBetriebsstatus='status',Bundesland='state',Landkreis='district',Gemeinde='municipality',Gemeindeschluessel='municipality_id',Postleitzahl='postal_code',
 Inbetriebnahmedatum='started',GeplantesInbetriebnahmedatum='planned',DatumEndgueltigeStilllegung='retired',Registrierungsdatum='registered',Bruttoleistung='gross_kw',Nettonennleistung='net_kw',NameStromerzeugungseinheit='name',
 AnlagenbetreiberMastrNummer='operator_id',Laengengrad='longitude',Breitengrad='latitude',AnzahlModule='modules',ArtDerSolaranlage='solar_kind',Hauptausrichtung='faces',Nutzungsbereich='building_use',Hersteller='maker',Typenbezeichnung='model',Nabenhoehe='hub_m',Rotordurchmesser='rotor_m',
 NameWindpark='wind_park',WindAnLandOderAufSee='wind_place',Hauptbrennstoff='fuel',Technologie='technology',Batterietechnologie='battery',NetzbetreiberpruefungStatus='checked')
CODES={'source','status','state','solar_kind','faces','building_use','maker','wind_place','fuel','technology','battery','checked'}
COLS=list(U.values())
def text(z,n): return zipfile.ZipFile(z).read(n).decode('utf-16')
def records(s,tag):
    a='<'+tag+'>'; b='</'+tag+'>'; i=s.find(a)
    while i>=0:
        j=s.index(b,i); yield s[i+len(a):j]; i=s.find(a,j)
def clean(v): return re.sub(r'\s+',' ',v.replace('&lt;','<').replace('&gt;','>').replace('&quot;','"').replace('&apos;',"'").replace('&amp;','&')).strip()
def units(a):
    z,n,out,C=a; tag=re.sub(r'_\d+$','',n[:-4]).replace('Einheiten','Einheit',1); k=0
    with open(f'{out}/u_{n[:-4]}.csv','w',newline='') as f:
        w=csv.writer(f); w.writerow(COLS)
        for r in records(text(z,n),tag):
            d=dict.fromkeys(COLS,'')
            for t,v in F.findall(r):
                c=U.get(t)
                if c: d[c]=C.get(v,v) if c in CODES else clean(v)
            try: big=float(d['net_kw'] or 0)>=100
            except ValueError: big=False
            if not big: d['name']=d['wind_park']=''
            w.writerow([d[c] for c in COLS]); k+=1
    return n,k
def store(a):
    z,n,out,_=a; k=0
    with open(f'{out}/b_{n[:-4]}.csv','w',newline='') as f:
        w=csv.writer(f); w.writerow(['unit_id','kwh'])
        for r in records(text(z,n),'AnlageStromSpeicher'):
            d=dict(F.findall(r)); v=d.get('NutzbareSpeicherkapazitaet','')
            for u in re.split(r'[,;]\s*',d.get('VerknuepfteEinheitenMaStRNummern','')):
                if u and v: w.writerow([u.strip(),v]); k+=1; v=''
    return n,k
def firms(a):
    z,n,out,C=a; k=0
    with open(f'{out}/o_{n[:-4]}.csv','w',newline='') as f:
        w=csv.writer(f); w.writerow(['operator_id','name','legal_form'])
        for r in records(text(z,n),'Marktakteur'):
            d=dict(F.findall(r))
            if d.get('Firmenname') and not re.search('natürliche person|personenbezug',C.get(d.get('Personenart',''),'natürliche person').lower()) and not d.get('MarktakteurNachname'):
                w.writerow([d['MastrNummer'],clean(d['Firmenname']),C.get(d.get('Rechtsform',''),'')]); k+=1
    return n,k
def do(a): return globals()[a[0]](a[1])
if __name__=='__main__':
    z,out=sys.argv[1:3]; C=dict(re.findall(r'<Id>(\d+)</Id><Wert>([^<]*)<',text(z,'Katalogwerte.xml')))
    print('kinds of person:',{v for v in C.values() if 'Person' in v},file=sys.stderr)
    J=[]
    for n in zipfile.ZipFile(z).namelist():
        if re.match(r'Einheiten(Solar|StromSpeicher|Wind|Wasser|Biomasse|Verbrennung|Kernkraft|GeothermieGrubengasDruckentspannung)(_\d+)?\.xml$',n): J.append(('units',(z,n,out,C)))
        elif re.match(r'AnlagenStromSpeicher(_\d+)?\.xml$',n): J.append(('store',(z,n,out,C)))
        elif re.match(r'Marktakteure(_\d+)?\.xml$',n): J.append(('firms',(z,n,out,C)))
    t={}
    with mp.Pool(int(sys.argv[3])) as p:
        for (kind,_),(n,k) in zip(J,p.imap(do,J)):
            g=re.sub(r'(_\d+)?\.xml$','',n); t[g]=t.get(g,0)+k
    print(t,file=sys.stderr)
    if t.get('EinheitenSolar',0)<4e6 or t.get('EinheitenWind',0)<3e4 or t.get('AnlagenStromSpeicher',0)<1e6 or t.get('Marktakteure',0)<1e5: sys.exit('fewer units than there were: '+str(t))
`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_germany_power_units_${process.pid}`;
  await (await import("node:fs/promises")).mkdir(`${dir}/csv`, { recursive: true });
  const page = await fetch("https://www.marktstammdatenregister.de/MaStR/Datendownload", { signal: AbortSignal.timeout(60_000) });
  const url = (await page.text()).match(/https:\/\/download\.marktstammdatenregister\.de\/Gesamtdatenexport_(\d{8})_[\d.]+\.zip/);
  if (!url) throw new Error(`HTTP ${page.status}: no full export on the register's download page`);
  const run = (cmd: string[], what: string) => {
    const p = Bun.spawnSync(cmd);
    if (p.exitCode !== 0) throw new Error(`${what}: ${p.stderr.toString().slice(-400)}`);
    return p.stderr.toString().trim();
  };
  run(["curl", "-fsSL", "--retry", "4", "--retry-all-errors", "-m", "3600", "-o", `${dir}/all.zip`, url[0]], "download");
  await Bun.write(`${dir}/read.py`, READ);
  console.error(run(["python3", "-I", `${dir}/read.py`, `${dir}/all.zip`, `${dir}/csv`, "5"], "reading the register"));
  await Bun.file(`${dir}/all.zip`).delete();
  return { params: { dir: `${dir}/csv`, as_of: `${url[1].slice(0, 4)}-${url[1].slice(4, 6)}-${url[1].slice(6)}` }, clean: [dir] };
}

const SQL = "-- Everything that makes or stores power in Germany and must be registered, from\n-- balcony panels to power stations (Marktstammdatenregister):\n--   germany_power_units            each unit: source, size, where, since when; some\n--                                  ten million, seven of them solar\n--   germany_power_by_municipality  the same added up by municipality, source and\n--                                  year of start: units, kW, batteries' kWh\n-- The register hides where private people's small units stand but for their postal\n-- code. Names of units and wind parks are given from 100 kW up only, as small ones\n-- are often called after their owner, and operators only when they are companies or\n-- public bodies. The register withholds the town of large power stations. Pumped\n-- storage gives its lake's whole energy at each turbine, and some of the lakes are\n-- in Austria: do not add that up. faces, technology, building_use and the like are the register's\n-- German words. Downloaded and read first (windmill/fetch/germany_power_units.ts).\n-- Data licence Germany, attribution 2.0, Bundesnetzagentur.\n\n-- The folder of the sheets, and the day of the register.\nPARAM dir STRING;\nPARAM as_of DATE;\n\nLOAD INTO 's3://vent-data/serve/germany_power_units.parquet' REPLACE AS\nSELECT u.unit_id, CASE u.source WHEN 'Solare Strahlungsenergie' THEN 'solar' WHEN 'Speicher' THEN CASE u.technology WHEN 'Pumpspeicher' THEN 'pumped storage' WHEN 'Batterie' THEN 'battery' ELSE 'other storage' END WHEN 'Wind' THEN CASE WHEN u.wind_place LIKE '%See' THEN 'offshore wind' ELSE 'onshore wind' END WHEN 'Wasser' THEN 'hydro' WHEN 'Biomasse' THEN 'biomass'\n         WHEN 'Erdgas' THEN 'natural gas' WHEN 'Steinkohle' THEN 'hard coal' WHEN 'Braunkohle' THEN 'brown coal' WHEN 'Mineralölprodukte' THEN 'oil' WHEN 'Kernenergie' THEN 'nuclear' WHEN 'Geothermie' THEN 'geothermal' WHEN 'nicht biogener Abfall' THEN 'waste' WHEN 'andere Gase' THEN 'other gases' WHEN 'Grubengas' THEN 'mine gas' WHEN 'Klärschlamm' THEN 'sewage sludge' WHEN 'Wärme' THEN 'heat' WHEN 'Wasserstoff' THEN 'hydrogen' WHEN 'Solarthermie' THEN 'solar heat' WHEN 'Druck aus Gasleitungen' THEN 'gas pipe pressure' WHEN 'Druck aus Wasserleitungen' THEN 'water pipe pressure' WHEN '2494' THEN 'nuclear' ELSE lower(u.source) END AS source,\n       CASE u.status WHEN 'In Betrieb' THEN 'running' WHEN 'In Planung' THEN 'planned' WHEN 'Vorübergehend stillgelegt' THEN 'stopped for now' WHEN 'Endgültig stillgelegt' THEN 'closed' ELSE u.status END AS status,\n       NULLIF(u.state, '') AS state, NULLIF(u.district, '') AS district, NULLIF(u.municipality, '') AS municipality, NULLIF(u.municipality_id, '') AS municipality_id, NULLIF(u.postal_code, '') AS postal_code,\n       TRY_CAST(NULLIF(u.started, '') AS DATE) AS started, TRY_CAST(NULLIF(u.planned, '') AS DATE) AS planned, TRY_CAST(NULLIF(u.retired, '') AS DATE) AS closed, TRY_CAST(NULLIF(u.registered, '') AS DATE) AS registered,\n       TRY_CAST(u.gross_kw AS DOUBLE) AS gross_kw, TRY_CAST(u.net_kw AS DOUBLE) AS net_kw, b.kwh AS storage_kwh, NULLIF(u.name, '') AS name, replace(o.name, '＆', '&') AS operator, NULLIF(u.operator_id, '') AS operator_id,\n       CASE u.solar_kind WHEN 'Gebäudesolaranlage' THEN 'on a building' WHEN 'Freiflächensolaranlage' THEN 'on the ground' WHEN 'Steckerfertige Solaranlage (sog. Balkonkraftwerk)' THEN 'balcony' ELSE NULLIF(u.solar_kind, '') END AS solar_kind,\n       TRY_CAST(u.modules AS INT) AS modules, NULLIF(u.faces, '') AS faces, NULLIF(u.building_use, '') AS building_use, NULLIF(u.maker, '') AS maker, NULLIF(u.model, '') AS model, TRY_CAST(u.hub_m AS DOUBLE) AS hub_m, TRY_CAST(u.rotor_m AS DOUBLE) AS rotor_m, NULLIF(u.wind_park, '') AS wind_park,\n       NULLIF(u.fuel, '') AS fuel, NULLIF(u.technology, '') AS technology, NULLIF(u.battery, '') AS battery, u.checked = 'Geprüft' AS checked, TRY_CAST(NULLIF(u.latitude, '') AS DOUBLE) AS latitude, TRY_CAST(NULLIF(u.longitude, '') AS DOUBLE) AS longitude, $as_of AS as_of, now() AS fetched_at\nFROM (SELECT * FROM '${dir}/u_*.csv' WITH (format = 'csv', all_varchar = true)) u\nLEFT JOIN (SELECT unit_id, sum(CAST(kwh AS DOUBLE)) AS kwh FROM (SELECT * FROM '${dir}/b_*.csv' WITH (format = 'csv', all_varchar = true)) x GROUP BY unit_id) b ON b.unit_id = u.unit_id\nLEFT JOIN (SELECT operator_id, max(name) AS name FROM (SELECT * FROM '${dir}/o_*.csv' WITH (format = 'csv', all_varchar = true)) x GROUP BY operator_id) o ON o.operator_id = u.operator_id\nORDER BY source, municipality_id, unit_id;\n\nLOAD INTO 's3://vent-data/serve/germany_power_by_municipality.parquet' REPLACE AS\nSELECT municipality_id, max(municipality) AS municipality, max(district) AS district, max(state) AS state, source, status, year(COALESCE(started, planned)) AS year, count(*) AS units, sum(net_kw) AS net_kw, sum(storage_kwh) AS storage_kwh, $as_of AS as_of, now() AS fetched_at\nFROM 's3://vent-data/serve/germany_power_units.parquet'\nGROUP BY municipality_id, source, status, year(COALESCE(started, planned))\nORDER BY municipality_id, source, status, year;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("germany_power_units", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
