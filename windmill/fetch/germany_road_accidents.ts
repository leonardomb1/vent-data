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
