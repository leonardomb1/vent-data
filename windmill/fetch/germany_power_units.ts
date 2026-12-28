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
