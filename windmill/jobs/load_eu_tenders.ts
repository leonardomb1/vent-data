// f/data/load_eu_tenders: TED: Europe's public tenders and who won them, the last six issues (upsert by day).
// The SQL is a copy of ~/remote/vent-data/pipelines/eu_tenders.sql; change it there, run windmill/gen.py and redeploy.
import { runPipeline } from "/f/data/basalt.ts";
import { rm } from "node:fs/promises";

/** The EU's tender notices (TED), a package of XML files a day, read here into two
 * sheets a day: what is asked for, and what was awarded to whom. Loads the last
 * EU_TENDERS_ISSUES issues of the journal (6), or the months of EU_TENDERS_MONTHS
 * (`2024-03..2024-06`). Notices in the format before eForms are skipped: a third
 * of January 2024's, a twentieth of February's, few after. At
 * most three packages at once, as TED asks; one is taken at a time. */
const READ = String.raw`import sys,csv,re,tarfile,multiprocessing as mp,collections,os
import xml.etree.ElementTree as E
N={'a':'urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2','b':'urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2',
   'x':'urn:oasis:names:specification:ubl:schema:xsd:CommonExtensionComponents-2','f':'http://data.europa.eu/p27/eforms-ubl-extensions/1','g':'http://data.europa.eu/p27/eforms-ubl-extension-aggregate-components/1','h':'http://data.europa.eu/p27/eforms-ubl-extension-basic-components/1'}
def t(e,p):
    if e is None: return ''
    v=e.find(p,N)
    return re.sub(r'\s+',' ',v.text).strip()[:600] if v is not None and v.text else ''
def money(e,p):
    v=e.find(p,N) if e is not None else None
    return (v.text.strip(),v.get('currencyID','')) if v is not None and v.text else ('','')
def day(s): return s[:10] if re.match(r'\d{4}-\d\d-\d\d',s) else ''
TENDERS='notice_id,published,uuid,version,replaces,procedure_id,kind,buyer,buyer_id,buyer_country,buyer_city,buyer_region,buyers,title,language,procedure_type,nature,cpv,place_country,place_region,estimated_value,currency,lots,deadline,eu_funded'.split(',')
AWARDS='notice_id,published,uuid,version,replaces,procedure_id,buyer,buyer_id,buyer_country,buyer_city,buyer_region,title,language,procedure_type,lot,lot_title,nature,cpv,place_country,place_region,result,bids,winner,winner_id,winner_country,winner_city,winner_region,winner_size,winners,contract_value,currency,award_date,contract_date,framework,notice_value,notice_currency'.split(',')
def orgs(ext):
    o={}
    for c in ext.findall('g:Organizations/g:Organization/g:Company',N) if ext is not None else []:
        i=t(c,'a:PartyIdentification/b:ID'); p='a:PostalAddress/'
        o[i]=dict(name=t(c,'a:PartyName/b:Name'),id=t(c,'a:PartyLegalEntity/b:CompanyID'),country=t(c,p+'a:Country/b:IdentificationCode'),city=t(c,p+'b:CityName'),region=t(c,p+'b:CountrySubentityCode'),size=t(c,'h:CompanySizeCode'))
    return o
def read(raw):
    if b'eforms-sdk' not in raw: return 'old'
    r=E.fromstring(raw); ext=r.find('x:UBLExtensions/x:UBLExtension/x:ExtensionContent/f:EformsExtension',N)
    code=r.find('b:NoticeTypeCode',N); kind=(code.text or '').strip() if code is not None else ''
    if code is None:
        for c in r:
            if c.tag.endswith('NoticeTypeCode'): kind=(c.text or '').strip()
    if ext is None or not (kind.startswith('cn-') or kind.startswith('can-') and kind!='can-modif'): return None
    o=orgs(ext); buyers=[t(p,'a:Party/a:PartyIdentification/b:ID') for p in r.findall('a:ContractingParty',N)]; b=o.get(buyers[0] if buyers else '',{})
    pid=t(ext,'g:Publication/h:NoticePublicationID'); m=re.match(r'0*(\d+-\d{4})$',pid)
    pr=r.find('a:ProcurementProject',N)
    def project(p): return dict(nature=t(p,'b:ProcurementTypeCode'),cpv=t(p,'a:MainCommodityClassification/b:ItemClassificationCode')[:8],place_country=t(p,'a:RealizedLocation/a:Address/a:Country/b:IdentificationCode'),place_region=t(p,'a:RealizedLocation/a:Address/b:CountrySubentityCode'))
    base=dict(notice_id=m.group(1) if m else pid,published=day(t(ext,'g:Publication/h:PublicationDate')),uuid=t(r,'b:ID'),version=t(r,'b:VersionID'),replaces=t(ext,'g:Changes/h:ChangedNoticeIdentifier'),procedure_id=t(r,'b:ContractFolderID'),
        buyer=b.get('name',''),buyer_id=b.get('id',''),buyer_country=b.get('country',''),buyer_city=b.get('city',''),buyer_region=b.get('region',''),title=t(pr,'b:Name'),language=t(r,'b:NoticeLanguageCode'),procedure_type=t(r,'a:TenderingProcess/b:ProcedureCode'))
    lots=[l for l in r.findall('a:ProcurementProjectLot',N) if t(l,'b:ID').startswith('LOT')]
    whole=project(pr)
    if kind.startswith('cn-'):
        v,c=money(pr,'a:RequestedTenderTotal/b:EstimatedOverallContractAmount')
        ends=[day(t(l,'a:TenderingProcess/a:TenderSubmissionDeadlinePeriod/b:EndDate')) or day(t(l,'a:TenderingProcess/a:ParticipationRequestReceptionPeriod/b:EndDate')) for l in lots]
        eu=[t(l,'a:TenderingTerms/b:FundingProgramCode') for l in lots]
        return 't',[dict(base,**whole,kind=kind,buyers=len(buyers),estimated_value=v,currency=c,lots=len(lots),deadline=max(ends,default=''),eu_funded='true' if 'eu-funds' in eu else 'false' if eu and any(eu) else '')]
    res=ext.find('g:NoticeResult',N)
    if res is None: return 'a',[]
    nv,nc=money(res,'b:TotalAmount')
    if not nv: nv,nc=money(res,'h:TotalAmount')
    L={t(l,'b:ID'):l for l in lots}
    T={t(x,'b:ID'):x for x in res.findall('g:LotTender',N)}
    P={t(x,'b:ID'):[t(y,'b:ID') for y in x.findall('g:Tenderer',N)] for x in res.findall('g:TenderingParty',N)}
    C={}
    for c in res.findall('g:SettledContract',N):
        for x in c.findall('g:LotTender',N): C.setdefault(t(x,'b:ID'),c)
    out=[]
    for lr in res.findall('g:LotResult',N):
        lid=t(lr,'a:TenderLot/b:ID') or t(lr,'g:TenderLot/b:ID'); lot=L.get(lid); lp=lot.find('a:ProcurementProject',N) if lot is not None else None
        own=project(lp) if lp is not None else {}
        fw=[c.text for c in lot.findall('a:TenderingProcess/a:ContractingSystem/b:ContractingSystemTypeCode',N) if c.get('listName')=='framework-agreement'] if lot is not None else []
        fw='true' if fw and fw[0]!='none' else 'false' if fw else ''
        bids=''
        for s in lr.findall('g:ReceivedSubmissionsStatistics',N):
            if t(s,'h:StatisticsCode')=='tenders': bids=t(s,'h:StatisticsNumeric')
        row=dict(base,**{k:own.get(k) or whole[k] for k in whole},framework=fw,lot=lid,lot_title=t(lp,'b:Name'),result={'selec-w':'awarded','clos-nw':'not awarded','open-nw':'still open'}.get(t(lr,'b:TenderResultCode'),t(lr,'b:TenderResultCode')),bids=bids,notice_value=nv,notice_currency=nc)
        ids=[t(x,'b:ID') for x in lr.findall('g:LotTender',N)]; won=[i for i in ids if i in C] or ids
        n=0
        if row['result']=='awarded':
            for i in won:
                x=T.get(i); c=C.get(i)
                if x is None: continue
                v,cur=money(x,'a:LegalMonetaryTotal/b:PayableAmount'); who=P.get(t(x,'g:TenderingParty/b:ID'),[]) or ['']
                for w in who:
                    q=o.get(w,{})
                    out.append(dict(row,winner=q.get('name',''),winner_id=q.get('id',''),winner_country=q.get('country',''),winner_city=q.get('city',''),winner_region=q.get('region',''),winner_size=q.get('size',''),winners=len(who),contract_value=v,currency=cur,award_date=day(t(c,'b:AwardDate')),contract_date=day(t(c,'b:IssueDate')),framework='true' if t(c,'h:ContractFrameworkIndicator')=='true' else fw)); n+=1
        if not n: out.append(dict(row,winners=0))
    return 'a',out
def safe(x):
    name,raw=x
    try: return name,read(raw),None
    except Exception as e: return name,None,repr(e)[:200]
def members(f):
    for m in f:
        if m.isfile() and m.name.endswith('.xml'): yield m.name,f.extractfile(m).read()
        elif m.isfile() and m.name.endswith('.gz'):
            with tarfile.open(fileobj=f.extractfile(m),mode='r|gz') as inner: yield from members(inner)
if __name__=='__main__':
    path,out=sys.argv[1:3]; files={}; bad=0; n=0; first=''
    def w(k,d):
        if (k,d) not in files:
            f=open(f'{out}/{k}_{d}.csv','w',newline=''); c=csv.DictWriter(f,TENDERS if k=='t' else AWARDS,restval=''); c.writeheader(); files[k,d]=(f,c)
        return files[k,d][1]
    old=0
    with mp.Pool(4) as pool, tarfile.open(path,'r|gz') as pack:
        for name,got,err in pool.imap(safe,members(pack),32):
            n+=1; old+=got=='old'; d=re.search(r'(\d{8})_\d+/',name)
            d=d.group(1) if d else sys.exit('no day in '+name)
            w('t',d); w('a',d)
            if err: bad+=1; first=first or name+': '+err
            elif got and got!='old':
                for r in got[1]: w(got[0],d).writerow(r)
    for f,_ in files.values(): f.close()
    if n<100 or bad>n*0.01: sys.exit(f'{bad} of {n} notices of {path} were not read: {first}')
    print(f'{n} notices, {old} in the old format, {bad} not read {first}',file=sys.stderr)
`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_eu_tenders_${process.pid}`;
  const packages = "https://ted.europa.eu/packages";
  const there = async (path: string) => {
    for (let tries = 1; ; tries++) {
      const r = await fetch(`${packages}/${path}`, { method: "HEAD", signal: AbortSignal.timeout(60_000) }).catch(() => null);
      if (r?.ok) return true;
      if (r?.status === 404) return false;
      if (tries === 5) throw new Error(`${packages}/${path}: HTTP ${r?.status}`);
      await Bun.sleep(tries * 5000);
    }
  };
  const wanted: string[] = [];
  const span = process.env.EU_TENDERS_MONTHS;
  if (span) {
    const [first, last = first] = span.split("..");
    for (let [y, m] = first.split("-").map(Number); `${y}-${String(m).padStart(2, "0")}` <= last; m === 12 ? (y++, (m = 1)) : m++) wanted.push(`monthly/${y}-${m}`);
  } else {
    const issues = Number(process.env.EU_TENDERS_ISSUES ?? 6);
    const now = new Date();
    for (let year = now.getUTCFullYear(); wanted.length < issues && year > now.getUTCFullYear() - 2; year--) {
      const end = year === now.getUTCFullYear() ? now : new Date(Date.UTC(year, 11, 31));
      let n = 0;
      for (let d = new Date(Date.UTC(year, 0, 1)); d <= end; d.setUTCDate(d.getUTCDate() + 1)) if (d.getUTCDay() % 6) n++;
      for (; n > 0 && wanted.length < issues; n--) if (await there(`daily/${year}${String(n).padStart(5, "0")}`)) wanted.push(`daily/${year}${String(n).padStart(5, "0")}`);
    }
  }
  await (await import("node:fs/promises")).mkdir(`${dir}/days`, { recursive: true });
  await Bun.write(`${dir}/read.py`, READ);
  for (const path of wanted) {
    for (let tries = 1; ; tries++) {
      const p = Bun.spawnSync(["curl", "-fsSL", "-m", "1800", "-o", `${dir}/package.tgz`, `${packages}/${path}`]);
      if (p.exitCode === 0) break;
      if (tries === 5) throw new Error(`${packages}/${path}: ${p.stderr.toString().trim()}`);
      await Bun.sleep(tries * 20_000);
    }
    const p = Bun.spawnSync(["python3", "-I", `${dir}/read.py`, `${dir}/package.tgz`, `${dir}/days`]);
    if (p.exitCode !== 0) throw new Error(`${path}: ${p.stderr.toString().slice(-400)}`);
    console.error(`${path}: ${p.stderr.toString().trim()}`);
  }
  const days = [...new Bun.Glob("a_*.csv").scanSync(`${dir}/days`)].map((f) => f.slice(2, 10)).sort();
  if (!days.length) throw new Error("no day of TED was read");
  return { params: { dir: `${dir}/days`, days: days.join(","), years: [...new Set(days.map((d) => d.slice(0, 4)))].join(",") }, clean: [dir] };
}

const SQL = "-- Public tenders of the EU and its neighbours above the size that must be\n-- published in the EU's journal (TED), since 2024:\n--   eu_tenders  what is asked for: the buyer, what, how much, until when\n--   eu_awards   what came of it, lot by lot: who won, for how much, against how\n--               many bids; a lot nobody won has a row without a winner\n-- Norway, Switzerland, Iceland and the candidate countries publish there too.\n-- Notices are kept by day of publication; one corrected later is left out, its\n-- correction stays. Amounts are as published, slips included, and turned to euros\n-- at the ECB's average of the month. When companies win together (winners > 1)\n-- each has a row and value_eur is the whole contract's: share_eur divides it. A\n-- framework's amount is its ceiling, which some buyers (Romania's above all) give\n-- again for each winner, contract and later notice, so add up only the rows that\n-- are summable: no framework, and under a billion euros, above which most are\n-- slips. The same winner, lot and amount again in a notice is one row, times says\n-- how often. A third of January 2024 is missing, in an older format. Contract\n-- changes and contracts given without a call are not here. Downloaded first\n-- (windmill/fetch/eu_tenders.ts). Reuse with the source credited.\n\n-- The folder of the files, their days (20261224) and those days' years.\nPARAM dir STRING;\nPARAM days STRING;\nPARAM years STRING;\n\nFOR EACH ROW OF (SELECT d FROM (SELECT $days AS all_days FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_days, ',')) AS d) AS (d)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/lake/eu_tenders/${d}.parquet' REPLACE AS\n  SELECT CAST($d AS INT) AS day, * EXCEPT (published, version, buyers, lots, deadline, estimated_value, eu_funded),\n         TRY_CAST(published AS DATE) AS published, TRY_CAST(version AS INT) AS version, TRY_CAST(buyers AS INT) AS buyers, TRY_CAST(lots AS INT) AS lots, TRY_CAST(deadline AS DATE) AS deadline,\n         TRY_CAST(estimated_value AS DOUBLE) AS estimated_value, CASE eu_funded WHEN 'true' THEN true WHEN 'false' THEN false END AS eu_funded, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/t_${d}.csv' WITH (format = 'csv', all_varchar = true)) t;\n\n  LOAD INTO 's3://vent-data/lake/eu_awards/${d}.parquet' REPLACE AS\n  SELECT CAST($d AS INT) AS day, * EXCEPT (published, version, bids, winners, contract_value, notice_value, award_date, contract_date, framework),\n         TRY_CAST(published AS DATE) AS published, TRY_CAST(version AS INT) AS version, TRY_CAST(bids AS INT) AS bids, TRY_CAST(winners AS INT) AS winners, TRY_CAST(contract_value AS DOUBLE) AS contract_value,\n         TRY_CAST(notice_value AS DOUBLE) AS notice_value, TRY_CAST(award_date AS DATE) AS award_date, TRY_CAST(contract_date AS DATE) AS contract_date, CASE framework WHEN 'true' THEN true WHEN 'false' THEN false END AS framework, now() AS fetched_at\n  FROM (SELECT * FROM '${dir}/a_${d}.csv' WITH (format = 'csv', all_varchar = true)) a;\nEND FOR;\n\nFOR EACH ROW OF (SELECT y FROM (SELECT $years AS all_years FROM RANGE(1)) x CROSS JOIN UNNEST(SPLIT(all_years, ',')) AS y) AS (y)\n  SEQUENTIAL\n  LOAD INTO 's3://vent-data/serve/eu_tenders/${y}.parquet' REPLACE AS\n  WITH fx AS (SELECT currency, year(date) * 100 + month(date) AS ym, avg(per_euro) AS per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' WHERE date >= DATE '2023-01-01' GROUP BY currency, year(date) * 100 + month(date)),\n  last_fx AS (SELECT currency, per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' QUALIFY row_number() OVER (PARTITION BY currency ORDER BY date DESC) = 1),\n  c AS (SELECT iso3, iso2 FROM 's3://vent-data/serve/wdi_countries.parquet'),\n  gone AS (SELECT DISTINCT lower(ltrim(replaces, '0')) AS k FROM 's3://vent-data/lake/eu_tenders/' WHERE replaces <> '' AND day >= CAST($y AS INT) * 10000)\n  SELECT t.notice_id, t.published, COALESCE(bc.iso2, t.buyer_country) AS buyer_country, t.buyer, NULLIF(t.buyer_id, '') AS buyer_id, NULLIF(t.buyer_city, '') AS buyer_city, NULLIF(t.buyer_region, '') AS buyer_region, t.buyers,\n         t.title, t.language, t.procedure_type, t.nature, t.cpv, COALESCE(pc.iso2, NULLIF(t.place_country, '')) AS place_country, NULLIF(t.place_region, '') AS place_region,\n         t.estimated_value, NULLIF(t.currency, '') AS currency, CASE WHEN t.currency = 'EUR' THEN t.estimated_value ELSE t.estimated_value / COALESCE(fx.per_euro, lf.per_euro) END AS estimated_eur,\n         t.lots, t.deadline, t.eu_funded, t.procedure_id, t.fetched_at\n  FROM 's3://vent-data/lake/eu_tenders/' t\n  LEFT JOIN c bc ON bc.iso3 = t.buyer_country LEFT JOIN c pc ON pc.iso3 = t.place_country\n  LEFT JOIN fx ON fx.currency = t.currency AND fx.ym = t.day / 100 LEFT JOIN last_fx lf ON lf.currency = t.currency\n  LEFT JOIN gone g1 ON g1.k = t.notice_id LEFT JOIN gone g2 ON g2.k = lower(ltrim(t.uuid || '-' || lpad(CAST(t.version AS VARCHAR), 2, '0'), '0'))\n  WHERE t.day / 10000 = CAST($y AS INT) AND g1.k IS NULL AND g2.k IS NULL\n  ORDER BY buyer_country, cpv, published, notice_id;\n\n  LOAD INTO 's3://vent-data/serve/eu_awards/${y}.parquet' REPLACE AS\n  SELECT v.*, NOT COALESCE(v.framework, false) AND v.share_eur < 1000000000 AS summable\n  FROM (\n  WITH fx AS (SELECT currency, year(date) * 100 + month(date) AS ym, avg(per_euro) AS per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' WHERE date >= DATE '2023-01-01' GROUP BY currency, year(date) * 100 + month(date)),\n  last_fx AS (SELECT currency, per_euro FROM 's3://vent-data/serve/ecb_fx.parquet' QUALIFY row_number() OVER (PARTITION BY currency ORDER BY date DESC) = 1),\n  c AS (SELECT iso3, iso2 FROM 's3://vent-data/serve/wdi_countries.parquet'),\n  gone AS (SELECT DISTINCT lower(ltrim(replaces, '0')) AS k FROM 's3://vent-data/lake/eu_awards/' WHERE replaces <> '' AND day >= CAST($y AS INT) * 10000),\n  d AS (\n    SELECT *, count(*) OVER (PARTITION BY notice_id, lot, winner, winner_id, contract_value) AS times FROM 's3://vent-data/lake/eu_awards/' WHERE day / 10000 = CAST($y AS INT)\n    QUALIFY row_number() OVER (PARTITION BY notice_id, lot, winner, winner_id, contract_value ORDER BY contract_date) = 1\n  )\n  SELECT a.notice_id, a.published, COALESCE(bc.iso2, a.buyer_country) AS buyer_country, a.buyer, NULLIF(a.buyer_id, '') AS buyer_id, NULLIF(a.buyer_city, '') AS buyer_city, NULLIF(a.buyer_region, '') AS buyer_region,\n         a.title, a.language, a.procedure_type, a.lot, NULLIF(a.lot_title, '') AS lot_title, a.nature, a.cpv, COALESCE(pc.iso2, NULLIF(a.place_country, '')) AS place_country, NULLIF(a.place_region, '') AS place_region,\n         a.result, a.bids, NULLIF(a.winner, '') AS winner, NULLIF(a.winner_id, '') AS winner_id, COALESCE(wc.iso2, NULLIF(a.winner_country, '')) AS winner_country, NULLIF(a.winner_city, '') AS winner_city, NULLIF(a.winner_region, '') AS winner_region,\n         NULLIF(a.winner_size, '') AS winner_size, a.winners, a.contract_value, NULLIF(a.currency, '') AS currency,\n         CASE WHEN a.currency = 'EUR' THEN a.contract_value ELSE a.contract_value / COALESCE(fx.per_euro, lf.per_euro) END AS value_eur,\n         CASE WHEN a.currency = 'EUR' THEN a.contract_value ELSE a.contract_value / COALESCE(fx.per_euro, lf.per_euro) END / a.winners AS share_eur,\n         CASE WHEN year(a.award_date) >= 2010 THEN a.award_date END AS award_date, CASE WHEN year(a.contract_date) >= 2010 THEN a.contract_date END AS contract_date, a.framework, a.times, a.procedure_id, a.fetched_at\n  FROM d a\n  LEFT JOIN c bc ON bc.iso3 = a.buyer_country LEFT JOIN c pc ON pc.iso3 = a.place_country LEFT JOIN c wc ON wc.iso3 = a.winner_country\n  LEFT JOIN fx ON fx.currency = a.currency AND fx.ym = a.day / 100 LEFT JOIN last_fx lf ON lf.currency = a.currency\n  LEFT JOIN gone g1 ON g1.k = a.notice_id LEFT JOIN gone g2 ON g2.k = lower(ltrim(a.uuid || '-' || lpad(CAST(a.version AS VARCHAR), 2, '0'), '0'))\n  WHERE g1.k IS NULL AND g2.k IS NULL\n  ) v\n  ORDER BY buyer_country, cpv, published, notice_id, lot;\nEND FOR;\n";

export async function main() {
  const got = await prepare();
  try {
    return await runPipeline("eu_tenders", SQL, got.params);
  } finally {
    for (const f of got.clean) await rm(f, { recursive: true, force: true });
  }
}
