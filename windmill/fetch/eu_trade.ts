/** Eurostat's monthly files of EU trade (Comext): the last three months it has, or
 * those of EU_TRADE_MONTHS (`2025-01..2025-06`; from 2002-01 on). They are 7z
 * archives of one LZMA stream, which Python's own library unpacks once their
 * header is read, so no 7z program is needed. */
const UN7Z = String.raw`import sys,struct,lzma,zlib
def un7z(path,out):
    f=open(path,'rb'); h=f.read(32); assert h[:6]==b'7z\xbc\xaf\x27\x1c','not 7z'
    off,size,_=struct.unpack('<QQI',h[12:32]); f.seek(32+off); b=f.read(size)
    def num(p):
        x=b[p]; p+=1; m=0x80; v=0
        for i in range(8):
            if not x&m: return v+((x&(m-1))<<(8*i)),p
            v|=b[p]<<(8*i); p+=1; m>>=1
        return v,p
    def streams(p):
        pos=0;packs=[];co=None;uns=[];crc=None
        while True:
            t=b[p]; p+=1
            if t==0: break
            if t==6:
                pos,p=num(p); n,p=num(p)
                while b[p]!=0:
                    i=b[p]; p+=1
                    if i==9:
                        for _ in range(n): s,p=num(p); packs.append(s)
                    elif i==10: assert b[p]==1; p+=1+4*n
                p+=1
            elif t==7:
                assert b[p]==11; p+=1; nf,p=num(p); assert nf==1 and b[p]==0; p+=1; nc,p=num(p); co=[]
                for _ in range(nc):
                    fl=b[p]; p+=1; idl=fl&15; cid=b[p:p+idl]; p+=idl; pr=b''
                    if fl&0x10: ni,p=num(p); no,p=num(p)
                    if fl&0x20: l,p=num(p); pr=b[p:p+l]; p+=l
                    co.append((cid,pr))
                for _ in range(nc-1): _,p=num(p); _,p=num(p)
                assert b[p]==12; p+=1
                for _ in range(nc): u,p=num(p); uns.append(u)
                if b[p]==10: p+=2+4
                assert b[p]==0; p+=1
            elif t==8:
                if b[p]==10: assert b[p+1]==1,'no checksum'; crc,=struct.unpack('<I',b[p+2:p+6]); p+=6
                assert b[p]==0,'more than one file'; p+=1
        return pos,packs,co,uns,p,crc
    def dec(co):
        assert len(co)==1,co; cid,pr=co[0]
        if cid==b'\x21': bits=pr[0]; d=(2|(bits&1))<<(bits//2+11) if bits<40 else 0xffffffff; flt={'id':lzma.FILTER_LZMA2,'dict_size':d}
        elif cid==b'\x03\x01\x01': x=pr[0]; flt={'id':lzma.FILTER_LZMA1,'dict_size':struct.unpack('<I',pr[1:5])[0],'lc':x%9,'lp':x//9%5,'pb':x//45}
        else: raise SystemExit(f'unknown method {cid.hex()}')
        return lzma.LZMADecompressor(format=lzma.FORMAT_RAW,filters=[flt])
    p=0
    if b[0]==0x17:
        pos,packs,co,uns,_,_=streams(1); f.seek(32+pos); b=dec(co).decompress(f.read(packs[0]),uns[0])
    assert b[0]==1; p=1
    if b[p]==4: pos,packs,co,uns,p,crc=streams(p+1)
    d=dec(co); f.seek(32+pos); left=packs[0]; n=0; got=0
    with open(out,'wb') as o:
        while n<uns[-1]:
            c=f.read(min(1<<20,left)) if left and d.needs_input else b''; left-=len(c); x=d.decompress(c,1<<24)
            o.write(x); n+=len(x); got=zlib.crc32(x,got); assert x or c or left,'cut short'
    assert crc in (None,got),'checksum'
    return co[0][0].hex(),n
un7z(*sys.argv[1:3])
`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const dir = `/tmp/vent_data_eu_trade_${process.pid}`;
  const files = "https://ec.europa.eu/eurostat/api/dissemination/files/";
  const get = async (query: string) => {
    for (let tries = 1; ; tries++) {
      try {
        const r = await fetch(`${files}?${query}`, { signal: AbortSignal.timeout(300_000) });
        if (!r.ok) throw new Error(`HTTP ${r.status}`);
        return r;
      } catch (e) {
        if (tries === 5) throw new Error(`${files}?${query}: ${(e as Error).message}`);
        await Bun.sleep(tries * 5000);
      }
    }
  };
  const there = [...new Set([...(await (await get("dir=comext/COMEXT_DATA/PRODUCTS")).text()).matchAll(/full_v2_(\d{4})(\d\d)\.7z/g)].map((m) => `${m[1]}-${m[2]}`))].filter((m) => !m.endsWith("52")).sort();
  if (there.length < 100) throw new Error(`${there.length} months of Comext, over 200 expected: Eurostat moved them`);
  const [first, last] = process.env.EU_TRADE_MONTHS?.split("..") ?? [there.at(-3)!, there.at(-1)!];
  const months = there.filter((m) => m >= first && m <= (last ?? first));
  if (!months.length) throw new Error(`no month of Comext in ${process.env.EU_TRADE_MONTHS}`);
  await Bun.write(`${dir}/un7z.py`, UN7Z);
  for (const m of months) {
    await Bun.write(`${dir}/${m}.7z`, await get(`file=comext/COMEXT_DATA/PRODUCTS/full_v2_${m.replace("-", "")}.7z`));
    const p = Bun.spawnSync(["python3", "-I", `${dir}/un7z.py`, `${dir}/${m}.7z`, `${dir}/${m}.csv`]);
    if (p.exitCode !== 0) throw new Error(`could not unpack Comext's ${m}: ${p.stderr.toString().slice(-300)}`);
    await Bun.file(`${dir}/${m}.7z`).delete();
  }
  return { params: { dir, months: months.join(",") }, clean: [dir] };
}
