/** Brazil's foreign trade (Comex Stat's raw data): the exports and imports of this
 * year and the last, or of the years in TRADE_YEARS (`2003` or `1997-2003`), and
 * the names of products, countries, units, customs offices and ways of transport; and the same trade by city, by
 * product group (SH4). The server drops connections that
 * come together, so files come one by one, going on where one broke; each year is
 * then checked against the ministry's own count of lines and dollars.
 *
 * The server does not send the certificate that links its own to GlobalSign's
 * root, so that one is given here (AC SERPRO AR46 OV TLS CA 2025, valid to
 * 2030-10-15); the server's is still checked against it and the usual roots. */
const SERPRO_CA = `-----BEGIN CERTIFICATE-----
MIIFpzCCA4+gAwIBAgIRAIRx9G2LfAoKwTKl53hyfAswDQYJKoZIhvcNAQELBQAw
RjELMAkGA1UEBhMCQkUxGTAXBgNVBAoTEEdsb2JhbFNpZ24gbnYtc2ExHDAaBgNV
BAMTE0dsb2JhbFNpZ24gUm9vdCBSNDYwHhcNMjUxMDE1MDMxMDI1WhcNMzAxMDE1
MDAwMDAwWjByMQswCQYDVQQGEwJCUjE7MDkGA1UEChMyU0VSVklDTyBGRURFUkFM
IERFIFBST0NFU1NBTUVOVE8gREUgREFET1MgKFNFUlBSTykxJjAkBgNVBAMTHUFD
IFNFUlBSTyBBUjQ2IE9WIFRMUyBDQSAyMDI1MIIBIjANBgkqhkiG9w0BAQEFAAOC
AQ8AMIIBCgKCAQEAyMRQ+shSUPjCphR87q8phTDqKNHDF4vPorY+Fyj6LQw75f6Z
cv1sGTbeqfNlrvh9hj1ealgKX/EfBnOVUzFzT0r0SoiLrXL7aun+qnIie7jpaTRd
BuvzSvjfYFVuHs9z+s2iTytmKb1AqJ3NhOvSnrrO6Bz/0ofBjaiwahAQip7SVpdA
LuZOIckg1cW9tHjJTrJKcgsk6IBSLiCI38Wq7G3v5umngmAzCCUadC3ZMz8e7sHj
I7GEo/AKG5SPHysNL44SEhzTLU+aywXMQ+n/g4+71KMbJyKoAeHHx0bv1AjLj3QS
YeG/3caYWlKVLjt7sl882Z7wY9vmlsYcH82jxQIDAQABo4IBYjCCAV4wDgYDVR0P
AQH/BAQDAgGGMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBIGA1UdEwEB/wQIMAYBAf8C
AQAwHQYDVR0OBBYEFEFQmVF44XVOwf9nFeEu0LIj1D2GMB8GA1UdIwQYMBaAFANc
q3OBh6jMsKbVlOI2lkn/BZksMHsGCCsGAQUFBwEBBG8wbTAuBggrBgEFBQcwAYYi
aHR0cDovL29jc3AuZ2xvYmFsc2lnbi5jb20vcm9vdHI0NjA7BggrBgEFBQcwAoYv
aHR0cDovL3NlY3VyZS5nbG9iYWxzaWduLmNvbS9jYWNlcnQvcm9vdHI0Ni5jcnQw
NgYDVR0fBC8wLTAroCmgJ4YlaHR0cDovL2NybC5nbG9iYWxzaWduLmNvbS9yb290
cjQ2LmNybDAuBgNVHSAEJzAlMAgGBmeBDAECAjAMBgorBgEEAaAyCgECMAsGCSsG
AQQBoDIBFDANBgkqhkiG9w0BAQsFAAOCAgEAMuKjBsN1ZzTAC+2mPeg0WHz24WGF
zmR4YZgNAdniTXKZXlCwB7Sdgfx/O7nM0dDKJXvDSHM4U7A7ZIm9Kii1kDAIsi9P
UQg0uSX002FHw+6//EWxAjYp2SealDrNewpu31SWBwuY6cqwbrlIRaO5meyQL+iN
ZxNfQX7Xz2q2LJqbn5KXIaYXyUy8QGXWSJR4ezZUMFQK6MY48h8IFjxjh709yQiQ
wm6UH9pR+uCllCD0yF5GvbaII1MVp3BYud99IOu0Pcl1UPxtDsLPNy6gndm9gwDS
imc3lE6kzLdVdlDyVM/d5yY5g16OLMgAqdT0NH2rZMviIsanM3Wj8QDx2QFwoa5+
eN4gc1gCT45oiSzX4yHs61Hve+X9pArxv131lsIg5ycS+MGfF2d9PihcrJxUx0s/
dk+5Y1b9LUdDQm9VRFhaU3fhCxoTpchNZhPJpVecP7wuc+7DaphfI/y5UIKOh4dr
NpUPEy65MXw9zz/DOrFK1s4d9iz6Zk9oriZkeQq6Hzs3rQ5IZ4xWSBE6eZXYmuJF
octVsACXaDuOPSWmSAWnZQWRR/8r6lettq614jWzhFTVtV9lPCcY47r3+owtYqDG
V4NDxqRf0TrkkbR2kiPh4x1cdM9sjQukc3CkTThHXHQCP9TULHO2cgz2Oys2kBav
BheS1LHxSa8rZ7o=
-----END CERTIFICATE-----`;

async function prepare(): Promise<{ params: Record<string, string>; clean: string[] }> {
  const { appendFile, mkdir, rm, stat } = await import("node:fs/promises");
  const { rootCertificates } = await import("node:tls");
  const base = "https://balanca.mdic.gov.br/balanca/bd/";
  const dir = `/tmp/vent_data_foreign_trade_${process.pid}`;
  await mkdir(dir, { recursive: true });
  const now = new Date().getUTCFullYear();
  const [first, last] = process.env.TRADE_YEARS ? process.env.TRADE_YEARS.split("-").map(Number) : [now - 1, now];
  const years = Array.from({ length: (last ?? first) - first + 1 }, (_, i) => first + i);

  const get = async (path: string, to: string): Promise<boolean> => {
    const file = `${dir}/${to}`;
    await rm(file, { force: true });
    for (let tries = 1; ; tries++) {
      const have = await stat(file).then((s) => s.size, () => 0);
      try {
        const r = await fetch(base + path, {
          headers: have ? { Range: `bytes=${have}-` } : {},
          tls: { ca: [...rootCertificates, SERPRO_CA] },
          signal: AbortSignal.timeout(600_000),
        } as RequestInit);
        if (r.status === 404) return false;
        if (r.status !== (have ? 206 : 200)) throw new Error(`HTTP ${r.status}`);
        const whole = have + Number(r.headers.get("content-length"));
        for await (const part of r.body as unknown as AsyncIterable<Uint8Array>) await appendFile(file, part);
        const got = (await stat(file)).size;
        if (got !== whole) throw new Error(`${got} bytes of ${whole}`);
        return true;
      } catch (e) {
        if (tries === 8) throw new Error(`${base + path}: ${(e as Error).message}`);
        await Bun.sleep(tries * 3000);
      }
    }
  };

  for (const [path, to] of [["tabelas/NCM.csv", "products.csv"], ["tabelas/NCM_SH.csv", "groups.csv"], ["tabelas/PAIS.csv", "countries.csv"], ["tabelas/NCM_UNIDADE.csv", "units.csv"], ["tabelas/URF.csv", "offices.csv"], ["tabelas/VIA.csv", "ways.csv"]])
    if (!(await get(path, to))) throw new Error(`${base + path} is gone: the ministry's files changed`);

  let loaded = years;
  for (const [folder, end] of [["ncm", ""], ["mun", "_MUN"]]) for (const flow of ["EXP", "IMP"]) {
    await get(`comexstat-bd/${folder}/${flow}_TOTAIS_CONFERENCIA${end}.csv`, "totals.csv");
    const totals = (await Bun.file(`${dir}/totals.csv`).text()).split(/\r?\n/).map((l) => l.replaceAll('"', "").split(";"));
    const head = totals[0];
    for (const y of years) {
      const name = `${flow}_${y}${end}.csv`;
      if (!(await get(`comexstat-bd/${folder}/${name}`, name))) {
        if (y === now) { loaded = loaded.filter((x) => x !== y); continue; }
        throw new Error(`no ${name}: the ministry's files changed`);
      }
      const want = totals.find((t) => t[0] === name);
      if (!want) throw new Error(`${name} is not among the ministry's totals`);
      let lines = 0, usd = 0n, rest = "", at = -1;
      const read = (l: string) => {
        if (!l) return;
        const c = l.split(";");
        if (at < 0) { at = c.findIndex((x) => x.replaceAll('"', "") === "VL_FOB"); return; }
        lines++;
        usd += BigInt(c[at]);
      };
      const text = new TextDecoder("latin1");
      for await (const part of Bun.file(`${dir}/${name}`).stream() as unknown as AsyncIterable<Uint8Array>) {
        const ls = (rest + text.decode(part, { stream: true })).split(/\r?\n/);
        rest = ls.pop()!;
        for (const l of ls) read(l);
      }
      read(rest.trim());
      const wl = want[head.indexOf("NUMERO_LINHAS")], wu = want[head.indexOf("VL_FOB")];
      if (String(lines) !== wl || String(usd) !== wu) throw new Error(`${name}: ${lines} lines and US$ ${usd}, where the ministry counts ${wl} and ${wu}`);
    }
  }
  if (!loaded.length) throw new Error("no year to load");
  return { params: { dir, first_year: String(loaded[0]), last_year: String(loaded.at(-1)) }, clean: [dir] };
}
