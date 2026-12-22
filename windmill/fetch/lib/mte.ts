// with lib/ftp.ts
const SERVER = "ftp://ftp.mtps.gov.br/pdet/microdados/";
/** Unpacks the one file of a 7z archive (LZMA or LZMA2), checking its sum. Python
 * does it, whose own library has the method and Bun's doesn't. */
const UN7Z = String.raw`
import io, lzma, struct, sys, zlib

def number(f):
    first = f.read(1)[0]; mask = 0x80; value = 0
    for i in range(8):
        if not first & mask:
            return value | (first & (mask - 1)) << (8 * i)
        value |= f.read(1)[0] << (8 * i); mask >>= 1
    return value

def digests(f, n):
    some = [True] * n
    if not f.read(1)[0]:
        bits = f.read((n + 7) // 8); some = [bool(bits[i // 8] & 0x80 >> i % 8) for i in range(n)]
    return [struct.unpack("<I", f.read(4))[0] if s else None for s in some]

def streams(f):
    at = 0; packed = []; coder = None; size = None; crc = None
    while (kind := number(f)) != 0:
        if kind == 6:
            at = number(f); n = number(f)
            while (k := number(f)) != 0:
                if k == 9: packed = [number(f) for _ in range(n)]
                elif k == 10: digests(f, n)
        elif kind == 7:
            while (k := number(f)) != 0:
                if k == 11:
                    if number(f) != 1 or f.read(1)[0] or number(f) != 1: sys.exit("a 7z of more than one file or method")
                    flag = f.read(1)[0]; name = f.read(flag & 15)
                    if flag & 16: sys.exit("a 7z method of many streams")
                    coder = (name, f.read(number(f)) if flag & 32 else b"")
                elif k == 12: size = number(f)
                elif k == 10: crc = digests(f, 1)[0]
        elif kind == 8:
            while (k := number(f)) != 0:
                if k == 13:
                    if number(f) != 1: sys.exit("a 7z of more than one file")
                elif k == 10: crc = digests(f, 1)[0]
            break
    return at, packed[0], coder, size, crc

def unpack(f, info, write):
    at, packed, (name, props), size, crc = info
    if name == b"\x03\x01\x01":
        d = props[0]; how = {"id": lzma.FILTER_LZMA1, "lc": d % 9, "lp": d // 9 % 5, "pb": d // 45, "dict_size": max(4096, struct.unpack("<I", props[1:5])[0])}
    elif name == b"\x21":
        b = props[0]; how = {"id": lzma.FILTER_LZMA2, "dict_size": 0xFFFFFFFF if b == 40 else (2 | b & 1) << (b // 2 + 11)}
    else: sys.exit(f"7z method {name.hex()} is not read")
    codec = lzma.LZMADecompressor(lzma.FORMAT_RAW, filters=[how]); f.seek(32 + at); done = 0; sum_ = 0
    while done < size:
        got = b"" if not packed else f.read(min(1 << 20, packed)); packed -= len(got)
        out = codec.decompress(got)[: size - done]
        if not got and not out: sys.exit("a 7z archive cut short")
        done += len(out); sum_ = zlib.crc32(out, sum_); write(out)
    if crc is not None and crc != sum_: sys.exit("a damaged 7z archive")

with open(sys.argv[1], "rb") as f, open(sys.argv[2], "wb") as to:
    head = f.read(32)
    if head[:6] != b"7z\xbc\xaf\x27\x1c": sys.exit("not a 7z archive")
    at, size = struct.unpack("<QQ", head[12:28]); f.seek(32 + at); h = io.BytesIO(f.read(size))
    kind = number(h)
    while kind == 23:
        out = io.BytesIO(); unpack(f, streams(h), out.write); h = io.BytesIO(out.getvalue()); kind = number(h)
    if kind != 1 or number(h) != 4: sys.exit("a 7z header not understood")
    unpack(f, streams(h), to.write)
`;
const un7z = async (archive: string, to: string) => {
  const p = Bun.spawn(["python3", "-I", "-c", UN7Z, archive, to], { stdout: "ignore", stderr: "pipe" });
  const [said, code] = await Promise.all([new Response(p.stderr).text(), p.exited]);
  if (code !== 0) throw new Error(`${archive}: ${said.trim().split("\n").at(-1)}`);
};
