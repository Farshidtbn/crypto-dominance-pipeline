#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
cpk_pure.py - reads the .cpk packs made by candle_pack.py WITHOUT numpy (standard library only), so it also works in pypy3.
The numbers it returns are bit-for-bit the same as candle_pack.py / the original csv.

  names, cols, unit = read_cpk("file.cpk", need=None)      # cols: dict column -> python list (time stamp column = ints in the original unit)
  t, h, l, c = load_ohlc("file.cpk" | "folder_of_cpk", t_from_ms, t_to_ms)   # the 4 lists the ft.py strategy needs (open time ms, high, low, close)
"""
import os, glob, json, lzma, struct
from array import array

_TC = {"|i1": "b", "<i1": "b", "<i2": "h", "<i4": "i", "<i8": "q", "<f8": "d", "|u1": "B", "<u2": "H", "<u4": "I", "<u8": "Q"}
_P = struct.Struct("<d"); _Q = struct.Struct("<q")


def _arr(raw, pos, a):
    tc = _TC[a["dtype"]]; ar = array(tc); nb = ar.itemsize * a["len"]; ar.frombytes(raw[pos:pos + nb])
    if struct.pack("=H", 1) != struct.pack("<H", 1): ar.byteswap()                      # big-endian machines (not phones)
    return ar, pos + nb


def read_cpk(path, need=None):
    blob = open(path, "rb").read()
    if blob[:4] != b"CPK1": raise ValueError("not a candle pack: " + path)
    hl = struct.unpack("<I", blob[4:8])[0]; meta = json.loads(blob[8:8 + hl]); raw = lzma.decompress(blob[8 + hl:]); pos = 0
    names = meta["names"]; t = meta["ts"]
    d, pos = _arr(raw, pos, t["arr"]); first = t["first"]; div = t["div"]; ts = [first]; cur = first
    for x in d: cur += x * div; ts.append(cur)
    order = list(meta["col"].keys()); arrs = {}
    for c in order: arrs[c], pos = _arr(raw, pos, meta["col"][c]["arr"])                 # same order as written
    cache = {}; ints = {}

    def get_q(c):                                                                        # integer ticks of a delta/rel column
        if c in ints: return ints[c]
        i = meta["col"][c]; a = arrs[c]
        if i["plan"] == "delta":
            q = []; s = 0
            for x in a: s += x; q.append(s)
        else:                                                                            # rel: reference close minus stored difference
            ref = get_q(i["ref"]); q = [r - x for r, x in zip(ref, a)]
        ints[c] = q; return q

    def get(c):
        if c in cache: return cache[c]
        i = meta["col"][c]; p = i["plan"]
        if p in ("delta", "rel"):
            k = 10.0 ** i["scale"]; out = [x / k for x in get_q(c)]
        elif p == "mid":
            qb, qa = get_q(i["b"]), get_q(i["a"]); k = 2.0 * 10.0 ** i["s"]; out = []
            for u, v, r in zip(qb, qa, arrs[c]):
                bits = _Q.unpack(_P.pack((u + v) / k))[0] + r; out.append(_P.unpack(_Q.pack(bits))[0])
        else: out = arrs[c].tolist()
        cache[c] = out; return out

    cols = {names[0]: ts}
    for c in names[1:]:
        if need is None or c in need: cols[c] = get(c)
    return names, cols, meta.get("unit", "s")


def _files(path):
    return [path] if os.path.isfile(path) else sorted(glob.glob(os.path.join(path, "*.cpk")))


def load_ohlc(path, t_from_ms=None, t_to_ms=None):
    """open-time (ms), high, low, close lists from a .cpk file or a folder of .cpk files; same filtering as ft.py's zip loader"""
    ot_l, hi, lo, cl = [], [], [], []
    for f in _files(path):
        names, cols, unit = read_cpk(f, {"high", "low", "close"}); t = cols[names[0]]
        if unit == "us": t = [x // 1000 for x in t]
        elif unit in ("s", "iso"): t = [x * 1000 for x in t]
        H, L, C = cols["high"], cols["low"], cols["close"]
        for j in range(len(t)):
            x = t[j]
            if (t_from_ms is not None and x < t_from_ms) or (t_to_ms is not None and x > t_to_ms): continue
            ot_l.append(x); hi.append(H[j]); lo.append(L[j]); cl.append(C[j])
    return ot_l, hi, lo, cl
# ===== END OF FILE cpk_pure.py =====
