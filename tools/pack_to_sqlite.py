#!/usr/bin/env python3
"""Convert Overture NDJSON country packs to SQLite packs with FTS5 trigram.

Per Claude plan (2026-12-12): pack = SQLite per country, FTS5 trigram on
normalized name, geohash spatial index, slim columns, confidence >= 0.4
(Saudi-tuned threshold), gzip compressed (Dart has no zstd in stdlib;
gzip keeps on-device decompression dependency-free).

Usage: pack_to_sqlite.py [CC ...]   (default: all packs in ../packs)
Writes packs/<cc>.db.gz and updates packs/manifest.json (format sqlite-v1).
"""
import gzip, hashlib, json, os, re, sqlite3, sys, unicodedata

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PACKS = os.path.join(BASE, "packs")
CONF_MIN = 0.4

HINDI = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")


def normalize_ar(s):
    if not s:
        return ""
    t = unicodedata.normalize("NFKC", s).translate(HINDI).lower().strip()
    t = re.sub(r"[\u064B-\u065F\u0670\u0640]", "", t)
    t = re.sub(r"[إأآٱ]", "ا", t).replace("ى", "ي").replace("ة", "ه")
    return re.sub(r"\s+", " ", t).strip()


GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz"


def geohash(lat, lon, precision=7):
    lat_range, lon_range = [-90.0, 90.0], [-180.0, 180.0]
    bits, even = [], True
    while len(bits) < precision * 5:
        if even:
            mid = sum(lon_range) / 2
            if lon >= mid:
                bits.append(1); lon_range[0] = mid
            else:
                bits.append(0); lon_range[1] = mid
        else:
            mid = sum(lat_range) / 2
            if lat >= mid:
                bits.append(1); lat_range[0] = mid
            else:
                bits.append(0); lat_range[1] = mid
        even = not even
    out = ""
    for i in range(0, len(bits), 5):
        v = 0
        for b in bits[i:i + 5]:
            v = v * 2 + b
        out += GEOHASH_ALPHABET[v]
    return out


SCHEMA = """
CREATE TABLE places(
  id TEXT PRIMARY KEY, name TEXT, name_ar TEXT, name_en TEXT,
  category TEXT, basic_category TEXT, hierarchy TEXT,
  phone TEXT, website TEXT, address TEXT, locality TEXT, region TEXT,
  postcode TEXT, country TEXT, lat REAL, lon REAL, geohash TEXT,
  confidence REAL, name_norm TEXT, search_norm TEXT);
CREATE INDEX idx_places_geohash ON places(geohash);
CREATE INDEX idx_places_category ON places(category);
CREATE INDEX idx_places_locality ON places(locality);
CREATE VIRTUAL TABLE places_fts USING fts5(
  name_norm, category, locality_norm, tokenize='trigram');
CREATE TABLE pack_meta(key TEXT PRIMARY KEY, value TEXT);
"""


def convert(cc):
    src = os.path.join(PACKS, f"{cc.lower()}.json.gz")
    db_path = os.path.join(PACKS, f"{cc.lower()}.db")
    if os.path.exists(db_path):
        os.remove(db_path)
    con = sqlite3.connect(db_path)
    con.executescript(SCHEMA)
    kept = dropped_conf = total = 0
    rows, fts_rows = [], []
    with gzip.open(src, "rt", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            total += 1
            j = json.loads(line)
            conf = j.get("confidence")
            if conf is not None and conf < CONF_MIN:
                dropped_conf += 1
                continue
            addr = j.get("address") or {}
            if isinstance(addr, str):
                addr = {"freeform": addr}
            name = j.get("name") or j.get("name_ar") or j.get("name_en")
            if not name:
                continue
            locality = addr.get("locality")
            hierarchy = " ".join(j.get("hierarchy") or [])
            search_norm = normalize_ar(" ".join(filter(None, [
                name, j.get("name_ar"), j.get("name_en"),
                j.get("category"), j.get("basic_category"), hierarchy,
                locality, addr.get("region")])))
            lat, lon = j.get("lat"), j.get("lon")
            rows.append((
                j.get("id"), name, j.get("name_ar"), j.get("name_en"),
                j.get("category"), j.get("basic_category"), hierarchy,
                j.get("phone"), j.get("website"), addr.get("freeform"),
                locality, addr.get("region"), addr.get("postcode"),
                addr.get("country") or cc, lat, lon,
                geohash(lat, lon) if lat is not None and lon is not None else None,
                conf, normalize_ar(name), search_norm))
            fts_rows.append((normalize_ar(
                " ".join(filter(None, [name, j.get("name_ar"),
                                       j.get("name_en")]))),
                " ".join(filter(None, [j.get("category"),
                                       j.get("basic_category"), hierarchy])),
                normalize_ar(locality or "")))
            kept += 1
    con.executemany("INSERT OR IGNORE INTO places VALUES "
                    "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    # FTS rowids must align with places rowids: insert in same order after
    # reading actual rowids (INSERT OR IGNORE may skip dup ids).
    ids = [r[0] for r in con.execute("SELECT rowid FROM places ORDER BY rowid")]
    # rows were inserted in order; skipped dups shift alignment, so rebuild
    # FTS from the table itself to guarantee alignment.
    con.execute("DELETE FROM places_fts")
    con.execute(
        "INSERT INTO places_fts(rowid, name_norm, category, locality_norm) "
        "SELECT rowid, name_norm, category || ' ' || COALESCE(basic_category,'') "
        "|| ' ' || COALESCE(hierarchy,''), "
        "lower(COALESCE(locality,'')) FROM places")
    # locality_norm in FTS needs Arabic normalization; patch via python
    locs = con.execute("SELECT rowid, locality FROM places").fetchall()
    con.executemany("UPDATE places_fts SET locality_norm=? WHERE rowid=?",
                    [(normalize_ar(l or ""), rid) for rid, l in locs])
    con.executemany("INSERT INTO pack_meta VALUES (?,?)", [
        ("country", cc), ("format", "sqlite-fts5-trigram-v1"),
        ("confidence_min", str(CONF_MIN)), ("count", str(kept))])
    con.commit()
    con.execute("VACUUM")
    con.close()
    gz_path = db_path + ".gz"
    with open(db_path, "rb") as fin, gzip.open(gz_path, "wb", compresslevel=9) as fout:
        while True:
            chunk = fin.read(1 << 20)
            if not chunk:
                break
            fout.write(chunk)
    sha = hashlib.sha256(open(gz_path, "rb").read()).hexdigest()
    size = os.path.getsize(gz_path)
    db_size = os.path.getsize(db_path)
    os.remove(db_path)
    print(f"{cc}: total={total} kept={kept} dropped_conf<{CONF_MIN}="
          f"{dropped_conf} db={db_size} gz={size}")
    return {"country": cc, "file": f"{cc.lower()}.db.gz", "count": kept,
            "size_bytes": size, "sha256": sha, "format": "sqlite-fts5-trigram-v1",
            "confidence_min": CONF_MIN}


def main():
    codes = [c.upper() for c in sys.argv[1:]]
    if not codes:
        codes = sorted(f[:-8].upper() for f in os.listdir(PACKS)
                       if f.endswith(".json.gz"))
    manifest_path = os.path.join(PACKS, "manifest.json")
    manifest = json.load(open(manifest_path)) if os.path.exists(manifest_path) else {}
    packs = manifest.get("packs", {})
    for cc in codes:
        info = convert(cc)
        old = packs.get(cc, {})
        packs[cc] = {**old, **info,
                     "overture_release": manifest.get("overture_release"),
                     "generated": manifest.get("generated")}
    manifest["packs"] = packs
    manifest["pack_format"] = "sqlite-fts5-trigram-v1 (gzip)"
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    print("manifest updated:", ", ".join(codes))


if __name__ == "__main__":
    main()
