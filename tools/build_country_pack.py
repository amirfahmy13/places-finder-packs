#!/usr/bin/env python3
"""
Build a compact Overture Maps Places country pack (gzipped NDJSON).

Data: Overture Maps Foundation, places theme, GeoParquet on public S3
  s3://overturemaps-us-west-2/release/<RELEASE>/theme=places/type=place/*
No account/key needed. DuckDB + httpfs reads only the parquet row groups
overlapping the country bounding box (bbox column statistics), then rows are
kept only when an address country matches the requested ISO code.
For a country with no bbox entry below, the query falls back to a full
address-country scan (correct for ANY country, just slower) -- this is the
"all countries" path; prebuilt packs are just the popular ones.

Licenses (per record, in `licenses` field): CDLA-Permissive-2.0 for most
sources (Meta, Microsoft, BrightQuery, PinMeTo, ...), Apache-2.0 for
Foursquare-sourced records, CC0-1.0 for AllThePlaces. The app must ship a
sources/licenses page (see manifest `attribution`).

Usage:
  .venv/bin/python tools/build_country_pack.py SA EG AE ...
  .venv/bin/python tools/build_country_pack.py --release 2026-11-18.0 SA
Output: packs/<cc>.json.gz  (one JSON object per line, null fields omitted)
        packs/manifest.json (merged/updated)
"""
import argparse, gzip, hashlib, json, os, sys, time, urllib.parse
from datetime import date
from pathlib import Path

import duckdb

DEFAULT_RELEASE = "2026-11-18.0"  # latest confirmed 2026-12-12; next ~2026-12-16
ROOT = Path(__file__).resolve().parent.parent
PACKS = ROOT / "packs"
WORK = ROOT / "data-work"

# lon_min, lat_min, lon_max, lat_max -- generous; address-country filter decides.
# Only a row-group pruning aid, never the inclusion rule.
BBOX = {
    "SA": (34.4, 15.9, 55.8, 32.3), "EG": (24.6, 21.9, 37.0, 31.8),
    "AE": (51.0, 22.5, 56.5, 26.6), "KW": (46.4, 28.4, 48.6, 30.2),
    "QA": (50.6, 24.3, 51.8, 26.3), "BH": (50.2, 25.7, 51.0, 26.5),
    "OM": (51.9, 16.5, 60.1, 26.6), "JO": (34.8, 29.1, 39.4, 33.5),
    "MA": (-17.4, 20.6, -0.9, 36.0), "DZ": (-8.8, 18.9, 12.1, 37.2),
    "TN": (7.4, 30.2, 11.7, 37.4), "LY": (9.3, 19.4, 25.3, 33.4),
    "IQ": (38.7, 29.0, 48.7, 37.4), "SY": (35.7, 32.0, 42.5, 37.4),
    "LB": (35.3, 33.0, 36.7, 34.8), "PS": (34.2, 31.2, 35.6, 32.6),
    "YE": (42.5, 12.0, 55.1, 19.1), "SD": (21.8, 8.6, 38.7, 22.3),
    "TR": (25.6, 35.8, 45.0, 42.3),
}

ATTRIBUTION = (
    "Place data: © Overture Maps Foundation (overturemaps.org), places theme, "
    "release {release}. Data from Meta, Microsoft, BrightQuery, PinMeTo, "
    "Uberall, DAC, Krick, Birdeye, RenderSEO and OpenTravel — available under "
    "CDLA Permissive 2.0. Data from Foursquare — Copyright Foursquare Labs, "
    "Inc., available under Apache License 2.0; Foursquare data was transformed "
    "to the Overture schema. Data from AllThePlaces — available under CC0 1.0. "
    "Records were filtered to one country and compacted; license texts must be "
    "made available with the data (sources/licenses page in the app)."
)


def connect():
    con = duckdb.connect()
    # Sandbox egress proxy: DuckDB cannot parse user:pass@ in http_proxy env,
    # so split it into its dedicated settings (values never printed).
    raw = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or ""
    u = urllib.parse.urlparse(raw)
    if u.hostname:
        con.execute("SET http_proxy=?", [f"{u.hostname}:{u.port}"])
        if u.username:
            con.execute("SET http_proxy_username=?", [urllib.parse.unquote(u.username)])
        if u.password:
            con.execute("SET http_proxy_password=?", [urllib.parse.unquote(u.password)])
    con.execute(
        "INSTALL httpfs; LOAD httpfs; INSTALL spatial; LOAD spatial;"
        "SET s3_region='us-west-2';"
        "SET enable_http_metadata_cache=true; SET parquet_metadata_cache=true;"
        "SET threads=4;"
    )
    WORK.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory='{WORK}/duckdb-tmp'")
    return con


def build(con, cc, release):
    cc = cc.upper()
    url = (f"s3://overturemaps-us-west-2/release/{release}"
           f"/theme=places/type=place/*")
    where = [f"len(list_filter(addresses, lambda a: a.country = '{cc}')) > 0",
             "coalesce(operating_status,'open') <> 'permanently_closed'",
             "names.primary IS NOT NULL"]
    if cc in BBOX:
        x0, y0, x1, y1 = BBOX[cc]
        where.append(f"bbox.xmin >= {x0} AND bbox.xmax <= {x1} "
                     f"AND bbox.ymin >= {y0} AND bbox.ymax <= {y1}")
    sql = f"""
        SELECT id, names.primary AS name,
               names.common['ar'] AS name_ar, names.common['en'] AS name_en,
               taxonomy.primary AS category, basic_category,
               taxonomy.hierarchy AS hierarchy,
               phones, websites, addresses,
               round(bbox.xmin, 6) AS lon, round(bbox.ymin, 6) AS lat,
               round(confidence, 3) AS confidence, operating_status,
               list_distinct(list_transform(sources, lambda s: s.license)) AS licenses
        FROM read_parquet('{url}')
        WHERE {' AND '.join(where)}
    """
    PACKS.mkdir(parents=True, exist_ok=True)
    out = PACKS / f"{cc.lower()}.json.gz"
    tmp = out.with_suffix(".gz.part")
    n = with_phone = with_web = with_ar = 0
    t0 = time.time()
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=9) as fh:
        while True:
            rows = cur.fetchmany(5000)
            if not rows:
                break
            for row in rows:
                r = dict(zip(cols, row))
                addrs = r.pop("addresses") or []
                addr = next((a for a in addrs if a.get("country") == cc),
                            addrs[0] if addrs else None)
                phones = r.pop("phones") or []
                websites = r.pop("websites") or []
                rec = {"id": r["id"], "name": r["name"]}
                for k in ("name_ar", "name_en", "category", "basic_category",
                          "hierarchy", "confidence"):
                    if r.get(k) not in (None, [], ""):
                        rec[k] = r[k]
                if phones:
                    rec["phone"] = phones[0]
                    if len(phones) > 1:
                        rec["phones"] = phones
                    with_phone += 1
                if websites:
                    rec["website"] = websites[0]
                    with_web += 1
                if rec.get("name_ar"):
                    with_ar += 1
                if addr:
                    a = {k: v for k, v in addr.items() if v}
                    if a:
                        rec["address"] = a
                rec["lat"], rec["lon"] = r["lat"], r["lon"]
                if r.get("operating_status") not in (None, "open"):
                    rec["operating_status"] = r["operating_status"]
                if r.get("licenses"):
                    rec["licenses"] = [x for x in r["licenses"] if x]
                fh.write(json.dumps(rec, ensure_ascii=False,
                                    separators=(",", ":")) + "\n")
                n += 1
    tmp.replace(out)
    sha = hashlib.sha256(out.read_bytes()).hexdigest()
    info = {"country": cc, "file": out.name, "count": n,
            "size_bytes": out.stat().st_size, "sha256": sha,
            "with_phone": with_phone, "with_website": with_web,
            "with_name_ar": with_ar,
            "overture_release": release, "generated": date.today().isoformat(),
            "seconds": round(time.time() - t0, 1)}
    print(json.dumps(info, ensure_ascii=False), flush=True)
    return info


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("countries", nargs="+", help="ISO alpha-2 codes, e.g. SA EG")
    ap.add_argument("--release", default=DEFAULT_RELEASE)
    args = ap.parse_args()
    con = connect()
    manifest_path = PACKS / "manifest.json"
    manifest = {"overture_release": args.release,
                "generated": date.today().isoformat(),
                "attribution": ATTRIBUTION.format(release=args.release),
                "packs": {}}
    if manifest_path.exists():
        old = json.loads(manifest_path.read_text())
        if old.get("overture_release") == args.release:
            manifest["packs"] = old.get("packs", {})
    for cc in args.countries:
        for attempt in range(1, 5):
            try:
                manifest["packs"][cc.upper()] = build(con, cc, args.release)
                break
            except Exception as e:  # transient S3/proxy GET failures: retry country
                print(f"{cc} attempt {attempt} failed: {type(e).__name__}: {e}",
                      file=sys.stderr, flush=True)
                if attempt == 4:
                    raise
                time.sleep(10 * attempt)
        manifest["generated"] = date.today().isoformat()
        manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1))
    print(f"manifest: {manifest_path}")


if __name__ == "__main__":
    main()
