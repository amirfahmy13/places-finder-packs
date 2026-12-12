# Places Finder country packs

Per-country SQLite (FTS5 trigram) place packs for the «دليل الشركات»
(Places Finder) app, built monthly from Overture Maps Places releases
with DuckDB reading the public S3 GeoParquet. Saudi Arabia first and
widest, then Gulf + Egypt; the pipeline builds any country by ISO code:
`python3 tools/build_country_pack.py CC && python3 tools/pack_to_sqlite.py CC`.

Data: © Overture Maps Foundation (overturemaps.org), places theme.
Meta/Microsoft/BrightQuery/PinMeTo/Uberall/DAC/Krick/Birdeye/RenderSEO/
OpenTravel data under CDLA Permissive 2.0; Foursquare data © Foursquare
Labs, Inc. under Apache License 2.0 (transformed to Overture schema);
AllThePlaces data under CC0 1.0. See LICENSES.txt in the packs-v1 release.
OpenStreetMap live results in the app are a separate layer (ODbL) and are
never stored into these packs.
