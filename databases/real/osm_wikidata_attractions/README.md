# Real attractions, for testing the tour model

Real attractions in TBO's 38 sightseeing cities (India, the UAE, Singapore, Thailand and the UK), described independently by
two open projects. `download.py` made these files and explains at the top how.

| File | Source | Licence |
|---|---|---|
| `osm_IN.json`, `osm_AE.json`, `osm_SG.json`, `osm_TH.json`, `osm_GB.json` | OpenStreetMap, downloaded on 24 Dec 2026 through [QLever](https://qlever.dev)'s SPARQL endpoint for the OpenStreetMap planet (osm2rdf). 4,435 named attractions, museums, viewpoints, monuments, forts, palaces and ruins within about 1.5 km of TBO's places | © OpenStreetMap contributors, [Open Database Licence (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/). A database made from this data and shared publicly must be shared under the same licence |
| `wikidata.json` | Wikidata (SPARQL), the 1,525 items the OpenStreetMap attractions link to: English name and location | [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) |

Only the tags needed are kept (name, name:en, wikidata, tourism, historic, memorial), plus one field added here: `tbo_city`, the
city of TBO's nearest place.

**How it is used** (`sightseeing/trainer/matchlib.py`, the "Test on real data" button in the sightseeing console): the
OpenStreetMap attractions play TBO's catalogue, the Wikidata items play a new supplier, each as a tour that has only a name and
a location. The answer key is the `wikidata=` tag OpenStreetMap volunteers added by hand; the matcher never sees it, and no
model is trained on it (the tour models learn from simulated tours only).

**A note on TBO's own places.** TBO's list of 318 places (`databases/tbo/catalogue/attractions.csv`) already comes from these
two sources: its ids are Wikidata ids, its names come from Wikidata and OpenStreetMap. The matcher reads every title against that
list, so for the 310 Wikidata items that are also TBO places it may recognize the place on both sides. The test reports those
separately. Those files are not changed here.

Like the hotel set (`../osm_wikidata/`), this one is harder than real supplier data in one way: an attraction has no duration,
price, start time or operator, so the model has only the name, the places it recognizes and the distance.
