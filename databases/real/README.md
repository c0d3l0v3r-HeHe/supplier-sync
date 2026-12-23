# Real hotels, for testing the hotel model

`osm_wikidata/`: real hotels in India, the UAE, Thailand, Singapore and the UK, described independently by two open projects.

| File | Source | Licence |
|---|---|---|
| `osm_IN.json`, `osm_AE.json`, `osm_TH.json`, `osm_SG.json`, `osm_GB.json` | OpenStreetMap, downloaded with the Overpass API on 12 Nov 2026 | © OpenStreetMap contributors, [Open Database Licence (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/). A database made from this data and shared publicly must be shared under the same licence |
| `wikidata.json` | Wikidata (SPARQL), the items the OpenStreetMap hotels link to | [CC0 1.0](https://creativecommons.org/publicdomain/zero/1.0/) |

**How it is used** (`trainer/matchlib.py`, the "Test on real data" button in the console): the OpenStreetMap hotels play
TBO's catalogue, the Wikidata hotels play a new supplier. The answer key is the `wikidata=` tag OpenStreetMap volunteers
added by hand; no model is ever trained on it. Of 11,137 OpenStreetMap hotels, 2,450 have a Wikidata partner with a name.

Wikidata items rarely have an address, phone or star rating, so this set is harder than real supplier data in that way.
