# Source data

The inputs `../suppliers/build_data.py` rebuilds the supplier databases and TBO's catalogue from. Nothing here is served by any service.

| Path | What |
|---|---|
| `round1/gen_hotels.py`, `round1/listings.csv` | Round 1 hotel generator and the listings it made. `build_data.py` re-runs the generator in memory to recover the true hotels, and refuses to continue unless it rebuilds `listings.csv` byte-for-byte |
| `synthetic/` | rooms, offers, room types and the suppliers' price and availability changes |
| `enrichment/` | amenities and photo lists, plus `gen_enrichment.py` (draws TBO's catalogue photos) |

The supplier photo files are not duplicated here. They are the ones already in `../suppliers/supplierN/data/images/`.

```bash
cd databases/suppliers
python build_data.py        # needs pandas and Pillow
```
