# TBO's own catalogue

This is the data TBO's database starts with, before any supplier is merged in. It holds content only: hotels, room types, photos and amenities. It has no prices, because prices come from suppliers.

It is built by `../../suppliers/build_data.py` from the true hotels behind the dataset. That catalogue is complete, which no real one is, so `../make_gaps.py` **takes details out on purpose**: 363 hotels have no phone number, 216 no stars, and more than half of the photos and amenities are gone. The merge then has something to fill, and `tests/evaluate.py` checks what it filled against the complete files in `tests/truth/tbo_catalogue_full/`.

| File | Rows | Columns |
|---|---|---|
| `hotels.csv` | 1,100 | `tbo_hotel_id, name, chain, address, locality, city, lat, lon, phone, stars` |
| `rooms.csv` | 4,306 | `tbo_room_id, tbo_hotel_id, room_name, max_occupancy, size_m2` |
| `photos.csv` + `images/` | 1,592 | `tbo_hotel_id, file, kind, width, height` |
| `amenities.csv` | 4,271 | `tbo_hotel_id, amenity` |
| `attractions.csv` | 318 | `attraction_id, name, other_name, country, city, lat, lon, category`: names from Wikidata and © OpenStreetMap contributors (ODbL) |
| `booking_events.csv` | 20,500 | past bookings per supplier, simulated: the start of the suppliers' reliability score |

How it relates to the suppliers:

- **Coverage:** it has 70% of the 1,572 true hotels: 1,100 hotels.
  - 1,071 of these are also listed by at least one supplier. The merge has to find them.
  - 29 are TBO-only. These have no photos or amenities, since the drawings exist only for hotels some supplier lists.
- **Missing hotels:** 464 hotels that suppliers list are not in the catalogue. Merging adds them as new hotels.
- **Data quality:** apart from the gaps, the data is clean and curated:
  - full names
  - exact coordinates
  - standard room names, e.g. `Deluxe Room, 1 King Bed, Sea View`
  - full-size photos
- **Answer key:** which catalogue hotel is which true hotel is recorded in `../../suppliers/truth/tbo_catalogue_truth.csv`, which is not part of the catalogue.
