# TBO's own catalogue

This is the data TBO's database starts with, before any supplier is merged in. It holds content only: hotels, room types, photos and amenities. It has no prices, because prices come from suppliers.

It is built by `../../suppliers/build_data.py` from the true hotels behind the dataset.

| File | Rows | Columns |
|---|---|---|
| `hotels.csv` | 1,100 | `tbo_hotel_id, name, chain, address, locality, city, lat, lon, phone, stars` |
| `rooms.csv` | 4,306 | `tbo_room_id, tbo_hotel_id, room_name, max_occupancy, size_m2` |
| `photos.csv` + `images/` | 3,750 | `tbo_hotel_id, file, kind, width, height` |
| `amenities.csv` | 9,365 | `tbo_hotel_id, amenity` |

How it relates to the suppliers:

- **Coverage:** it has 70% of the 1,572 true hotels: 1,100 hotels.
  - 1,071 of these are also listed by at least one supplier. The merge has to find them.
  - 29 are TBO-only. These have no photos or amenities, since the drawings exist only for hotels some supplier lists.
- **Missing hotels:** 464 hotels that suppliers list are not in the catalogue. Merging adds them as new hotels.
- **Data quality:** the data is clean and curated:
  - full names
  - exact coordinates
  - standard room names, e.g. `Deluxe Room, 1 King Bed, Sea View`
  - full-size photos
- **Answer key:** which catalogue hotel is which true hotel is recorded in `../../suppliers/truth/tbo_catalogue_truth.csv`, which is not part of the catalogue.
