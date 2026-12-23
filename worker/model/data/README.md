# Data for training and testing the hotel model

Copied from the earlier submission's generated sets (`2nd submission/system/data/`). Each `listings.csv` holds supplier
listings with their answer key (`property_id`: listings with the same value are the same real hotel).

| Folder | Used for | Listings |
|---|---|---|
| `train/` | Training. Half of its addresses, phones and stars are blanked at random (seed 0) before training, so the model learns that a missing field means "unknown", not "different" | 3,362 |
| `s2/` | The simulated test set: pairwise precision, recall and F1 at the model's link threshold. Never trained on | 32,640 |

The larger test set `s3` (330,000 listings, 40 MB) is left out to keep the repository small.

The model file next to this folder, `../hotel_model.json`, is version 1: trained on `train/` with the recipe in
`trainer/matchlib.py`. Its features come from `worker features`, the live matcher's own code.
