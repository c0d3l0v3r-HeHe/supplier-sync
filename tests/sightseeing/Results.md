# Sightseeing: measured results

Measured on the development laptop (Intel i7-12650H, 16 threads, 30 GB), everything in Docker.

## Suppliers (`check_suppliers.py`)

All checks passed for P, Q and R: 120 to 125 changes in 6 s at 20 changes per second, dump + changes equal to a fresh dump, the
stream equal to the batch; 116 to 123 quotes on 60 random tours and dates equal to the contract computed again from the dump;
weekdays, closed dates, seats and idempotent booking (20 requests with one ref: one booking).
