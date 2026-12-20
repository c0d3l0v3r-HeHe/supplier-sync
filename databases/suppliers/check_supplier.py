"""
Checks that a supplier's three modes agree (standard library only):

  1. take /db (position P)
  2. read /stream from P in the background while the simulator keeps changing things
  3. pause the simulator, read /batch from P to the end, apply every change to the dump
  4. take a fresh /db: it must equal dump + changes, hotel for hotel and offer for offer
  5. the stream must have delivered exactly the same changes, in the same order, with no gaps

  python check_supplier.py http://localhost:8101 [seconds]
"""
import json
import sys
import threading
import time
import urllib.request


def get(url, method="GET"):
    return urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=60)


def dump(base):
    hotels, offers, head = {}, {}, None
    for line in get(f"{base}/db"):
        m = json.loads(line)
        if m.get("type") == "header":
            head = m
        elif m.get("kind") == "upsert":
            hotels[m["listing_id"]] = m
        elif m.get("kind") == "rate":
            offers[m["offer_id"]] = m
    return head["position"], hotels, offers


def apply(hotels, offers, e):
    e = {k: v for k, v in e.items() if k != "seq"}
    if e["kind"] == "upsert":
        hotels[e["listing_id"]] = e
    elif e["kind"] == "delete":
        hotels.pop(e["listing_id"], None)
        for oid in [o for o, m in offers.items() if m["room_listing_id"].rsplit("-", 1)[0] == e["listing_id"]]:
            del offers[oid]
    elif e["kind"] == "rate":
        offers[e["offer_id"]] = e


def read_stream(base, since, out, stop):
    r = get(f"{base}/stream?since={since}")
    cur = {}
    while not stop.is_set():
        line = r.readline().decode().rstrip("\n")
        if line.startswith("id: "):
            cur["seq"] = int(line[4:])
        elif line.startswith("data: "):
            cur["data"] = json.loads(line[6:])
        elif line == "" and "seq" in cur:
            out.append(cur)
            cur = {}


def main(base, seconds=20):
    base = base.rstrip("/")
    p0, hotels, offers = dump(base)
    print(f"dump at position {p0}: {len(hotels)} hotels, {len(offers)} offers")
    streamed, stop = [], threading.Event()
    threading.Thread(target=read_stream, args=(base, p0, streamed, stop), daemon=True).start()
    time.sleep(seconds)
    get(f"{base}/simulator?state=pause", "POST").read()
    time.sleep(1.5)
    try:
        since, batched = p0, []
        while True:
            b = json.load(get(f"{base}/batch?since={since}&limit=1000"))
            batched += b["events"]
            since = b["next"]
            if not b["has_more"]:
                break
        for e in batched:
            apply(hotels, offers, e)
        p1, h1, o1 = dump(base)
        time.sleep(1.0)
        stop.set()
    finally:
        get(f"{base}/simulator?state=resume", "POST").read()
    kinds = {}
    for e in batched:
        kinds[e["kind"]] = kinds.get(e["kind"], 0) + 1
    seqs = [e["seq"] for e in batched]
    ok_batch = seqs == list(range(p0 + 1, p1 + 1))
    ok_state = hotels == h1 and offers == o1
    s_seqs = [e["seq"] for e in streamed]
    ok_stream = s_seqs == seqs[:len(s_seqs)] and len(s_seqs) == len(seqs) and \
        all(a["data"] == {k: v for k, v in b.items() if k != "seq"} for a, b in zip(streamed, batched))
    print(f"{len(batched)} changes in {seconds}s ({kinds}); positions {p0 + 1}..{p1}")
    print(f"  batch: positions complete, no gaps ............ {'PASS' if ok_batch else 'FAIL'}")
    print(f"  dump + batch changes == fresh dump ............ {'PASS' if ok_state else 'FAIL'}  "
          f"({len(h1)} hotels, {len(o1)} offers)")
    print(f"  stream == batch (same changes, same order) .... {'PASS' if ok_stream else 'FAIL'}  ({len(s_seqs)} streamed)")
    return 0 if ok_batch and ok_state and ok_stream else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 20))
