"""
A stub tour supplier that answers the shared contract of the sightseeing suppliers, for any date and number of travellers, from rate
plans (stub_data.py). It stands in for the real tour suppliers while they are built elsewhere. Python standard library only.

  POST /quote    {"listing_ids": [...], "date": "YYYY-MM-DD", "adults": n, "children": n}
                 -> {"supplier", "quotes": [{"listing_id", "option_id", "slot", "seats_left", "price", "currency", "price_basis": "total",
                     "cancellation", "payment", "available", "reason"}]}      one row per option and start time; unknown listings are left out
  POST /book     {"listing_id", "option_id", "date", "slot", "adults", "children", "ref"} -> {"status": "confirmed" | "declined", "ref"}
                 the same ref again returns the first answer; a confirmed booking takes its seats

For the tests only:
  POST /control  {"think_ms": 150, "delay_s": 10, "book_delay_s": 10, "fail": true, "down": true, "decline_share": 0.3, "decline_next": 2}
                 (any of them; {} puts all back). delay_s: quotes answer late; book_delay_s: bookings do.
                 fail: answer 503.  down: close the connection without an answer, like a machine that went away
  POST /rateplan {"listing_id", "factor", "from", "to"}   a new season for that listing, on top of the others (a price change)
  GET  /stats    calls so far;  POST /reset   seats, bookings, controls, rate plans and counters back to the start
  GET  /health

  SUPPLIER_CODE=STUB-P THINK_MS=150 python3 stub_tour_supplier.py      (port 8000, or PORT; THINK_MS: usual answer time)
"""
import copy
import datetime
import json
import os
import random
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import stub_data

CODE = os.environ.get("SUPPLIER_CODE", "STUB-P")
INFO = stub_data.SUPPLIERS[CODE]
DAYS = ["Mondays", "Tuesdays", "Wednesdays", "Thursdays", "Fridays", "Saturdays", "Sundays"]
THINK_MS = float(os.environ.get("THINK_MS", 0))     # the supplier's usual answer time (median), as a real one would take
LOCK = threading.Lock()
STATE = {}


def reset():
    with LOCK:
        STATE.update(plans=stub_data.listings(CODE), booked={}, bookings={}, control={}, stats=dict(quote_calls=0, listings_quoted=0, book_calls=0, confirmed=0, declined=0))


def check(plan, option, slot, date, adults, children):
    """-> (price, seats left, reason or None). Called with LOCK held."""
    left = option["seats"] - STATE["booked"].get((plan["listing_id"], option["option_id"], date, slot), 0)
    try:
        day = datetime.date.fromisoformat(date)
    except ValueError:
        return None, left, "not a date"
    p = stub_data.price(plan, option, date, adults, children)
    if day.weekday() not in plan["weekdays"]:
        return p, left, f"does not run on {DAYS[day.weekday()]}"
    if date in plan["closed"]:
        return p, left, "closed on this date"
    if p is None:
        return None, left, "adults only"
    if adults + children > left:
        return p, left, f"only {left} seats left" if left else "sold out"
    return p, left, None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def send(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            return self.send({"ok": True})
        if self.path == "/stats":
            with LOCK:
                return self.send(dict(STATE["stats"], control=STATE["control"]))
        if self.path == "/":
            return self.send(dict(code=CODE, name=INFO["name"], listings=len(STATE["plans"])))
        self.send({"error": "not found"}, 404)

    def do_POST(self):
        try:
            b = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        except ValueError:
            return self.send({"error": "bad JSON"}, 400)
        if self.path == "/control":
            with LOCK:
                STATE["control"] = {k: v for k, v in b.items() if v not in (None, False, 0)}
                return self.send(STATE["control"])
        if self.path == "/reset":
            reset()
            return self.send({"ok": True})
        if self.path == "/rateplan":
            with LOCK:
                plan = STATE["plans"].get(b.get("listing_id"))
                if not plan:
                    return self.send({"error": "unknown listing"}, 404)
                plan["seasons"].append((b["from"], b["to"], float(b["factor"])))
            return self.send(dict(listing_id=b["listing_id"], supplier=CODE, **{"from": b["from"], "to": b["to"]}))
        if self.path not in ("/quote", "/book"):
            return self.send({"error": "not found"}, 404)
        c = dict(STATE["control"])
        if c.get("down"):
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return None
        time.sleep(float(c.get("think_ms", THINK_MS)) / 1000 * random.lognormvariate(0, 0.35))
        if self.path == "/quote" and c.get("delay_s"):
            time.sleep(float(c["delay_s"]))
        if self.path == "/book" and c.get("book_delay_s"):
            time.sleep(float(c["book_delay_s"]))
        if c.get("fail"):
            return self.send({"error": "temporarily unavailable"}, 503)
        try:
            return self.quote(b) if self.path == "/quote" else self.book(b)
        except (KeyError, TypeError, ValueError) as e:
            return self.send({"error": f"bad request: {e!r}"}, 400)

    def quote(self, b):
        date, adults, children = str(b["date"]), int(b["adults"]), int(b.get("children") or 0)
        out = []
        with LOCK:
            STATE["stats"]["quote_calls"] += 1
            for lid in b["listing_ids"]:
                plan = STATE["plans"].get(lid)
                if not plan:
                    continue
                STATE["stats"]["listings_quoted"] += 1
                for o in plan["options"]:
                    for slot in o["slots"]:
                        p, left, why = check(plan, o, slot, date, adults, children)
                        out.append(dict(listing_id=lid, option_id=o["option_id"], option_name=o["option_name"], slot=slot, seats_left=left, price=p,
                                        currency=INFO["currency"], price_basis="total", cancellation=INFO["cancellation"], payment=INFO["payment"],
                                        available=why is None, reason=why))
        self.send(dict(supplier=CODE, quotes=out))

    def book(self, b):
        ref = str(b["ref"])
        with LOCK:
            STATE["stats"]["book_calls"] += 1
            if ref in STATE["bookings"]:
                return self.send(STATE["bookings"][ref])
            plan = STATE["plans"].get(b["listing_id"])
            o = next((x for x in plan["options"] if x["option_id"] == b["option_id"]), None) if plan else None
            a = {"status": "declined", "ref": ref}
            c = STATE["control"]
            if plan and o and b["slot"] in o["slots"]:
                adults, children = int(b["adults"]), int(b.get("children") or 0)
                _, _, why = check(plan, o, b["slot"], b["date"], adults, children)
                if c.get("decline_next"):
                    c["decline_next"] -= 1
                    why = "declined (test)"
                elif random.random() < float(c.get("decline_share") or 0):
                    why = "declined (test)"
                if why is None:
                    k = (b["listing_id"], o["option_id"], b["date"], b["slot"])
                    STATE["booked"][k] = STATE["booked"].get(k, 0) + adults + children
                    a = {"status": "confirmed", "ref": ref}
                else:
                    a["reason"] = why
            else:
                a["reason"] = "unknown listing, option or start time"
            STATE["stats"]["confirmed" if a["status"] == "confirmed" else "declined"] += 1
            STATE["bookings"][ref] = copy.deepcopy(a)
        self.send(a)


if __name__ == "__main__":
    reset()
    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("PORT", 8000))), Handler).serve_forever()
