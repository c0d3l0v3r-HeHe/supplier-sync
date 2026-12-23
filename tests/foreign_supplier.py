"""Supplier 2's hotels under other ids and entirely different field names; runs inside the ingestor container during tests/supplier_schema_mapping.py.
/db   its whole database        /empty   a dump without hotels"""
import json
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def other(e):
    if e.get("type"):
        return e
    ident = lambda x: "D" + x[1:]
    if e["kind"] == "upsert":
        h = e["hotel"]
        return dict(type="property", code=ident(e["listing_id"]), revision=e["version"],
                    info=dict(title=h["name"], street=h["address"], town=h["city"], position=dict(latitude=h["lat"], longitude=h["lon"]), tel=h["phone"], rating=h["stars"] and f"{h['stars']} stars"),
                    units=[dict(unitCode=ident(r["room_listing_id"]), label=r["room_name"], sleeps=r["max_occupancy"], area=r["size_m2"]) for r in e["rooms"]],
                    media=dict(pictures=[dict(href="http://supplier2:8000" + p["url"], w=p["width"], h=p["height"]) for p in e["photos"]]), facilities=[dict(text=a) for a in e["amenities"]])
    o = e["offer"]
    return dict(type="price", rateCode="D" + e["offer_id"], unit=ident(e["room_listing_id"]), revision=e["version"],
                cost=dict(amount=o["price"], ccy=o["currency"], basis=o["price_basis"], tax=o["taxes"]), mealPlan=o["board"], cancelPolicy=o["cancellation"], settlement=o["payment"], stock=o["availability"])


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        if self.path == "/empty":
            h = dict(position=10 ** 9, hotels=0, offers=0)
            return self.wfile.write((json.dumps(dict(h, type="header")) + "\n" + json.dumps(dict(h, type="end")) + "\n").encode())
        for ln in urllib.request.urlopen("http://supplier2:8000/db"):
            self.wfile.write(json.dumps(other(json.loads(ln))).encode() + b"\n")


ThreadingHTTPServer(("0.0.0.0", 9001), H).serve_forever()
