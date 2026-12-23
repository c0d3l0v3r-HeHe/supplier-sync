"""One tour supplier: GET /tours gives all its tours (NDJSON: a header line, the tours, an end line), GET / says who it is."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

CODE, NAME = os.environ["SUPPLIER_CODE"], os.environ["SUPPLIER_NAME"]
ROWS = (Path(__file__).parent / "data" / f"{CODE}.jsonl").read_text().splitlines()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/tours":
            body = "\n".join([json.dumps(dict(type="header", code=CODE, tours=len(ROWS))), *ROWS, json.dumps(dict(type="end", tours=len(ROWS)))]) + "\n"
        else:
            body = json.dumps(dict(supplier=NAME, code=CODE, tours=len(ROWS)))
        data = body.encode()
        self.send_response(200 if path in ("/", "/tours") else 404)
        self.send_header("Content-Type", "application/x-ndjson" if path == "/tours" else "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
