"""The small HTTP server of the check. It counts what arrives and answers enough for a plan to be sent.

GET /log gives what arrived since the last POST /reset. Those two aren't counted.
"""
import json
import sys
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TABLES = {}
LOG = []
FILES = {
    "s3://raw/visits/*.json": [["page", "text"], ["at", "timestamp"]],
}


def answer(operation, payload):
    if operation == "table.create":
        TABLES[payload["name"]] = {"id": str(uuid.uuid4()), **payload}
        return TABLES[payload["name"]]
    if operation == "table.describe":
        return TABLES[payload["name"]]
    if operation == "files.describe":
        return {"columns": FILES.get(payload["files"], [["id", "text"]])}
    if operation == "query.explain":
        return "scan"
    if operation == "query.count":
        return 0
    if operation == "query.collect":
        return {"columns": [], "values": [], "next": None}
    if operation == "query.save":
        return {"rows": 0}
    if operation == "table.load":
        return {"files": 1, "rows": 0, "bad_rows": 0}
    return None


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, body):
        raw = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.path == "/log":
            return self.reply(LOG)
        LOG.append({"method": "GET", "path": self.path})
        self.reply({})

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        if self.path == "/reset":
            LOG.clear()
            return self.reply({})
        sent = json.loads(body or b"{}")
        operation = sent.get("operation")
        LOG.append({"method": "POST", "path": self.path, "operation": operation, "payload": sent.get("payload")})
        self.reply({"request_id": sent.get("request_id"), "data": answer(operation, sent.get("payload"))})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    with open(sys.argv[1], "w") as out:
        out.write(f"http://127.0.0.1:{server.server_address[1]}")
    server.serve_forever()
