"""Test-only HTTP Hospital with the provisional platform API."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class MockHospital(ThreadingHTTPServer):
    def __init__(self, rows):
        super().__init__(("127.0.0.1", 0), Handler)
        self.cases = {}
        self.expected = {}
        self.mutations = []
        self.headers_seen = []
        self.refuse = None
        self.auto_replay = True
        for index, row in enumerate(rows):
            case_id = str(index)
            self.expected[case_id] = row
            self.cases[case_id] = {
                "id": case_id, "messageId": row["messageId"], "recordIndex": row["recordIndex"],
                "caseState": "NEW", "replayOutcome": "", "payload": {"mandatory": {}},
            }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def respond(self, status, value):
        data = json.dumps(value).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers["Content-Length"])))

    def do_GET(self):
        self.server.headers_seen.append(self.headers.get("X-User"))
        url = urlparse(self.path)
        if url.path == "/api/cases":
            page = int(parse_qs(url.query).get("page", ["0"])[0])
            cases = list(self.server.cases.values())
            size = 7
            self.respond(200, {"content": cases[page * size:(page + 1) * size],
                               "totalPages": (len(cases) + size - 1) // size})
        elif url.path.startswith("/api/cases/"):
            case = self.server.cases.get(url.path.rsplit("/", 1)[-1])
            self.respond(200 if case else 404, case or {"error": "case not found"})
        else:
            self.respond(404, {"error": "not found"})

    def do_POST(self):
        self.server.headers_seen.append(self.headers.get("X-User"))
        path = urlparse(self.path).path
        if path == "/api/admin/directory/load":
            users = self.body()["users"]
            if not users:
                self.respond(400, {"error": "empty directory"})
                return
            self.server.mutations.append(("directory", len(users)))
            if self.server.auto_replay:
                for case_id, row in self.server.expected.items():
                    if (row["operatorAction"] == "LOAD_LATE_USERS_THEN_REPLAY"
                            and self.server.cases[case_id]["caseState"] != "REPLAYED"):
                        self.server.cases[case_id]["caseState"] = "REPLAYED"
                        self.server.cases[case_id]["replayOutcome"] = row["expectedReplayOutcome"]
            self.respond(200, {"loaded": len(users)})
            return
        parts = path.strip("/").split("/")
        if len(parts) != 4 or parts[:2] != ["api", "cases"] or parts[2] not in self.server.cases:
            self.respond(404, {"error": "not found"})
            return
        case_id, action = parts[2], parts[3]
        case = self.server.cases[case_id]
        if self.server.refuse == (case_id, action):
            self.respond(409, {"error": "forced transition refusal"})
            return
        if action == "review" and case["caseState"] == "NEW":
            case["caseState"] = "IN_REVIEW"
        elif action == "replay" and case["caseState"] == "FIXED":
            case["caseState"] = "REPLAYED"
            case["replayOutcome"] = self.server.expected[case_id]["expectedReplayOutcome"]
        elif action == "discard" and case["caseState"] == "IN_REVIEW":
            reason = self.body().get("reason", "")
            if len(reason) < 10:
                self.respond(422, {"error": "reason too short"})
                return
            case["caseState"] = "DISCARDED"
        else:
            self.respond(409, {"error": "invalid transition"})
            return
        self.server.mutations.append((case_id, action))
        self.respond(200, case)

    def do_PUT(self):
        self.server.headers_seen.append(self.headers.get("X-User"))
        parts = urlparse(self.path).path.strip("/").split("/")
        if len(parts) != 4 or parts[:2] != ["api", "cases"] or parts[2] not in self.server.cases:
            self.respond(404, {"error": "not found"})
            return
        case_id = parts[2]
        case = self.server.cases[case_id]
        if parts[3] != "payload" or case["caseState"] != "IN_REVIEW":
            self.respond(409, {"error": "invalid transition"})
            return
        case["payload"] = self.body()
        case["caseState"] = "FIXED"
        self.server.mutations.append((case_id, "payload"))
        self.respond(200, case)
