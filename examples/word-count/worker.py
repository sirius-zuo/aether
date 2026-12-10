import argparse
import json
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def run_skill(skill, payload):
    if skill == "count_words":
        words = payload["text"].split()
        return {"words": len(words)}
    return {"summary": f"Word count: {payload['count']['words']}"}


class Worker(BaseHTTPRequestHandler):
    def send_json(self, body):
        encoded = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self):
        if self.path != "/.well-known/agent-card.json":
            return self.send_error(404)
        self.send_json({
            "name": skill,
            "description": f"Text report worker for {skill}",
            "version": "1.0",
            "capabilities": {},
            "supportedInterfaces": [{
                "url": f"http://127.0.0.1:{port}/a2a",
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0",
            }],
            "defaultInputModes": ["text/plain", "application/json"],
            "defaultOutputModes": ["application/json"],
            "skills": [{"id": skill, "name": skill, "description": skill, "tags": []}],
        })

    def do_POST(self):
        if self.path != "/a2a":
            return self.send_error(404)
        rpc = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        reply = {"jsonrpc": "2.0", "id": rpc["id"]}
        if rpc.get("method") != "SendMessage":
            reply["error"] = {"code": -32601, "message": "Method not found"}
        else:
            try:
                parts = rpc["params"]["message"]["parts"]
                payload = next(part["data"] for part in parts if "data" in part)
                output = run_skill(skill, payload)
                reply["result"] = {"message": {
                    "messageId": str(uuid.uuid4()), "role": "ROLE_AGENT",
                    "parts": [{"data": output}],
                }}
            except (KeyError, TypeError, AttributeError, StopIteration):
                reply["error"] = {"code": -32602, "message": f"Invalid input for {skill}"}
        self.send_json(reply)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("skill", choices=["count_words", "format_report"])
    parser.add_argument("port", type=int)
    args = parser.parse_args()
    skill, port = args.skill, args.port
    ThreadingHTTPServer(("127.0.0.1", port), Worker).serve_forever()
