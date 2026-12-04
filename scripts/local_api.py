"""Run locally without AWS: python -m scripts.local_api"""
from http.server import BaseHTTPRequestHandler, HTTPServer
from src.lambdas.transaction_api.handler import handler

class RequestHandler(BaseHTTPRequestHandler):
    def dispatch(self):
        length = int(self.headers.get("content-length", "0"))
        body = self.rfile.read(length).decode() if length else None
        result = handler({"requestContext": {"http": {"method": self.command}},
                          "rawPath": self.path.split("?")[0], "body": body}, None)
        output = result["body"].encode()
        self.send_response(result["statusCode"])
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(output)))
        self.end_headers()
        self.wfile.write(output)
    do_GET = dispatch
    do_POST = dispatch

if __name__ == "__main__":
    print("Listening on http://127.0.0.1:8000")
    HTTPServer(("127.0.0.1", 8000), RequestHandler).serve_forever()
