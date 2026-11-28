"""The relay `fauxflake parity` puts in front of a real account on dbt 2.0, checked against a stand-in upstream."""

import gzip
import http.server
import json
import threading
import urllib.error
import urllib.request

from fauxflake.relay import Relay


def _upstream():
    seen = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):  # noqa: ANN002
            pass

        def do_POST(self):  # noqa: N802
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            if self.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            seen.append((self.path, self.headers.get("Authorization"), json.loads(body)))
            reply = json.dumps({"success": True, "data": {"token": "t"}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def do_GET(self):  # noqa: N802
            self.send_response(404)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"no")

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, seen


def _post(port, path, body, zipped=True):
    data = gzip.compress(json.dumps(body).encode()) if zipped else json.dumps(body).encode()
    headers = {"Content-Type": "application/json", "Authorization": 'Snowflake Token="abc"'}
    if zipped:
        headers["Content-Encoding"] = "gzip"
    with urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, headers=headers)) as r:  # noqa: S310
        return json.loads(r.read())


def test_the_relay_keeps_the_run_as_on_the_emulator_and_passes_the_rest_through():
    server, seen = _upstream()
    try:
        with Relay(f"http://127.0.0.1:{server.server_address[1]}", warehouse="TRANSFORMING",
                   renamed={"SNOWFLAKE": "FAUX_SNOWFLAKE"}) as relay:
            assert _post(relay.port, "/session/v1/login-request?warehouse=W", {"data": {"LOGIN_NAME": "ci"}})["success"]
            _post(relay.port, "/queries/v1/query-request?requestId=1", {"sqlText": "use warehouse BIG_ONE"})
            _post(relay.port, "/queries/v1/query-request?requestId=2",
                  {"sqlText": "select * from snowflake.account_usage.query_history"}, zipped=False)
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{relay.port}/monitoring/queries/x")  # noqa: S310
                status = 200
            except urllib.error.HTTPError as e:
                status = e.code
    finally:
        server.shutdown()
    (login_path, _, login), (_, token, use), (_, _, read) = seen
    assert login_path == "/session/v1/login-request?warehouse=W"
    assert login["data"] == {"LOGIN_NAME": "ci", "SESSION_PARAMETERS": {"TIMEZONE": "UTC"}}  # the clock in UTC
    assert token == 'Snowflake Token="abc"'  # (the session's token goes on as it was)
    assert use["sqlText"] == "use warehouse TRANSFORMING"  # a model's own warehouse: the connection's
    assert read["sqlText"] == "select * from FAUX_SNOWFLAKE.account_usage.query_history"
    assert status == 404  # (an answer that is an error comes back as one)
