"""A local endpoint in front of a real Snowflake account, for `fauxflake parity` on dbt 2.0.

On Snowflake the project runs as it runs on the emulator: every model on the connection's warehouse (a model's
`snowflake_warehouse` names one of its own account), the clock in UTC (the emulator's zone), and sources in the
databases parity loaded their data into (SNOWFLAKE's own cannot be written). dbt-core's adapter is patched for that
in its own process (`parity.remote_session`); dbt 2.0 runs in a process of its own, so what it sends is changed on
the way instead. Everything else passes through as it is: the login, the statements' answers, the tokens.
"""

from __future__ import annotations

import gzip
import http.server
import json
import re
import ssl
import threading
import urllib.error
import urllib.request

_USE_WAREHOUSE = re.compile(r"(?is)^\s*use\s+warehouse\s+\S+\s*;?\s*$")
_HOP = {"host", "content-length", "connection", "transfer-encoding", "keep-alive", "proxy-connection", "upgrade"}


def rewrite_login(body: dict) -> dict:
    """The session's clock in UTC, whatever the user's default is."""
    data = body.setdefault("data", {})
    data["SESSION_PARAMETERS"] = {**(data.get("SESSION_PARAMETERS") or {}), "TIMEZONE": "UTC"}
    return body


def rewrite_statement(sql: str, warehouse: str | None, renamed: dict | None) -> str:
    """A model's own `USE WAREHOUSE` stays on the connection's warehouse; names in the renamed databases point at
    their copies."""
    from .parity import renamed_sql

    if warehouse and _USE_WAREHOUSE.match(sql):
        return f"use warehouse {warehouse}"
    return renamed_sql(sql, renamed) if renamed else sql


class Relay:
    """Listens on 127.0.0.1 and forwards to `upstream` (https://<account>.snowflakecomputing.com)."""

    def __init__(self, upstream: str, warehouse: str | None = None, renamed: dict | None = None,
                 context: ssl.SSLContext | None = None) -> None:
        self.upstream, self.warehouse, self.renamed = upstream.rstrip("/"), warehouse, renamed or {}
        self.context = context
        relay = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args) -> None:  # noqa: ANN002
                pass

            def _forward(self) -> None:
                size = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(size) if size else b""
                body = relay._changed(self.path, body, self.headers.get("Content-Encoding") == "gzip")
                headers = {k: v for k, v in self.headers.items() if k.lower() not in _HOP}
                request = urllib.request.Request(relay.upstream + self.path, data=body if self.command != "GET" else None,
                                                 headers=headers, method=self.command)
                try:
                    with urllib.request.urlopen(request, context=relay.context, timeout=3600) as answer:  # noqa: S310
                        status, reply, said = answer.status, answer.read(), answer.headers
                except urllib.error.HTTPError as e:
                    status, reply, said = e.code, e.read(), e.headers
                self.send_response(status)
                for k, v in said.items():
                    if k.lower() not in _HOP:
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)

            do_GET = do_POST = do_PUT = do_DELETE = _forward

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, name="fauxflake-relay", daemon=True)

    def _changed(self, path: str, body: bytes, zipped: bool) -> bytes:
        route = path.split("?", 1)[0]
        if route not in ("/session/v1/login-request", "/queries/v1/query-request") or not body:
            return body
        try:
            sent = json.loads(gzip.decompress(body) if zipped else body)
        except (ValueError, OSError):
            return body
        if route == "/session/v1/login-request":
            sent = rewrite_login(sent)
        elif isinstance(sent.get("sqlText"), str):
            sent["sqlText"] = rewrite_statement(sent["sqlText"], self.warehouse, self.renamed)
        out = json.dumps(sent).encode()
        return gzip.compress(out) if zipped else out

    def __enter__(self) -> Relay:
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:  # noqa: ANN002
        self._server.shutdown()
        self._server.server_close()


def relay_output(connection_name: str, database: str, port: int, threads: int = 4) -> dict:
    """A dbt target for a real account, reached through a Relay on `port` (key-pair auth, as `snowflake_output`)."""
    from .dbt import snowflake_output

    out = snowflake_output(connection_name, database, threads)
    out.update(host="127.0.0.1", port=port, protocol="http")
    return out


def upstream_of(connection_name: str) -> tuple[str, str | None]:
    """The account's own address and the connection's warehouse, from ~/.snowflake/connections.toml."""
    import tomllib
    from pathlib import Path

    conn = tomllib.loads((Path.home() / ".snowflake" / "connections.toml").read_text())[connection_name]
    host = conn.get("host") or f"{conn['account']}.snowflakecomputing.com"
    return f"https://{host}", conn.get("warehouse")
