# SPDX-License-Identifier: Apache-2.0
"""Tap proxy: transparent coordinator proxy with /events side-channel.

This module is extracted from par_router.py for readability; par_router.py
imports it when present. It can also run standalone:

    python tap_proxy.py  # listens on 0.0.0.0:41121, forwards to COORDINATOR_URL
"""
import json
import threading
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COORDINATOR_URL = "http://172.53.200.66:41100"
TAP_LISTEN_PORT = 41121


class TapHandler(BaseHTTPRequestHandler):
    """Transparent proxy to the coordinator; taps POST /events payloads.

    Server -> coordinator traffic is more than /events: registration
    (PUT /instances/<id>/heartbeat), discovery (GET /instances), config
    (PUT /config/chunk-size). All of it must pass through untouched; only
    /events gets a side-channel parse for the local L1/L2 index.
    """

    def __init__(self, request, client_address, server, on_events=None):
        self.on_events = on_events
        super().__init__(request, client_address, server)

    def log_message(self, fmt, *args):
        pass  # high-frequency; stay quiet

    def _send(self, code, payload):
        self.send_response(code)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _proxy(self, method):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length) if length else None
        # tap: parse event batches for the local index (best-effort)
        if method == "POST" and self.path == "/events" and body:
            try:
                payload = json.loads(body)
                if self.on_events:
                    self.on_events(payload)
            except Exception as e:
                print(f"[tap] parse error: {e}")
        # forward everything to the real coordinator
        req = urllib.request.Request(
            COORDINATOR_URL + self.path, data=body, method=method,
            headers={"Content-Type": self.headers.get("Content-Type", "application/json")},
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                self._send(resp.status, resp.read())
        except urllib.error.HTTPError as e:
            self._send(e.code, e.read())
        except Exception as e:
            print(f"[tap] forward error ({method} {self.path}): {e}")
            self._send(502, b'{"error":"coordinator unreachable"}')

    def do_POST(self):
        self._proxy("POST")

    def do_GET(self):
        self._proxy("GET")

    def do_PUT(self):
        self._proxy("PUT")

    def do_DELETE(self):
        self._proxy("DELETE")


def start_tap(on_events, port=TAP_LISTEN_PORT):
    """Start the tap proxy thread; on_events(payload_dict) is called for
    every POST /events body (best-effort, exceptions swallowed)."""
    handler = lambda *a, **kw: TapHandler(*a, on_events=on_events, **kw)
    tap = ThreadingHTTPServer(("0.0.0.0", port), handler)
    threading.Thread(target=tap.serve_forever, daemon=True, name="tap").start()
    print(f"[tap] forwarding *:{port} -> {COORDINATOR_URL}")
    return tap


if __name__ == "__main__":
    start_tap(on_events=lambda payload: None)
    threading.Event().wait()
