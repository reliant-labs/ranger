"""Smoke test of examples/python-kvcache against the fake adapter."""

import argparse
import http.client
import importlib.util
import json
import pathlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from fake_adapter import END, make_table
from ranger_adapter import RangeletClient, hashing

EXAMPLE = pathlib.Path(__file__).resolve().parents[3] / "examples" / "python-kvcache"
pytestmark = pytest.mark.skipif(not (EXAMPLE / "server.py").exists(), reason="examples not in this tree")


def load(name):
    spec = importlib.util.spec_from_file_location(f"kvcache_{name}", EXAMPLE / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def get(port, path):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    c.request("GET", path)
    r = c.getresponse()
    return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read()


def key_in(lo, hi):
    i = 0
    while not lo <= hashing.slice_key(f"u{i}") < hi:
        i += 1
    return f"u{i}"


def test_server_serves_owned_keys_redirects_others_and_drops_released(adapter):
    server = load("server")
    adapter.set_table(make_table([(0, ["me"]), (1 << 62, ["other"])], addresses={"other": "other:8000"}))
    adapter.set_owned([(0, 1 << 62)])
    rl = RangeletClient(adapter.target)
    cache = server.Cache(0.0)
    rl.on_change(lambda a, r, i: cache.drop(r))
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.make_handler("me", rl, cache))
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    port = httpd.server_address[1]
    try:
        mine = key_in(0, 1 << 62)
        theirs = key_in(1 << 62, END)

        status, h, body = get(port, f"/kv/{mine}")
        assert (status, h["x-cache"], body) == (200, "miss", f"value-of-{mine}\n".encode())
        assert get(port, f"/kv/{mine}")[1]["x-cache"] == "hit"
        assert len(cache) == 1
        rl.flush()
        assert sum(map(len, adapter.rangelet_load)) == 2

        status, h, _ = get(port, f"/kv/{theirs}")
        assert status == 421 and h["x-ranger-owner"] == "other:8000"

        adapter.set_owned([])  # the range leaves: the cached key must go
        assert adapter.wait_for(lambda: len(cache) == 0)
        assert get(port, f"/kv/{mine}")[0] == 421

        adapter.stop()  # adapter gone: never serve on a guess
        assert get(port, f"/kv/{mine}")[0] == 503
    finally:
        httpd.shutdown()
        rl.close()


def test_client_routes_locally_and_through_adapter(adapter, capsys):
    client = load("client")
    stops = []
    ports = {}

    def backend(task):
        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                self.send_response(200)
                self.send_header("X-Served-By", task)
                self.send_header("X-Cache", "miss")
                self.send_header("Content-Length", "1")
                self.end_headers()
                self.wfile.write(b"x")

        s = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=s.serve_forever, daemon=True).start()
        stops.append(s)
        ports[task] = s.server_address[1]

    backend("a")
    backend("b")
    adapter.set_table(make_table([(0, ["a"]), (1 << 62, ["b"])],
                                 addresses={t: f"127.0.0.1:{p}" for t, p in ports.items()}))
    try:
        for via in (False, True):
            args = argparse.Namespace(
                adapter=adapter.target, via_adapter=via, keys=200, zipf=0.0, rate=0, duration=0, count=300,
                report=60, retry_wait=0.1, ready_timeout=5, seed=1,
            )
            client.run(args)
            out = capsys.readouterr().out
            done = [l for l in out.splitlines() if l.startswith("done:")][0]
            assert "0 errors" in done and "0 misrouted" in done
            counts = json.loads(done.split("per backend ")[1].replace("'", '"'))
            assert set(counts) == {"a", "b"} and sum(counts.values()) == 300
    finally:
        for s in stops:
            s.shutdown()
