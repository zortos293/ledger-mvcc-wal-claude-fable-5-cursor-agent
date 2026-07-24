import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


class LedgerProc:
    """A ledgerdb server subprocess speaking JSONL over stdin/stdout."""

    def __init__(self, data_dir):
        self.data_dir = Path(data_dir)
        self.ready = None
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "ledgerdb", "--data", str(data_dir)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            cwd=str(REPO_ROOT),
            text=True,
            encoding="utf-8",
        )

    # ------------------------------------------------------------- plumbing

    def send_line(self, text):
        self.proc.stdin.write(text + "\n")
        self.proc.stdin.flush()

    def send(self, request):
        self.send_line(json.dumps(request))

    def read_line(self):
        line = self.proc.stdout.readline()
        assert line, "server closed stdout unexpectedly"
        return json.loads(line)

    def req(self, request):
        self.send(request)
        return self.read_line()

    def ok(self, request):
        resp = self.req(request)
        assert resp.get("ok") is True, f"request {request!r} failed: {resp!r}"
        return resp

    def wait_ready(self):
        resp = self.read_line()
        assert resp.get("ok") is True and resp.get("op") == "ready", resp
        self.ready = resp
        return resp

    # ------------------------------------------------------------ lifecycle

    def close(self):
        resp = self.req({"op": "close"})
        code = self.proc.wait(timeout=10)
        return resp, code

    def crash(self):
        self.send({"op": "crash"})
        self.proc.wait(timeout=10)

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=10)

    # ----------------------------------------------------------- op helpers

    def begin(self, readonly=False):
        request = {"op": "begin"}
        if readonly:
            request["readonly"] = True
        return self.ok(request)["tx"]

    def put(self, tx, key, value):
        self.ok({"op": "put", "tx": tx, "key": key, "value": value})

    def get(self, tx, key):
        return self.ok({"op": "get", "tx": tx, "key": key})["value"]

    def delete(self, tx, key):
        return self.ok({"op": "delete", "tx": tx, "key": key})["existed"]

    def scan(self, tx, start=None, end=None, limit=None):
        request = {"op": "scan", "tx": tx, "start": start, "end": end}
        if limit is not None:
            request["limit"] = limit
        return self.ok(request)["entries"]

    def commit(self, tx):
        return self.req({"op": "commit", "tx": tx})

    def abort(self, tx):
        self.ok({"op": "abort", "tx": tx})

    def stats(self):
        return self.ok({"op": "stats"})

    def set_kv(self, key, value):
        """Commit a single put in its own transaction; returns the new seq."""
        tx = self.begin()
        self.put(tx, key, value)
        resp = self.commit(tx)
        assert resp.get("ok") is True, resp
        return resp["seq"]


@pytest.fixture
def spawn(tmp_path):
    """Factory: spawn(data_dir=None, wait_ready=True) -> LedgerProc."""
    procs = []

    def _spawn(data_dir=None, wait_ready=True):
        proc = LedgerProc(data_dir if data_dir is not None else tmp_path / "db")
        procs.append(proc)
        if wait_ready:
            proc.wait_ready()
        return proc

    yield _spawn
    for proc in procs:
        proc.kill()
