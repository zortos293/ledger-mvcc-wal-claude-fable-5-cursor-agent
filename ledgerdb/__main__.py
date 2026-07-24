"""Entry point: `python -m ledgerdb --data <dir>`.

Speaks newline-delimited JSON on stdin/stdout: one request per line, exactly
one response line per request, in order, flushed immediately. Logging goes to
stderr only.
"""

import argparse
import json
import os
import sys
import traceback

from .lock import LOCK_FILENAME, acquire_lock
from .server import Server
from .store import Store


def _emit(response):
    # ensure_ascii (the default) keeps the wire format ASCII-safe regardless
    # of the platform's stdio encoding.
    sys.stdout.write(json.dumps(response) + "\n")
    sys.stdout.flush()


def main(argv=None):
    parser = argparse.ArgumentParser(prog="ledgerdb")
    parser.add_argument("--data", required=True, help="data directory")
    args = parser.parse_args(argv)

    # Pipes on Windows default to the locale codepage; force UTF-8.
    try:
        sys.stdin.reconfigure(encoding="utf-8")
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

    os.makedirs(args.data, exist_ok=True)

    # Held for the life of the process; the OS releases it when we die.
    lock_fd = acquire_lock(os.path.join(args.data, LOCK_FILENAME))
    if lock_fd is None:
        _emit({"ok": False, "error": "locked"})
        return 2

    store = Store(args.data)
    server = Server(store)
    _emit({"ok": True, "op": "ready", "seq": store.seq})

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            _emit({"ok": False, "error": "invalid_request"})
            continue

        op = request.get("op") if isinstance(request, dict) else None
        if op == "crash":
            # No response, no flush, no cleanup: die where we stand.
            os._exit(1)
        if op == "close":
            _emit({"ok": True})
            return 0

        try:
            response = server.handle(request)
        except Exception:  # a bad request must never kill the process
            traceback.print_exc(file=sys.stderr)
            response = {"ok": False, "error": "invalid_request"}
        _emit(response)

    return 0  # EOF on stdin


if __name__ == "__main__":
    sys.exit(main())
