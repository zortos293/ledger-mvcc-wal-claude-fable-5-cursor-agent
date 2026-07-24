"""Request dispatch and transaction bookkeeping for the JSONL protocol."""

from .store import Conflict, Store

MAX_KEY_BYTES = 512
MAX_VALUE_BYTES = 65536
DEFAULT_SCAN_LIMIT = 1000
MAX_SCAN_LIMIT = 10000


class Tx:
    __slots__ = ("id", "snapshot", "readonly", "writes")

    def __init__(self, tx_id, snapshot, readonly):
        self.id = tx_id
        self.snapshot = snapshot
        self.readonly = readonly
        # key -> value, or None for a tombstone
        self.writes = {}


def _err(code):
    return {"ok": False, "error": code}


def _valid_key(key):
    return (
        isinstance(key, str)
        and 0 < len(key.encode("utf-8")) <= MAX_KEY_BYTES
    )


def _valid_value(value):
    return isinstance(value, str) and len(value.encode("utf-8")) <= MAX_VALUE_BYTES


def _is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


class Server:
    """Handles every op except `crash` and `close` (done in __main__)."""

    def __init__(self, store: Store):
        self.store = store
        self.txs = {}
        self.next_tx_id = 1

    def handle(self, request):
        if not isinstance(request, dict):
            return _err("invalid_request")
        op = request.get("op")
        if not isinstance(op, str):
            return _err("invalid_request")
        handler = self._OPS.get(op)
        if handler is None:
            return _err("unknown_op")
        return handler(self, request)

    # -------------------------------------------------------------- helpers

    def _lookup_tx(self, request):
        """Returns (tx, None) or (None, error_response)."""
        if "tx" not in request:
            return None, _err("invalid_request")
        tx_id = request["tx"]
        if not _is_int(tx_id):
            return None, _err("invalid_request")
        tx = self.txs.get(tx_id)
        if tx is None:
            return None, _err("no_such_tx")
        return tx, None

    @staticmethod
    def _checked_key(request):
        """Returns (key, None) or (None, error_response)."""
        if "key" not in request:
            return None, _err("invalid_request")
        key = request["key"]
        if not _valid_key(key):
            return None, _err("invalid_key")
        return key, None

    def _visible(self, tx, key):
        """Value of `key` as seen by `tx` (own writes first), None if absent."""
        if key in tx.writes:
            return tx.writes[key]
        return self.store.read(key, tx.snapshot)

    # ------------------------------------------------------------------ ops

    def op_begin(self, request):
        readonly = request.get("readonly", False)
        if not isinstance(readonly, bool):
            return _err("invalid_request")
        tx = Tx(self.next_tx_id, self.store.seq, readonly)
        self.next_tx_id += 1
        self.txs[tx.id] = tx
        return {"ok": True, "tx": tx.id, "snapshot": tx.snapshot}

    def op_get(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        key, error = self._checked_key(request)
        if error:
            return error
        return {"ok": True, "value": self._visible(tx, key)}

    def op_put(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        if tx.readonly:
            return _err("readonly_tx")
        key, error = self._checked_key(request)
        if error:
            return error
        if "value" not in request:
            return _err("invalid_request")
        value = request["value"]
        if not _valid_value(value):
            return _err("invalid_value")
        tx.writes[key] = value
        return {"ok": True}

    def op_delete(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        if tx.readonly:
            return _err("readonly_tx")
        key, error = self._checked_key(request)
        if error:
            return error
        existed = self._visible(tx, key) is not None
        tx.writes[key] = None
        return {"ok": True, "existed": existed}

    def op_scan(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        start = request.get("start")
        end = request.get("end")
        if start is not None and not isinstance(start, str):
            return _err("invalid_request")
        if end is not None and not isinstance(end, str):
            return _err("invalid_request")
        limit = request.get("limit", DEFAULT_SCAN_LIMIT)
        if limit is None:
            limit = DEFAULT_SCAN_LIMIT
        if not _is_int(limit) or not 1 <= limit <= MAX_SCAN_LIMIT:
            return _err("invalid_request")

        start_b = start.encode("utf-8") if start is not None else None
        end_b = end.encode("utf-8") if end is not None else None
        candidates = set(self.store.versions)
        candidates.update(tx.writes)
        entries = []
        for key in sorted(candidates, key=lambda k: k.encode("utf-8")):
            key_b = key.encode("utf-8")
            if start_b is not None and key_b < start_b:
                continue
            if end_b is not None and key_b >= end_b:
                break
            value = self._visible(tx, key)
            if value is None:
                continue
            entries.append({"key": key, "value": value})
            if len(entries) >= limit:
                break
        return {"ok": True, "entries": entries}

    def op_commit(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        del self.txs[tx.id]  # commit finishes the tx whether it wins or loses
        try:
            seq = self.store.commit(tx.snapshot, tx.writes)
        except Conflict:
            return _err("conflict")
        return {"ok": True, "seq": seq}

    def op_abort(self, request):
        tx, error = self._lookup_tx(request)
        if error:
            return error
        del self.txs[tx.id]
        return {"ok": True}

    def op_checkpoint(self, request):
        seq = self.store.checkpoint()
        return {"ok": True, "seq": seq, "wal_bytes": self.store.wal_bytes()}

    def op_stats(self, request):
        return {
            "ok": True,
            "seq": self.store.seq,
            "keys": self.store.key_count(),
            "open_tx": len(self.txs),
            "wal_bytes": self.store.wal_bytes(),
            "snapshot_bytes": self.store.snapshot_bytes(),
        }

    _OPS = {
        "begin": op_begin,
        "get": op_get,
        "put": op_put,
        "delete": op_delete,
        "scan": op_scan,
        "commit": op_commit,
        "abort": op_abort,
        "checkpoint": op_checkpoint,
        "stats": op_stats,
    }
