"""Wire protocol: framing, pipelining, and error codes for bad requests."""


def test_ready_line_on_fresh_store(spawn):
    db = spawn(wait_ready=False)
    assert db.read_line() == {"ok": True, "op": "ready", "seq": 0}


def test_pipelining_one_response_per_request_in_order(spawn):
    db = spawn()
    n = 25
    db.send({"op": "begin"})  # tx ids start at 1
    for i in range(n):
        db.send({"op": "put", "tx": 1, "key": f"k{i:02d}", "value": str(i)})
    db.send({"op": "commit", "tx": 1})

    begin = db.read_line()
    assert begin == {"ok": True, "tx": 1, "snapshot": 0}
    for _ in range(n):
        assert db.read_line() == {"ok": True}
    assert db.read_line() == {"ok": True, "seq": 1}


def test_malformed_json_does_not_kill_process(spawn):
    db = spawn()
    db.send_line("{this is not json")
    assert db.read_line() == {"ok": False, "error": "invalid_request"}
    db.send_line('"just a string"')
    assert db.read_line() == {"ok": False, "error": "invalid_request"}
    db.send_line("[1, 2, 3]")
    assert db.read_line() == {"ok": False, "error": "invalid_request"}
    # The process is still alive and serving.
    assert db.stats()["seq"] == 0


def test_unknown_op(spawn):
    db = spawn()
    assert db.req({"op": "frobnicate"}) == {"ok": False, "error": "unknown_op"}
    # op of the wrong type is a malformed request, not an unknown op
    assert db.req({"op": 42}) == {"ok": False, "error": "invalid_request"}
    assert db.req({"nope": 1}) == {"ok": False, "error": "invalid_request"}


def test_unknown_and_finished_transactions(spawn):
    db = spawn()
    assert db.req({"op": "get", "tx": 999, "key": "k"}) == {
        "ok": False,
        "error": "no_such_tx",
    }
    tx = db.begin()
    db.put(tx, "k", "v")
    assert db.commit(tx)["ok"] is True
    for request in (
        {"op": "get", "tx": tx, "key": "k"},
        {"op": "put", "tx": tx, "key": "k", "value": "v"},
        {"op": "commit", "tx": tx},
        {"op": "abort", "tx": tx},
    ):
        assert db.req(request) == {"ok": False, "error": "no_such_tx"}

    tx2 = db.begin()
    db.abort(tx2)
    assert db.req({"op": "get", "tx": tx2, "key": "k"}) == {
        "ok": False,
        "error": "no_such_tx",
    }


def test_missing_fields_are_invalid_request(spawn):
    db = spawn()
    tx = db.begin()
    for request in (
        {"op": "get", "key": "k"},  # no tx
        {"op": "get", "tx": tx},  # no key
        {"op": "put", "tx": tx, "key": "k"},  # no value
        {"op": "get", "tx": "one", "key": "k"},  # tx wrong type
        {"op": "get", "tx": True, "key": "k"},  # bool is not a tx id
    ):
        assert db.req(request) == {"ok": False, "error": "invalid_request"}


def test_invalid_keys(spawn):
    db = spawn()
    tx = db.begin()
    for bad_key in (123, None, "", "x" * 513, "\u00e9" * 257):  # é is 2 bytes
        resp = db.req({"op": "put", "tx": tx, "key": bad_key, "value": "v"})
        assert resp == {"ok": False, "error": "invalid_key"}, bad_key
        resp = db.req({"op": "get", "tx": tx, "key": bad_key})
        assert resp == {"ok": False, "error": "invalid_key"}, bad_key
    # exactly 512 bytes is fine
    db.put(tx, "x" * 512, "v")


def test_invalid_values(spawn):
    db = spawn()
    tx = db.begin()
    for bad_value in (123, None, ["v"], "v" * 65537):
        resp = db.req({"op": "put", "tx": tx, "key": "k", "value": bad_value})
        assert resp == {"ok": False, "error": "invalid_value"}, bad_value
    # exactly 65536 bytes is fine
    db.put(tx, "k", "v" * 65536)


def test_bad_scan_limits(spawn):
    db = spawn()
    tx = db.begin()
    for bad_limit in (0, -1, 10001, "10", 2.5, True):
        resp = db.req({"op": "scan", "tx": tx, "limit": bad_limit})
        assert resp == {"ok": False, "error": "invalid_request"}, bad_limit
    for good_limit in (1, 10000):
        assert db.req({"op": "scan", "tx": tx, "limit": good_limit})["ok"] is True


def test_close_exits_zero(spawn):
    db = spawn()
    resp, code = db.close()
    assert resp == {"ok": True}
    assert code == 0


def test_eof_on_stdin_exits_zero(spawn):
    db = spawn()
    db.proc.stdin.close()
    assert db.proc.wait(timeout=10) == 0
