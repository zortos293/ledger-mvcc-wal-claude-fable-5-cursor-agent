"""Snapshot isolation semantics."""


def test_snapshot_hides_commits_made_after_begin(spawn):
    db = spawn()
    db.set_kv("k", "v0")
    tx = db.begin()
    assert db.get(tx, "k") == "v0"

    db.set_kv("k", "v1")  # committed by another transaction after tx began
    db.set_kv("new", "x")

    assert db.get(tx, "k") == "v0"
    assert db.get(tx, "new") is None
    assert db.scan(tx) == [{"key": "k", "value": "v0"}]

    # A fresh transaction sees the new state.
    tx2 = db.begin()
    assert db.get(tx2, "k") == "v1"
    assert db.get(tx2, "new") == "x"


def test_own_writes_visible_to_self_only(spawn):
    db = spawn()
    tx = db.begin()
    other = db.begin()
    db.put(tx, "a", "1")
    assert db.get(tx, "a") == "1"
    assert db.scan(tx) == [{"key": "a", "value": "1"}]
    # Uncommitted writes are invisible to other transactions.
    assert db.get(other, "a") is None
    assert db.scan(other) == []


def test_own_delete_visible_to_self(spawn):
    db = spawn()
    db.set_kv("a", "1")
    tx = db.begin()
    assert db.delete(tx, "a") is True
    assert db.get(tx, "a") is None
    assert db.scan(tx) == []
    assert db.delete(tx, "a") is False  # already gone in this tx
    assert db.delete(tx, "never-existed") is False


def test_abort_discards_writes(spawn):
    db = spawn()
    tx = db.begin()
    db.put(tx, "a", "1")
    db.abort(tx)
    tx2 = db.begin()
    assert db.get(tx2, "a") is None
    assert db.stats()["seq"] == 0


def test_readonly_rejects_writes(spawn):
    db = spawn()
    tx = db.begin(readonly=True)
    assert db.req({"op": "put", "tx": tx, "key": "k", "value": "v"}) == {
        "ok": False,
        "error": "readonly_tx",
    }
    assert db.req({"op": "delete", "tx": tx, "key": "k"}) == {
        "ok": False,
        "error": "readonly_tx",
    }


def test_readonly_never_conflicts(spawn):
    db = spawn()
    db.set_kv("k", "v0")
    ro = db.begin(readonly=True)
    assert db.get(ro, "k") == "v0"
    db.set_kv("k", "v1")  # overwrite the key the readonly tx read
    resp = db.commit(ro)
    assert resp["ok"] is True
    assert resp["seq"] == 2  # current seq, unchanged by the readonly commit


def test_empty_write_set_commit_does_not_advance_seq(spawn):
    db = spawn()
    seq = db.set_kv("k", "v")
    tx = db.begin()
    assert db.get(tx, "k") == "v"
    resp = db.commit(tx)
    assert resp["ok"] is True and resp["seq"] == seq
    assert db.stats()["seq"] == seq
