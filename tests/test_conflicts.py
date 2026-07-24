"""Commit-time write-write conflict detection (first committer wins)."""


def test_same_key_one_winner_one_conflict(spawn):
    db = spawn()
    t1 = db.begin()
    t2 = db.begin()
    db.put(t1, "k", "from-t1")
    db.put(t2, "k", "from-t2")

    r1 = db.commit(t1)
    assert r1["ok"] is True and r1["seq"] == 1

    r2 = db.commit(t2)
    assert r2 == {"ok": False, "error": "conflict"}

    # The loser is finished; further use is no_such_tx.
    assert db.req({"op": "get", "tx": t2, "key": "k"}) == {
        "ok": False,
        "error": "no_such_tx",
    }

    # The winner's value stands and seq advanced exactly once.
    t3 = db.begin()
    assert db.get(t3, "k") == "from-t1"
    assert db.stats()["seq"] == 1


def test_disjoint_keys_never_conflict(spawn):
    db = spawn()
    t1 = db.begin()
    t2 = db.begin()
    db.put(t1, "a", "1")
    db.put(t2, "b", "2")
    assert db.commit(t1)["ok"] is True
    assert db.commit(t2)["ok"] is True
    t3 = db.begin()
    assert db.get(t3, "a") == "1"
    assert db.get(t3, "b") == "2"


def test_delete_conflicts_with_concurrent_put(spawn):
    db = spawn()
    db.set_kv("k", "v")

    # delete commits first, put loses
    t1 = db.begin()
    t2 = db.begin()
    db.delete(t1, "k")
    db.put(t2, "k", "new")
    assert db.commit(t1)["ok"] is True
    assert db.commit(t2) == {"ok": False, "error": "conflict"}
    t = db.begin()
    assert db.get(t, "k") is None

    # put commits first, delete loses
    t3 = db.begin()
    t4 = db.begin()
    db.put(t3, "k", "resurrected")
    db.delete(t4, "k")
    assert db.commit(t3)["ok"] is True
    assert db.commit(t4) == {"ok": False, "error": "conflict"}
    t = db.begin()
    assert db.get(t, "k") == "resurrected"


def test_write_skew_is_allowed(spawn):
    db = spawn()
    db.set_kv("a", "1")
    db.set_kv("b", "1")
    t1 = db.begin()
    t2 = db.begin()
    # Each transaction reads the key the other writes.
    assert db.get(t1, "a") == "1"
    db.put(t1, "b", "2")
    assert db.get(t2, "b") == "1"
    db.put(t2, "a", "2")
    assert db.commit(t1)["ok"] is True
    assert db.commit(t2)["ok"] is True  # read-write conflicts do not abort


def test_conflict_requires_commit_after_snapshot(spawn):
    db = spawn()
    db.set_kv("k", "old")  # committed before either tx begins
    t1 = db.begin()
    db.put(t1, "k", "new")
    assert db.commit(t1)["ok"] is True  # writing over an old commit is fine
