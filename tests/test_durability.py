"""Acknowledged commits survive `crash`; uncommitted writes do not."""


def test_commit_survives_crash(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    seq = db.set_kv("k", "v")
    db.crash()

    db2 = spawn(data)
    assert db2.ready["seq"] == seq
    tx = db2.begin()
    assert db2.get(tx, "k") == "v"


def test_open_transaction_writes_absent_after_crash(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    seq = db.set_kv("base", "1")
    tx = db.begin()
    db.put(tx, "ghost", "boo")
    db.delete(tx, "base")
    db.crash()  # tx was never committed

    db2 = spawn(data)
    assert db2.ready["seq"] == seq
    tx2 = db2.begin()
    assert db2.get(tx2, "ghost") is None
    assert db2.get(tx2, "base") == "1"


def test_multiple_commits_all_survive(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    for i in range(10):
        db.set_kv(f"k{i}", f"v{i}")
    db.crash()

    db2 = spawn(data)
    assert db2.ready["seq"] == 10
    tx = db2.begin()
    for i in range(10):
        assert db2.get(tx, f"k{i}") == f"v{i}"
