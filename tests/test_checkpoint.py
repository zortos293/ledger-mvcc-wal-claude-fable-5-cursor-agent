"""Checkpoint folds state into the snapshot, shrinks the WAL, and never
compromises recoverability."""


def test_checkpoint_shrinks_wal_and_preserves_data(spawn):
    db = spawn()
    for i in range(50):
        db.set_kv(f"k{i:03d}", "v" * 100)
    before = db.stats()
    assert before["wal_bytes"] > 5000

    cp = db.ok({"op": "checkpoint"})
    assert cp["seq"] == before["seq"]
    assert cp["wal_bytes"] < before["wal_bytes"] // 10

    after = db.stats()
    assert after["seq"] == before["seq"]
    assert after["keys"] == 50
    assert after["snapshot_bytes"] > 0

    tx = db.begin()
    entries = db.scan(tx)
    assert len(entries) == 50
    assert entries[0] == {"key": "k000", "value": "v" * 100}


def test_crash_right_after_checkpoint(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    seq = db.set_kv("k", "v")
    db.ok({"op": "checkpoint"})
    db.crash()

    db2 = spawn(data)
    assert db2.ready["seq"] == seq
    tx = db2.begin()
    assert db2.get(tx, "k") == "v"


def test_commits_after_checkpoint_survive_crash(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    db.set_kv("old", "1")
    tombstone_tx = db.begin()
    db.put(tombstone_tx, "gone", "x")
    assert db.commit(tombstone_tx)["ok"] is True
    tx = db.begin()
    db.delete(tx, "gone")
    assert db.commit(tx)["ok"] is True

    db.ok({"op": "checkpoint"})
    seq = db.set_kv("new", "2")  # lands in the fresh WAL
    db.crash()

    db2 = spawn(data)
    assert db2.ready["seq"] == seq
    tx = db2.begin()
    assert db2.get(tx, "old") == "1"
    assert db2.get(tx, "new") == "2"
    assert db2.get(tx, "gone") is None  # tombstone folded out of the snapshot
    assert db2.stats()["keys"] == 2
