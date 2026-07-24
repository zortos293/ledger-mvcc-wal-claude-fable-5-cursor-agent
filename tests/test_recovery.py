"""WAL recovery: torn or corrupted tails are discarded, everything before
them is recovered, and the store stays durable afterwards."""


def test_garbage_appended_to_wal_is_discarded(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    seq = db.set_kv("k", "v")
    clean_wal_bytes = db.stats()["wal_bytes"]
    db.close()

    with open(data / "wal.log", "ab") as f:
        f.write(b"\xde\xad\xbe\xef this is not a valid record")

    db2 = spawn(data)
    assert db2.ready["seq"] == seq
    # The torn tail was truncated away before accepting new writes.
    assert db2.stats()["wal_bytes"] == clean_wal_bytes
    tx = db2.begin()
    assert db2.get(tx, "k") == "v"

    # The recovered store is still durable.
    db2.set_kv("k2", "v2")
    db2.crash()
    db3 = spawn(data)
    assert db3.ready["seq"] == seq + 1
    tx = db3.begin()
    assert db3.get(tx, "k") == "v"
    assert db3.get(tx, "k2") == "v2"


def test_wal_truncated_mid_record(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    seq_a = db.set_kv("a", "1")
    bytes_after_a = db.stats()["wal_bytes"]
    db.set_kv("b", "2")
    db.close()

    # Cut the second record short mid-way through its header.
    with open(data / "wal.log", "r+b") as f:
        f.truncate(bytes_after_a + 5)

    db2 = spawn(data)
    assert db2.ready["seq"] == seq_a
    tx = db2.begin()
    assert db2.get(tx, "a") == "1"
    assert db2.get(tx, "b") is None

    # Still usable and durable after recovering from the torn record.
    db2.set_kv("c", "3")
    db2.crash()
    db3 = spawn(data)
    tx = db3.begin()
    assert db3.get(tx, "a") == "1"
    assert db3.get(tx, "b") is None
    assert db3.get(tx, "c") == "3"


def test_corrupted_record_checksum_discards_tail(spawn, tmp_path):
    data = tmp_path / "db"
    db = spawn(data)
    db.set_kv("a", "1")
    bytes_after_a = db.stats()["wal_bytes"]
    db.set_kv("b", "2")
    db.close()

    # Flip a byte inside the second record's payload: length is intact but
    # the checksum no longer matches, so the record must be rejected.
    with open(data / "wal.log", "r+b") as f:
        f.seek(bytes_after_a + 12)
        byte = f.read(1)
        f.seek(bytes_after_a + 12)
        f.write(bytes([byte[0] ^ 0xFF]))

    db2 = spawn(data)
    assert db2.ready["seq"] == 1
    tx = db2.begin()
    assert db2.get(tx, "a") == "1"
    assert db2.get(tx, "b") is None
